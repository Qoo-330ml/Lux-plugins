//! Payment gateways (XorPay / EPay), constant-time signature verification, AES-256-GCM
//! provisioning payload encryption, rate limiting, and reconciliation CSV sanitization.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use aes_gcm::{
    Aes256Gcm, Nonce,
    aead::{Aead, KeyInit},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use md5::{Digest as _, Md5};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as Sha2Digest, Sha256};
use subtle::ConstantTimeEq as _;

use super::config::PaymentGatewaySettings;

pub const REMOTE_STATUS_PAID: &str = "paid";
pub const REMOTE_STATUS_PENDING: &str = "pending";
pub const REMOTE_STATUS_EXPIRED: &str = "expired";
pub const REMOTE_STATUS_FEE_ERROR: &str = "fee_error";
pub const REMOTE_STATUS_NOT_EXIST: &str = "not_exist";

const RESERVED_USERNAMES: &[&str] = &[
    "admin",
    "administrator",
    "root",
    "system",
    "lux",
    "hexgate",
    "emby",
    "support",
    "service",
    "guest",
    "null",
    "undefined",
];

pub fn is_reserved_username(username: &str) -> bool {
    let lower = username.trim().to_ascii_lowercase();
    RESERVED_USERNAMES.contains(&lower.as_str())
}

pub fn is_valid_plan_new_username(username: &str) -> bool {
    let trimmed = username.trim();
    let len = trimmed.len();
    if !(3..=32).contains(&len) || is_reserved_username(trimmed) {
        return false;
    }
    trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        && trimmed
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProvisioningPayload {
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub display_name: String,
}

pub fn encrypt_provisioning_payload(
    key: &[u8; 32],
    payload: &ProvisioningPayload,
) -> Result<String, String> {
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|err| format!("初始化开号加密器失败: {err}"))?;
    let mut nonce_bytes = [0u8; 12];
    OsRng.fill_bytes(&mut nonce_bytes);
    let plaintext =
        serde_json::to_vec(payload).map_err(|err| format!("序列化开号凭据失败: {err}"))?;
    let ciphertext = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), plaintext.as_slice())
        .map_err(|err| format!("加密开号凭据失败: {err}"))?;
    let mut combined = Vec::with_capacity(12 + ciphertext.len());
    combined.extend_from_slice(&nonce_bytes);
    combined.extend_from_slice(&ciphertext);
    Ok(format!("v1:{}", BASE64.encode(combined)))
}

pub fn decrypt_provisioning_payload(
    key: &[u8; 32],
    encoded: &str,
) -> Result<ProvisioningPayload, String> {
    let raw = encoded
        .trim()
        .strip_prefix("v1:")
        .ok_or_else(|| "开号凭据密文格式无效".to_owned())?;
    let combined = BASE64
        .decode(raw)
        .map_err(|err| format!("解码开号凭据失败: {err}"))?;
    if combined.len() <= 12 {
        return Err("开号凭据密文长度不足".to_owned());
    }
    let (nonce_bytes, ciphertext) = combined.split_at(12);
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|err| format!("初始化开号解密器失败: {err}"))?;
    let plaintext = cipher
        .decrypt(Nonce::from_slice(nonce_bytes), ciphertext)
        .map_err(|_| "解密开号凭据失败（密钥不匹配或密文损坏）".to_owned())?;
    serde_json::from_slice(&plaintext).map_err(|err| format!("解析开号凭据失败: {err}"))
}

pub fn generate_random_hex(byte_len: usize) -> String {
    let mut buf = vec![0u8; byte_len];
    OsRng.fill_bytes(&mut buf);
    hex::encode(buf)
}

pub fn generate_order_id() -> String {
    let ts = chrono::Utc::now().format("%Y%m%d%H%M%S");
    let suffix = generate_random_hex(4).to_ascii_uppercase();
    format!("LUX{ts}{suffix}")
}

pub fn generate_refund_id() -> String {
    let ts = chrono::Utc::now().format("%Y%m%d%H%M%S");
    let suffix = generate_random_hex(4).to_ascii_uppercase();
    format!("REF{ts}{suffix}")
}

pub fn hash_query_token(token: &str) -> String {
    let mut hasher = <Sha256 as Sha2Digest>::new();
    Sha2Digest::update(&mut hasher, token.trim().as_bytes());
    hex::encode(Sha2Digest::finalize(hasher))
}

pub fn cents_to_yuan(cents: i64) -> String {
    let neg = cents < 0;
    let abs = cents.unsigned_abs();
    let yuan = abs / 100;
    let frac = abs % 100;
    if neg {
        format!("-{yuan}.{frac:02}")
    } else {
        format!("{yuan}.{frac:02}")
    }
}

pub fn parse_yuan_to_cents(raw: &str) -> Result<i64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("金额不能为空".to_owned());
    }
    let (negative, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };
    let mut parts = unsigned.split('.');
    let whole_str = parts.next().unwrap_or("");
    let frac_str = parts.next();
    if parts.next().is_some() || whole_str.is_empty() {
        return Err(format!("无效金额格式: {raw}"));
    }
    if !whole_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("无效金额整数部分: {raw}"));
    }
    let whole: i64 = whole_str
        .parse()
        .map_err(|_| format!("金额超出范围: {raw}"))?;
    let frac: i64 = match frac_str {
        None | Some("") => 0,
        Some(f) => {
            if !f.bytes().all(|b| b.is_ascii_digit()) {
                return Err(format!("无效金额小数部分: {raw}"));
            }
            match f.len() {
                1 => f.parse::<i64>().unwrap_or(0) * 10,
                2 => f.parse::<i64>().unwrap_or(0),
                _ => {
                    let prefix = &f[..2];
                    let trailing = &f[2..];
                    if trailing.bytes().any(|b| b != b'0') {
                        return Err(format!("金额小数精度超过分: {raw}"));
                    }
                    prefix.parse::<i64>().unwrap_or(0)
                }
            }
        }
    };
    let cents = whole
        .checked_mul(100)
        .and_then(|v| v.checked_add(frac))
        .ok_or_else(|| format!("金额溢出: {raw}"))?;
    Ok(if negative { -cents } else { cents })
}

pub fn alipay_deeplink(qr_url: &str) -> String {
    let trimmed = qr_url.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    format!(
        "alipays://platformapi/startapp?saId=10000007&qrcode={}",
        urlencoding::encode(trimmed)
    )
}

pub fn normalize_public_base_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    let Ok(parsed) = url::Url::parse(trimmed) else {
        return String::new();
    };
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return String::new();
    }
    parsed.as_str().trim_end_matches('/').to_owned()
}

pub fn inspect_notify_url(raw_url: &str) -> (&'static str, String) {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return (
            "missing",
            "未配置公网回调基址，异步支付通知无法触达".to_owned(),
        );
    }
    let Ok(parsed) = url::Url::parse(trimmed) else {
        return ("invalid", "回调 URL 格式无效".to_owned());
    };
    let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
    if host == "localhost"
        || host == "127.0.0.1"
        || host == "::1"
        || host.ends_with(".local")
        || host.starts_with("192.168.")
        || host.starts_with("10.")
    {
        return (
            "warning",
            "回调地址指向内网或回环主机，公网支付渠道可能无法回调".to_owned(),
        );
    }
    if parsed.scheme() != "https" {
        return ("warning", "建议生产环境对回调地址使用 HTTPS".to_owned());
    }
    ("ok", "公网 HTTPS 回调地址就绪".to_owned())
}

pub fn md5_lower_hex(parts: &[&str]) -> String {
    let mut hasher = Md5::new();
    for part in parts {
        hasher.update(part.as_bytes());
    }
    hex::encode(hasher.finalize())
}

pub fn constant_time_eq_ascii_ignore_case(left: &str, right: &str) -> bool {
    let a = left.trim().to_ascii_lowercase();
    let b = right.trim().to_ascii_lowercase();
    if a.len() != b.len() {
        return false;
    }
    bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}

pub fn sign_xorpay_callback(
    aoid: &str,
    order_id: &str,
    pay_price: &str,
    pay_time: &str,
    app_secret: &str,
) -> String {
    md5_lower_hex(&[aoid, order_id, pay_price, pay_time, app_secret])
}

pub fn verify_xorpay_signature(
    aoid: &str,
    order_id: &str,
    pay_price: &str,
    pay_time: &str,
    app_secret: &str,
    provided_sign: &str,
) -> bool {
    let expected = sign_xorpay_callback(aoid, order_id, pay_price, pay_time, app_secret);
    constant_time_eq_ascii_ignore_case(&expected, provided_sign)
}

pub fn sign_epay_params(params: &BTreeMap<String, String>, secret: &str) -> String {
    let canonical = params
        .iter()
        .filter(|(k, v)| {
            let key = k.as_str();
            key != "sign" && key != "sign_type" && !v.trim().is_empty()
        })
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    md5_lower_hex(&[&canonical, secret.trim()])
}

pub fn verify_epay_signature(
    params: &BTreeMap<String, String>,
    secret: &str,
    provided_sign: &str,
) -> bool {
    let expected = sign_epay_params(params, secret);
    constant_time_eq_ascii_ignore_case(&expected, provided_sign)
}

#[derive(Clone, Debug)]
pub struct CreatePayRequest {
    pub order_id: String,
    pub name: String,
    pub pay_type: String,
    pub amount_cents: i64,
    pub notify_url: String,
    pub return_url: String,
    pub order_uid: String,
    pub more: String,
    pub expire_seconds: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreatePayResponse {
    pub provider_order_id: String,
    pub qr_code: String,
    pub pay_url: String,
    pub expire_in: i64,
    pub raw: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryPayResponse {
    pub status: String,
    pub raw_status: String,
    pub provider_order_id: String,
    pub raw: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NotifyPayload {
    pub provider_order_id: String,
    pub order_id: String,
    pub pay_price_cents: i64,
    pub pay_price_raw: String,
    pub pay_time_raw: String,
    pub raw: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EpayNotifyPayload {
    pub out_trade_no: String,
    pub trade_no: String,
    pub trade_status: String,
    pub money_cents: i64,
    pub money_raw: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RefundGatewayResponse {
    pub success: bool,
    pub message: String,
    pub raw: String,
}

#[derive(Clone)]
pub struct XorPayClient {
    aid: String,
    app_secret: String,
    api_base: String,
    default_pay_type: String,
    http: reqwest::Client,
}

impl XorPayClient {
    pub fn from_settings(settings: &PaymentGatewaySettings) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(12))
            .build()
            .unwrap_or_default();
        Self {
            aid: settings.xorpay_aid.trim().to_owned(),
            app_secret: settings.xorpay_app_secret.trim().to_owned(),
            api_base: settings.effective_xorpay_api_base(),
            default_pay_type: if settings.xorpay_pay_type.trim().is_empty() {
                "alipay".to_owned()
            } else {
                settings.xorpay_pay_type.trim().to_ascii_lowercase()
            },
            http,
        }
    }

    pub fn is_configured(&self) -> bool {
        !self.aid.is_empty() && !self.app_secret.is_empty()
    }

    pub async fn create_order(&self, req: &CreatePayRequest) -> Result<CreatePayResponse, String> {
        if !self.is_configured() {
            return Err("XorPay 未配置 AID 或 App Secret".to_owned());
        }
        if req.amount_cents <= 0 {
            return Err("订单金额必须大于 0".to_owned());
        }
        let pay_type = if req.pay_type.trim().is_empty() {
            self.default_pay_type.clone()
        } else {
            req.pay_type.trim().to_ascii_lowercase()
        };
        let price = cents_to_yuan(req.amount_cents);
        let sign = md5_lower_hex(&[
            &req.name,
            &pay_type,
            &price,
            &req.order_id,
            &req.notify_url,
            &self.app_secret,
        ]);

        let mut form: Vec<(&str, String)> = vec![
            ("name", req.name.clone()),
            ("pay_type", pay_type.clone()),
            ("price", price),
            ("order_id", req.order_id.clone()),
            ("notify_url", req.notify_url.clone()),
            ("sign", sign),
        ];
        if !req.order_uid.trim().is_empty() {
            form.push(("order_uid", req.order_uid.trim().to_owned()));
        }
        if !req.more.trim().is_empty() {
            form.push(("more", req.more.trim().to_owned()));
        }
        if req.expire_seconds > 0 {
            form.push(("expire", req.expire_seconds.to_string()));
        }

        let endpoint = format!(
            "{}/api/pay/{}",
            self.api_base,
            urlencoding::encode(&self.aid)
        );
        let resp = self
            .http
            .post(&endpoint)
            .form(&form)
            .send()
            .await
            .map_err(|err| format!("调用 XorPay 下单失败: {err}"))?;
        let status_code = resp.status().as_u16();
        let raw = resp
            .text()
            .await
            .map_err(|err| format!("读取 XorPay 响应失败: {err}"))?;
        if !(200..300).contains(&status_code) {
            return Err(format!("XorPay HTTP {status_code}"));
        }
        let parsed: Value =
            serde_json::from_str(&raw).map_err(|err| format!("解析 XorPay 下单响应失败: {err}"))?;
        let status = parsed
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        match status.as_str() {
            "ok" => {
                let qr = parsed
                    .pointer("/info/qr")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                let aoid = parsed
                    .get("aoid")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                let expire_in = parsed.get("expire_in").and_then(Value::as_i64).unwrap_or(0);
                let pay_url = if pay_type == "alipay" && !qr.is_empty() {
                    alipay_deeplink(&qr)
                } else {
                    String::new()
                };
                Ok(CreatePayResponse {
                    provider_order_id: aoid,
                    qr_code: qr,
                    pay_url,
                    expire_in,
                    raw,
                })
            }
            "fee_error" => Err("支付通道手续费余额不足 (fee_error)".to_owned()),
            "sign_error" => Err("支付通道签名错误 (sign_error)".to_owned()),
            "order_exist" => Err("支付通道订单号已存在 (order_exist)".to_owned()),
            "app_off" => Err("支付通道应用未启用 (app_off)".to_owned()),
            other => {
                let msg = parsed
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(other);
                Err(format!("XorPay 下单拒绝: {msg}"))
            }
        }
    }

    pub async fn query_order(&self, order_id: &str) -> Result<QueryPayResponse, String> {
        if !self.is_configured() {
            return Err("XorPay 未配置 AID 或 App Secret".to_owned());
        }
        let order_id = order_id.trim();
        if order_id.is_empty() {
            return Err("order_id 不能为空".to_owned());
        }
        let sign = md5_lower_hex(&[order_id, &self.app_secret]);
        let endpoint = format!(
            "{}/api/query2/{}?order_id={}&sign={}",
            self.api_base,
            urlencoding::encode(&self.aid),
            urlencoding::encode(order_id),
            urlencoding::encode(&sign)
        );
        let resp = self
            .http
            .get(&endpoint)
            .send()
            .await
            .map_err(|err| format!("调用 XorPay 查询失败: {err}"))?;
        let status_code = resp.status().as_u16();
        let raw = resp
            .text()
            .await
            .map_err(|err| format!("读取 XorPay 查询响应失败: {err}"))?;
        if !(200..300).contains(&status_code) {
            return Err(format!("XorPay 查询 HTTP {status_code}"));
        }
        let parsed: Value =
            serde_json::from_str(&raw).map_err(|err| format!("解析 XorPay 查询响应失败: {err}"))?;
        let raw_status = parsed
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let aoid = parsed
            .get("aoid")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let normalized = match raw_status.as_str() {
            "payed" | "success" => REMOTE_STATUS_PAID,
            "new" => REMOTE_STATUS_PENDING,
            "expire" => REMOTE_STATUS_EXPIRED,
            "fee_error" => REMOTE_STATUS_FEE_ERROR,
            "not_exist" => REMOTE_STATUS_NOT_EXIST,
            "sign_error" => return Err("支付通道签名错误 (sign_error)".to_owned()),
            other => return Err(format!("XorPay 返回未知订单状态: {other}")),
        };
        Ok(QueryPayResponse {
            status: normalized.to_owned(),
            raw_status,
            provider_order_id: aoid,
            raw,
        })
    }

    pub async fn refund(
        &self,
        provider_order_id: &str,
        amount_cents: i64,
    ) -> Result<RefundGatewayResponse, String> {
        if self.app_secret.is_empty() {
            return Err("XorPay 未配置 App Secret".to_owned());
        }
        let aoid = provider_order_id.trim();
        if aoid.is_empty() {
            return Err("缺少渠道订单号 aoid".to_owned());
        }
        if amount_cents <= 0 {
            return Err("退款金额必须大于 0".to_owned());
        }
        let price = cents_to_yuan(amount_cents);
        let sign = md5_lower_hex(&[&price, &self.app_secret]);
        let endpoint = format!("{}/api/refund/{}", self.api_base, urlencoding::encode(aoid));
        let resp = self
            .http
            .post(&endpoint)
            .form(&[("price", price.as_str()), ("sign", sign.as_str())])
            .send()
            .await
            .map_err(|err| format!("调用 XorPay 退款失败: {err}"))?;
        let status_code = resp.status().as_u16();
        let raw = resp
            .text()
            .await
            .map_err(|err| format!("读取 XorPay 退款响应失败: {err}"))?;
        if !(200..300).contains(&status_code) {
            return Err(format!("XorPay 退款 HTTP {status_code}"));
        }
        let parsed: Value =
            serde_json::from_str(&raw).map_err(|err| format!("解析 XorPay 退款响应失败: {err}"))?;
        let status = parsed
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let msg = parsed
            .get("message")
            .or_else(|| parsed.get("info"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_owned();
        if status == "ok" || status == "success" {
            return Ok(RefundGatewayResponse {
                success: true,
                message: msg,
                raw,
            });
        }
        Err(format!(
            "XorPay 退款失败: {}",
            if msg.is_empty() { status } else { msg }
        ))
    }
}

pub fn build_epay_pay_url(
    gateway_base: &str,
    pid: &str,
    secret: &str,
    req: &CreatePayRequest,
) -> Result<String, String> {
    if gateway_base.trim().is_empty() || pid.trim().is_empty() || secret.trim().is_empty() {
        return Err("EPay 未配置网关地址、PID 或密钥".to_owned());
    }
    let mut params = BTreeMap::new();
    params.insert("pid".to_owned(), pid.trim().to_owned());
    params.insert("type".to_owned(), req.pay_type.trim().to_owned());
    params.insert("out_trade_no".to_owned(), req.order_id.trim().to_owned());
    params.insert("notify_url".to_owned(), req.notify_url.trim().to_owned());
    if !req.return_url.trim().is_empty() {
        params.insert("return_url".to_owned(), req.return_url.trim().to_owned());
    }
    params.insert("name".to_owned(), req.name.trim().to_owned());
    params.insert("money".to_owned(), cents_to_yuan(req.amount_cents));
    let sign = sign_epay_params(&params, secret);
    params.insert("sign".to_owned(), sign);
    params.insert("sign_type".to_owned(), "MD5".to_owned());
    let qs = params
        .iter()
        .map(|(k, v)| format!("{}={}", urlencoding::encode(k), urlencoding::encode(v)))
        .collect::<Vec<_>>()
        .join("&");
    let mut base = gateway_base.trim().trim_end_matches('/');
    const SUBMIT_SUFFIX: &[u8] = b"/submit.php";
    let base_bytes = base.as_bytes();
    if base_bytes.len() >= SUBMIT_SUFFIX.len()
        && base_bytes[base_bytes.len() - SUBMIT_SUFFIX.len()..].eq_ignore_ascii_case(SUBMIT_SUFFIX)
    {
        base = base[..base_bytes.len() - SUBMIT_SUFFIX.len()].trim_end_matches('/');
    }
    Ok(format!("{base}/submit.php?{qs}"))
}

pub fn verify_xorpay_notify_params(
    params: &BTreeMap<String, String>,
    app_secret: &str,
) -> Result<NotifyPayload, String> {
    if app_secret.trim().is_empty() {
        return Err("XorPay App Secret 未配置".to_owned());
    }
    let aoid = params.get("aoid").map(String::as_str).unwrap_or("").trim();
    let order_id = params
        .get("order_id")
        .map(String::as_str)
        .unwrap_or("")
        .trim();
    let pay_price = params
        .get("pay_price")
        .or_else(|| params.get("money"))
        .map(String::as_str)
        .unwrap_or("")
        .trim();
    let pay_time = params
        .get("pay_time")
        .map(String::as_str)
        .unwrap_or("")
        .trim();
    let sign = params.get("sign").map(String::as_str).unwrap_or("").trim();
    if aoid.is_empty()
        || order_id.is_empty()
        || pay_price.is_empty()
        || pay_time.is_empty()
        || sign.is_empty()
    {
        return Err("缺少 XorPay 必填回调字段".to_owned());
    }
    if !verify_xorpay_signature(aoid, order_id, pay_price, pay_time, app_secret.trim(), sign) {
        return Err("XorPay 回调签名校验失败".to_owned());
    }
    let cents = parse_yuan_to_cents(pay_price)?;
    if cents <= 0 {
        return Err("XorPay 回调金额必须大于 0".to_owned());
    }
    Ok(NotifyPayload {
        provider_order_id: aoid.to_owned(),
        order_id: order_id.to_owned(),
        pay_price_cents: cents,
        pay_price_raw: pay_price.to_owned(),
        pay_time_raw: pay_time.to_owned(),
        raw: serde_json::to_string(params).unwrap_or_default(),
    })
}

pub fn verify_epay_notify_params(
    params: &BTreeMap<String, String>,
    secret: &str,
) -> Result<EpayNotifyPayload, String> {
    if secret.trim().is_empty() {
        return Err("EPay 商户密钥未配置".to_owned());
    }
    let sign = params.get("sign").map(String::as_str).unwrap_or("").trim();
    if sign.is_empty() || !verify_epay_signature(params, secret, sign) {
        return Err("EPay 回调签名校验失败".to_owned());
    }
    let out_trade_no = params
        .get("out_trade_no")
        .map(String::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    if out_trade_no.is_empty() {
        return Err("缺少 out_trade_no".to_owned());
    }
    let money_raw = params
        .get("money")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "缺少回调金额参数 money".to_owned())?
        .to_owned();
    let money_cents = parse_yuan_to_cents(&money_raw)?;
    if money_cents <= 0 {
        return Err("EPay 回调金额必须大于 0".to_owned());
    }
    let trade_no = params
        .get("trade_no")
        .map(String::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let trade_status = params
        .get("trade_status")
        .map(String::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    Ok(EpayNotifyPayload {
        out_trade_no,
        trade_no,
        trade_status,
        money_cents,
        money_raw,
    })
}

#[derive(Clone)]
pub struct SlidingWindowLimiter {
    window: Duration,
    hits: Arc<Mutex<HashMap<String, Vec<Instant>>>>,
}

impl SlidingWindowLimiter {
    pub fn new(window: Duration) -> Self {
        Self {
            window,
            hits: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn allow(&self, key: &str, max_hits: usize) -> bool {
        let now = Instant::now();
        let cutoff = now.checked_sub(self.window).unwrap_or(now);
        let mut guard = self.hits.lock().unwrap_or_else(|err| err.into_inner());
        let entry = guard.entry(key.to_owned()).or_default();
        entry.retain(|&ts| ts >= cutoff);
        if entry.len() >= max_hits.max(1) {
            return false;
        }
        entry.push(now);
        true
    }
}

pub fn csv_safe_cell(raw: &str) -> String {
    let trimmed = raw.trim();
    let neutralized = if trimmed.starts_with(['=', '+', '-', '@', '\t', '\r']) {
        format!("'{trimmed}")
    } else {
        trimmed.to_owned()
    };
    let escaped = neutralized.replace('"', "\"\"");
    format!("\"{escaped}\"")
}
