//! Configuration & settings models for `org.lux.payment-economy`.
//!
//! All provider secrets stay exclusively inside the plugin's private config file
//! (`LUX_PLUGIN_CONFIG_PATH`) or `<state-dir>/provider-settings.json` (`0600`) and are never
//! logged or echoed back in plaintext API responses.

use std::path::Path;

use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const PLUGIN_ID: &str = "org.lux.payment-economy";
pub const PLUGIN_NAME: &str = "支付与积分体系";
pub const PLUGIN_VERSION: &str = "0.1.0";
pub const KEEP_SECRET_SENTINEL: &str = "__KEEP__";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaymentGatewaySettings {
    #[serde(default = "default_provider")]
    pub provider: String,
    #[serde(default)]
    pub xorpay_aid: String,
    #[serde(default)]
    pub xorpay_app_secret: String,
    #[serde(default = "default_xorpay_api_base")]
    pub xorpay_api_base: String,
    #[serde(default = "default_pay_type")]
    pub xorpay_pay_type: String,
    #[serde(default)]
    pub epay_gateway_url: String,
    #[serde(default)]
    pub epay_pid: String,
    #[serde(default)]
    pub epay_key: String,
    #[serde(default = "default_pay_type")]
    pub epay_pay_type: String,
    #[serde(default)]
    pub notify_base_url: String,
    #[serde(default = "default_order_expire_seconds")]
    pub default_expire_seconds: u64,
    #[serde(default = "default_reconcile_interval_seconds")]
    pub reconcile_interval_seconds: u64,
    #[serde(default = "default_order_pending_limit")]
    pub order_pending_limit: usize,
    #[serde(default = "default_rate_limit_per_ip")]
    pub rate_limit_per_ip_per_min: usize,
    #[serde(default = "default_min_amount_cents")]
    pub min_amount_cents: i64,
    #[serde(default = "default_max_amount_cents")]
    pub max_amount_cents: i64,
    #[serde(default)]
    pub refund_enabled: bool,
    #[serde(default)]
    pub provisioning_secret: String,
}

fn default_provider() -> String {
    "xorpay".to_owned()
}
fn default_xorpay_api_base() -> String {
    "https://xorpay.com".to_owned()
}
fn default_pay_type() -> String {
    "alipay".to_owned()
}
fn default_order_expire_seconds() -> u64 {
    900
}
fn default_reconcile_interval_seconds() -> u64 {
    60
}
fn default_order_pending_limit() -> usize {
    5
}
fn default_rate_limit_per_ip() -> usize {
    30
}
fn default_min_amount_cents() -> i64 {
    10
}
fn default_max_amount_cents() -> i64 {
    500_000
}

impl Default for PaymentGatewaySettings {
    fn default() -> Self {
        Self {
            provider: default_provider(),
            xorpay_aid: String::new(),
            xorpay_app_secret: String::new(),
            xorpay_api_base: default_xorpay_api_base(),
            xorpay_pay_type: default_pay_type(),
            epay_gateway_url: String::new(),
            epay_pid: String::new(),
            epay_key: String::new(),
            epay_pay_type: default_pay_type(),
            notify_base_url: String::new(),
            default_expire_seconds: default_order_expire_seconds(),
            reconcile_interval_seconds: default_reconcile_interval_seconds(),
            order_pending_limit: default_order_pending_limit(),
            rate_limit_per_ip_per_min: default_rate_limit_per_ip(),
            min_amount_cents: default_min_amount_cents(),
            max_amount_cents: default_max_amount_cents(),
            refund_enabled: false,
            provisioning_secret: String::new(),
        }
    }
}

impl PaymentGatewaySettings {
    pub fn effective_provider(&self) -> String {
        let p = self.provider.trim().to_ascii_lowercase();
        if p.is_empty() {
            "xorpay".to_owned()
        } else {
            p
        }
    }

    pub fn effective_xorpay_api_base(&self) -> String {
        let raw = self.xorpay_api_base.trim().trim_end_matches('/');
        if raw.is_empty() {
            "https://xorpay.com".to_owned()
        } else {
            raw.to_owned()
        }
    }

    pub fn effective_expire_seconds(&self) -> u64 {
        self.default_expire_seconds.clamp(300, 7200)
    }

    pub fn is_provider_configured(&self) -> bool {
        match self.effective_provider().as_str() {
            "xorpay" => {
                !self.xorpay_aid.trim().is_empty() && !self.xorpay_app_secret.trim().is_empty()
            }
            "epay" => {
                !self.epay_gateway_url.trim().is_empty()
                    && !self.epay_pid.trim().is_empty()
                    && !self.epay_key.trim().is_empty()
            }
            "disabled" => true,
            _ => false,
        }
    }

    /// Returns a redacted public view suitable for Admin UI (never exposes secrets).
    pub fn redacted_view(&self) -> RedactedPaymentGatewaySettings {
        RedactedPaymentGatewaySettings {
            provider: self.effective_provider(),
            xorpay_aid: self.xorpay_aid.clone(),
            xorpay_app_secret_set: !self.xorpay_app_secret.trim().is_empty(),
            xorpay_api_base: self.effective_xorpay_api_base(),
            xorpay_pay_type: if self.xorpay_pay_type.trim().is_empty() {
                "alipay".to_owned()
            } else {
                self.xorpay_pay_type.clone()
            },
            epay_gateway_url: self.epay_gateway_url.clone(),
            epay_pid: self.epay_pid.clone(),
            epay_key_set: !self.epay_key.trim().is_empty(),
            epay_pay_type: if self.epay_pay_type.trim().is_empty() {
                "alipay".to_owned()
            } else {
                self.epay_pay_type.clone()
            },
            notify_base_url: self.notify_base_url.clone(),
            default_expire_seconds: self.effective_expire_seconds(),
            reconcile_interval_seconds: self.reconcile_interval_seconds.clamp(15, 3600),
            order_pending_limit: self.order_pending_limit.clamp(1, 50),
            rate_limit_per_ip_per_min: self.rate_limit_per_ip_per_min.clamp(5, 300),
            min_amount_cents: self.min_amount_cents.max(1),
            max_amount_cents: self.max_amount_cents.max(self.min_amount_cents.max(1)),
            refund_enabled: self.refund_enabled,
            provisioning_secret_set: !self.provisioning_secret.trim().is_empty(),
        }
    }

    /// Merges values from Lux's `LUX_PLUGIN_CONFIG_PATH` JSON file.
    pub fn merge_from_host_config_value(&mut self, value: &Value) {
        let Some(obj) = value.as_object() else {
            return;
        };
        if let Some(v) = obj.get("provider").and_then(Value::as_str)
            && !v.trim().is_empty()
        {
            self.provider = v.trim().to_ascii_lowercase();
        }
        if let Some(v) = obj.get("xorpayAid").and_then(Value::as_str)
            && !v.trim().is_empty()
        {
            self.xorpay_aid = v.trim().to_owned();
        }
        if let Some(v) = obj.get("xorpayAppSecret").and_then(Value::as_str)
            && !v.trim().is_empty()
            && v.trim() != KEEP_SECRET_SENTINEL
        {
            self.xorpay_app_secret = v.trim().to_owned();
        }
        if let Some(v) = obj.get("xorpayApiBase").and_then(Value::as_str)
            && !v.trim().is_empty()
        {
            self.xorpay_api_base = v.trim().to_owned();
        }
        if let Some(v) = obj.get("xorpayPayType").and_then(Value::as_str)
            && !v.trim().is_empty()
        {
            self.xorpay_pay_type = v.trim().to_ascii_lowercase();
        }
        if let Some(v) = obj.get("epayGatewayUrl").and_then(Value::as_str)
            && !v.trim().is_empty()
        {
            self.epay_gateway_url = v.trim().to_owned();
        }
        if let Some(v) = obj.get("epayPid").and_then(Value::as_str)
            && !v.trim().is_empty()
        {
            self.epay_pid = v.trim().to_owned();
        }
        if let Some(v) = obj.get("epayKey").and_then(Value::as_str)
            && !v.trim().is_empty()
            && v.trim() != KEEP_SECRET_SENTINEL
        {
            self.epay_key = v.trim().to_owned();
        }
        if let Some(v) = obj.get("epayPayType").and_then(Value::as_str)
            && !v.trim().is_empty()
        {
            self.epay_pay_type = v.trim().to_ascii_lowercase();
        }
        if let Some(v) = obj.get("notifyBaseUrl").and_then(Value::as_str)
            && !v.trim().is_empty()
        {
            self.notify_base_url = v.trim().to_owned();
        }
        if let Some(v) = obj.get("provisioningSecret").and_then(Value::as_str)
            && !v.trim().is_empty()
            && v.trim() != KEEP_SECRET_SENTINEL
        {
            self.provisioning_secret = v.trim().to_owned();
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedactedPaymentGatewaySettings {
    pub provider: String,
    pub xorpay_aid: String,
    pub xorpay_app_secret_set: bool,
    pub xorpay_api_base: String,
    pub xorpay_pay_type: String,
    pub epay_gateway_url: String,
    pub epay_pid: String,
    pub epay_key_set: bool,
    pub epay_pay_type: String,
    pub notify_base_url: String,
    pub default_expire_seconds: u64,
    pub reconcile_interval_seconds: u64,
    pub order_pending_limit: usize,
    pub rate_limit_per_ip_per_min: usize,
    pub min_amount_cents: i64,
    pub max_amount_cents: i64,
    pub refund_enabled: bool,
    pub provisioning_secret_set: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdatePaymentGatewaySettingsRequest {
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub xorpay_aid: Option<String>,
    #[serde(default)]
    pub xorpay_app_secret: Option<String>,
    #[serde(default)]
    pub xorpay_api_base: Option<String>,
    #[serde(default)]
    pub xorpay_pay_type: Option<String>,
    #[serde(default)]
    pub epay_gateway_url: Option<String>,
    #[serde(default)]
    pub epay_pid: Option<String>,
    #[serde(default)]
    pub epay_key: Option<String>,
    #[serde(default)]
    pub epay_pay_type: Option<String>,
    #[serde(default)]
    pub notify_base_url: Option<String>,
    #[serde(default)]
    pub default_expire_seconds: Option<u64>,
    #[serde(default)]
    pub reconcile_interval_seconds: Option<u64>,
    #[serde(default)]
    pub order_pending_limit: Option<usize>,
    #[serde(default)]
    pub rate_limit_per_ip_per_min: Option<usize>,
    #[serde(default)]
    pub min_amount_cents: Option<i64>,
    #[serde(default)]
    pub max_amount_cents: Option<i64>,
    #[serde(default)]
    pub refund_enabled: Option<bool>,
    #[serde(default)]
    pub provisioning_secret: Option<String>,
}

/// Economy & quota billing rules stored in `economy_settings`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EconomySettings {
    #[serde(default = "default_currency_name")]
    pub currency_name: String,
    #[serde(default = "default_checkin_min")]
    pub checkin_min_granules: i64,
    #[serde(default = "default_checkin_max")]
    pub checkin_max_granules: i64,
    #[serde(default = "default_streak_7_bonus")]
    pub checkin_streak_7_bonus: i64,
    #[serde(default = "default_streak_30_bonus")]
    pub checkin_streak_30_bonus: i64,
    #[serde(default = "default_true")]
    pub points_discount_enabled: bool,
    /// Number of granules equal to 1.00 CNY (100 cents). Default: 100 granules = 1 CNY.
    #[serde(default = "default_granules_per_yuan")]
    pub granules_per_yuan: i64,
    /// Max percentage of order amount discountable via points (0-100).
    #[serde(default = "default_max_discount_pct")]
    pub max_discount_percent: i64,
    /// Cashback granules awarded per 1.00 CNY paid.
    #[serde(default = "default_cashback_per_yuan")]
    pub cashback_granules_per_yuan: i64,
    /// Granules required for self-unban after grace-period expiry ban.
    #[serde(default = "default_self_unban_cost")]
    pub self_unban_cost_granules: i64,
    /// Days granted upon self-unban.
    #[serde(default = "default_self_unban_days")]
    pub self_unban_extend_days: i64,
    /// Whether grace-period expiry worker is enabled.
    #[serde(default = "default_true")]
    pub grace_enabled: bool,
    /// Grace window in days after user `expires_at` before automatic ban.
    #[serde(default = "default_grace_days")]
    pub grace_days: i64,
    /// Fee percentage (0-50) charged when a regular user creates a red-packet coupon.
    #[serde(default = "default_redpacket_fee_pct")]
    pub user_redpacket_fee_percent: i64,
    /// Default granules charged per `quota.reserve` action (`media_request`). 0 = free.
    #[serde(default = "default_media_request_cost")]
    pub media_request_cost_granules: i64,
    /// Whether `quota.charge_hook` is enabled for host media requests.
    #[serde(default = "default_true")]
    pub quota_charge_enabled: bool,
}

fn default_currency_name() -> String {
    "积分".to_owned()
}
fn default_checkin_min() -> i64 {
    10
}
fn default_checkin_max() -> i64 {
    30
}
fn default_streak_7_bonus() -> i64 {
    50
}
fn default_streak_30_bonus() -> i64 {
    200
}
fn default_true() -> bool {
    true
}
fn default_granules_per_yuan() -> i64 {
    100
}
fn default_max_discount_pct() -> i64 {
    50
}
fn default_cashback_per_yuan() -> i64 {
    10
}
fn default_self_unban_cost() -> i64 {
    200
}
fn default_self_unban_days() -> i64 {
    3
}
fn default_grace_days() -> i64 {
    3
}
fn default_redpacket_fee_pct() -> i64 {
    5
}
fn default_media_request_cost() -> i64 {
    20
}

impl Default for EconomySettings {
    fn default() -> Self {
        Self {
            currency_name: default_currency_name(),
            checkin_min_granules: default_checkin_min(),
            checkin_max_granules: default_checkin_max(),
            checkin_streak_7_bonus: default_streak_7_bonus(),
            checkin_streak_30_bonus: default_streak_30_bonus(),
            points_discount_enabled: true,
            granules_per_yuan: default_granules_per_yuan(),
            max_discount_percent: default_max_discount_pct(),
            cashback_granules_per_yuan: default_cashback_per_yuan(),
            self_unban_cost_granules: default_self_unban_cost(),
            self_unban_extend_days: default_self_unban_days(),
            grace_enabled: true,
            grace_days: default_grace_days(),
            user_redpacket_fee_percent: default_redpacket_fee_pct(),
            media_request_cost_granules: default_media_request_cost(),
            quota_charge_enabled: true,
        }
    }
}

/// Ensures a 32-byte AES-256-GCM key exists for encrypting `plan_new` order passwords.
///
/// If `configured_secret` is non-empty, derives a deterministic 32-byte key from it; otherwise
/// loads or creates `<state_dir>/.provisioning.key` with `0600` permissions.
pub fn resolve_provisioning_key(
    state_dir: &Path,
    configured_secret: &str,
) -> Result<[u8; 32], String> {
    let trimmed = configured_secret.trim();
    if !trimmed.is_empty() {
        let mut hasher = Sha256::new();
        hasher.update(b"lux-payment-economy-provisioning-v1:");
        hasher.update(trimmed.as_bytes());
        let digest = hasher.finalize();
        let mut key = [0u8; 32];
        key.copy_from_slice(&digest);
        return Ok(key);
    }

    let key_path = state_dir.join(".provisioning.key");
    if let Ok(raw) = std::fs::read_to_string(&key_path) {
        let decoded = hex::decode(raw.trim()).ok();
        if let Some(bytes) = decoded
            && bytes.len() == 32
        {
            let mut key = [0u8; 32];
            key.copy_from_slice(&bytes);
            return Ok(key);
        }
    }

    std::fs::create_dir_all(state_dir)
        .map_err(|err| format!("创建插件状态目录失败: {err}"))?;
    let mut key = [0u8; 32];
    OsRng.fill_bytes(&mut key);
    let encoded = hex::encode(key);
    std::fs::write(&key_path, encoded.as_bytes())
        .map_err(|err| format!("写入加密密钥文件失败: {err}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(key)
}

pub fn write_private_json_file<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|err| format!("创建目录失败: {err}"))?;
    }
    let tmp = path.with_extension("json.tmp");
    let data = serde_json::to_vec_pretty(value)
        .map_err(|err| format!("序列化配置文件失败: {err}"))?;
    std::fs::write(&tmp, data).map_err(|err| format!("写入临时配置文件失败: {err}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, path).map_err(|err| format!("替换配置文件失败: {err}"))?;
    Ok(())
}
