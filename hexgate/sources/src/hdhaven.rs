//! 栖影 HDHaven 官方 OPENAPI 资源源实现。
//!
//! 鉴权方式：
//! - **默认借用中转模式**（未填自有 `app_key` 且 `use_borrowed_app = true`）：
//!   API 与 OAuth 换令牌走内置中转（默认 `https://relay.xclogc.top`，不带 `X-HDHaven-App-Key`，
//!   由中转服务端代为注入已过审应用密钥），请求仅携带 `Authorization: Bearer hdt_…`；
//!   OAuth 授权页仍走栖影原站 `https://hdhaven.com/oauth/authorize`。
//! - **自有应用直连模式**（填写了自有 `app_key`）：
//!   直连 `base_url` 并携带双头 `Authorization: Bearer hdt_…` + `X-HDHaven-App-Key: hda_…`。

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dashmap::DashMap;
use hexgate_core::config::PluginInstanceConfig;
use hexgate_core::{HexError, Result};
use hexgate_sources::{
    DiagnoseCheck, ResourceSource, SearchQuery, SourceActionResponse, SourceDiagnoseResult,
    SourceItem, SourceItemsResponse, SourcePayload,
};
use hexgate_subscription::CandidateInput;
use hexgate_vfs_sdk::{extra_bool, extra_str, extra_u64, extra_vec_str};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use url::Url;
use uuid::Uuid;

pub const HDHAVEN_PLUGIN_ID: &str = "hdhaven";
pub const HDHAVEN_DEFAULT_BASE_URL: &str = "https://hdhaven.com";
pub const HDHAVEN_DEFAULT_REDIRECT_URI: &str = "http://localhost/hdhaven/callback";
pub const HDHAVEN_DEFAULT_SCOPE: &str =
    "account:read checkin:write resources:read resources:unlock";

/// 内置借用的已过审应用 `client_id`（公开标识，仅用于原站 OAuth 授权页）。
/// 对应 `ttd-hdhaven v0.7.48+` 中转架构：插件不再内置明文 `app_key`，
/// 真实应用密钥只存放在中转服务端；用户填写了自有 `client_id` / `app_key` 时优先直连原站。
pub const HDHAVEN_BORROWED_CLIENT_ID: &str = "aeb13342-38f4-447d-aa45-6fad0fc45a21";
/// 内置借用中转基地址（API 与 OAuth 换令牌走此地址，且不发送 `X-HDHaven-App-Key` 头）。
pub const HDHAVEN_DEFAULT_RELAY_URL: &str = "https://relay.xclogc.top";

const API_PATH_PREFIX: &str = "/api/openapi/v1";
const OAUTH_AUTHORIZE_PATH: &str = "/oauth/authorize";
const OAUTH_TOKEN_EXCHANGE_PATH: &str = "/api/openapi/oauth/token";
const MAX_API_BODY_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_MIN_GAP: Duration = Duration::from_millis(1200);
const DEFAULT_TIMEOUT_SEC: u64 = 30;
const MAX_COOLDOWN_SEC: u64 = 600;
const DEFAULT_COOLDOWN_SEC: u64 = 30;
const OAUTH_SESSION_TTL: Duration = Duration::from_secs(15 * 60);
const MAX_OAUTH_SESSIONS: usize = 128;

#[derive(Debug, Clone)]
pub struct HdhavenConfig {
    pub id: String,
    pub base_url: String,
    pub relay_url: String,
    pub client_id: String,
    pub app_key: String,
    pub use_borrowed_app: bool,
    pub access_token: String,
    pub oauth_account_label: String,
    pub accounts_raw: String,
    pub max_unlock_points: i32,
    pub proxy_url: Option<String>,
    pub insecure_tls: bool,
    pub timeout_sec: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HdhavenAccountEntry {
    pub label: String,
    pub access_token: String,
    pub is_primary: bool,
}

impl HdhavenConfig {
    pub fn from_plugin_instance(
        id: &str,
        cfg: &PluginInstanceConfig,
        proxy_url: Option<String>,
    ) -> Self {
        let base_url = {
            let s = cfg.base_url.trim();
            if !s.is_empty() {
                s.to_owned()
            } else {
                let ext = extra_str(cfg, "base_url");
                if !ext.is_empty() {
                    ext
                } else {
                    HDHAVEN_DEFAULT_BASE_URL.to_owned()
                }
            }
        };

        let relay_url = extra_str(cfg, "relay_url");
        let client_id = extra_str(cfg, "client_id");

        let app_key = {
            let s = cfg.token.trim();
            if !s.is_empty() {
                s.to_owned()
            } else {
                extra_str(cfg, "app_key")
            }
        };

        let access_token = {
            let s = cfg.password.trim();
            if !s.is_empty() {
                s.to_owned()
            } else {
                extra_str(cfg, "access_token")
            }
        };

        let oauth_account_label = extra_str(cfg, "oauth_account_label");
        let accounts_raw = {
            let raw = extra_str(cfg, "accounts");
            if !raw.is_empty() {
                raw
            } else {
                extra_vec_str(cfg, "accounts").join("\n")
            }
        };

        let use_borrowed_app = extra_bool(cfg, "use_borrowed_app", true);
        let max_unlock_points = extra_u64(cfg, "max_unlock_points", 0).min(i32::MAX as u64) as i32;
        let timeout_sec = extra_u64(cfg, "timeout_sec", DEFAULT_TIMEOUT_SEC).max(5);
        let insecure_tls = cfg.insecure_tls || extra_bool(cfg, "insecure_tls", false);

        Self {
            id: id.to_owned(),
            base_url,
            relay_url,
            client_id,
            app_key,
            use_borrowed_app,
            access_token,
            oauth_account_label,
            accounts_raw,
            max_unlock_points,
            proxy_url,
            insecure_tls,
            timeout_sec,
        }
    }

    pub fn effective_client_id(&self) -> String {
        resolve_effective_client_id(&self.client_id, self.use_borrowed_app)
    }

    pub fn effective_api_endpoint(&self) -> Result<(String, Option<String>, bool)> {
        resolve_api_endpoint(
            &self.base_url,
            &self.app_key,
            &self.relay_url,
            self.use_borrowed_app,
        )
    }
}

fn strip_bearer_prefix(raw: &str) -> &str {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed
        .strip_prefix("Bearer ")
        .or_else(|| trimmed.strip_prefix("bearer "))
        .or_else(|| trimmed.strip_prefix("BEARER "))
    {
        rest.trim()
    } else {
        trimmed
    }
}

fn parse_account_line(raw_line: &str) -> Option<(Option<String>, String)> {
    let line = raw_line.trim();
    if line.is_empty() || line.starts_with('#') || line.starts_with("//") {
        return None;
    }

    // Bare token or `Bearer hdt_...`
    let stripped = strip_bearer_prefix(line);
    if stripped.to_ascii_lowercase().starts_with("hdt_") && !stripped.contains(char::is_whitespace)
    {
        return Some((None, stripped.to_owned()));
    }

    // Explicit `label|token`, `label\ttoken`, or `label=token`
    for sep in ['|', '\t', '='] {
        if let Some((left, right)) = line.split_once(sep) {
            let tok = strip_bearer_prefix(right);
            if !tok.is_empty() && !tok.contains(char::is_whitespace) {
                let lbl = left.trim();
                let label = if lbl.is_empty() {
                    None
                } else {
                    Some(lbl.to_owned())
                };
                return Some((label, tok.to_owned()));
            }
        }
    }

    // `label:token` (split at last `:` so labels like `pdz(#11135):hdt_...` or `号1:主:hdt_...` work)
    if let Some((left, right)) = line.rsplit_once(':') {
        let tok = strip_bearer_prefix(right);
        if !tok.is_empty() && !tok.contains(char::is_whitespace) {
            let lbl = left.trim();
            let label = if lbl.is_empty() {
                None
            } else {
                Some(lbl.to_owned())
            };
            return Some((label, tok.to_owned()));
        }
    }

    if !stripped.is_empty() {
        return Some((None, stripped.to_owned()));
    }
    None
}

/// 去掉 `oauth_account_label` 中用于概览展示的 `" 等 N 个账号"` 后缀，避免重复叠加。
fn strip_multi_account_suffix(label: &str) -> &str {
    let trimmed = label.trim();
    if let Some(idx) = trimmed.rfind(" 等 ") {
        let tail = &trimmed[idx + " 等 ".len()..];
        if let Some(num_part) = tail.strip_suffix(" 个账号")
            && !num_part.is_empty()
            && num_part.chars().all(|c| c.is_ascii_digit())
        {
            return trimmed[..idx].trim();
        }
    }
    trimmed
}

fn format_pool_account_line(label: &str, token: &str) -> String {
    let clean_tok = strip_bearer_prefix(token);
    let clean_lbl: String = strip_multi_account_suffix(label)
        .chars()
        .map(|c| match c {
            '\r' | '\n' | '\t' | '|' | '=' | ':' => ' ',
            _ => c,
        })
        .collect();
    let clean_lbl = clean_lbl.split_whitespace().collect::<Vec<_>>().join(" ");
    if clean_lbl.is_empty() {
        clean_tok.to_owned()
    } else {
        format!("{clean_lbl}:{clean_tok}")
    }
}

fn format_oauth_summary_label(primary_label: &str, total_accounts: usize) -> String {
    let base = strip_multi_account_suffix(primary_label);
    let base = if base.is_empty() { "主账号" } else { base };
    if total_accounts <= 1 {
        base.to_owned()
    } else {
        format!("{base} 等 {total_accounts} 个账号")
    }
}

/// 解析主 `access_token` 与多行 `accounts` 账号池并按 Token 自动去重。
/// 返回 `(去重后的账号列表, 来自 accounts 字段的有效条目数)`。
pub fn parse_hdhaven_accounts(
    primary_token: &str,
    primary_label: &str,
    accounts_raw: &str,
) -> (Vec<HdhavenAccountEntry>, usize) {
    let mut entries: Vec<HdhavenAccountEntry> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    let primary_tok = strip_bearer_prefix(primary_token);
    if !primary_tok.is_empty() {
        let label = {
            let l = strip_multi_account_suffix(primary_label);
            if l.is_empty() {
                "主账号".to_owned()
            } else {
                l.to_owned()
            }
        };
        seen.insert(primary_tok.to_owned());
        entries.push(HdhavenAccountEntry {
            label,
            access_token: primary_tok.to_owned(),
            is_primary: true,
        });
    }

    let mut extra_valid_count = 0usize;
    for raw_line in accounts_raw.lines() {
        let Some((opt_label, tok)) = parse_account_line(raw_line) else {
            continue;
        };
        extra_valid_count += 1;
        if seen.contains(&tok) {
            // 若主账号用的是默认标签且多账号行给了自定义别名，顺便升级展示别名
            if let Some(custom_lbl) = opt_label
                && let Some(existing) = entries.iter_mut().find(|e| e.access_token == tok)
                && existing.label == "主账号"
            {
                existing.label = custom_lbl;
            }
            continue;
        }
        seen.insert(tok.clone());
        let label = opt_label.unwrap_or_else(|| format!("账号 #{}", entries.len() + 1));
        entries.push(HdhavenAccountEntry {
            label,
            access_token: tok,
            is_primary: false,
        });
    }

    (entries, extra_valid_count)
}

fn mask_token_hint(token: &str) -> String {
    let chars: Vec<char> = token.trim().chars().collect();
    if chars.len() <= 14 {
        return "••••".to_owned();
    }
    let head: String = chars.iter().take(8).collect();
    let tail: String = chars[chars.len() - 4..].iter().collect();
    format!("{head}••••{tail}")
}

pub fn resolve_effective_client_id(own: &str, use_borrowed: bool) -> String {
    let trimmed = own.trim();
    if !trimmed.is_empty() {
        trimmed.to_owned()
    } else if use_borrowed {
        HDHAVEN_BORROWED_CLIENT_ID.to_owned()
    } else {
        String::new()
    }
}

/// 解析 API 与 OAuth 换令牌的有效目标。
/// 返回 `(api_base_url, optional_app_key, using_relay)`：
/// - 填了自有 `own_app_key`：直连 `base_url` 并带 `X-HDHaven-App-Key` 头；
/// - 留空且 `use_borrowed == true`：走内置中转（或自定义 `relay_url`），不带 `X-HDHaven-App-Key` 头；
/// - 留空且 `use_borrowed == false`：报错提示配置自有应用凭证。
pub fn resolve_api_endpoint(
    base_url: &str,
    own_app_key: &str,
    relay_url: &str,
    use_borrowed: bool,
) -> Result<(String, Option<String>, bool)> {
    let trimmed_key = own_app_key.trim();
    if !trimmed_key.is_empty() {
        return Ok((
            normalize_base_url(base_url)?,
            Some(trimmed_key.to_owned()),
            false,
        ));
    }
    if use_borrowed {
        let effective_relay = if relay_url.trim().is_empty() {
            HDHAVEN_DEFAULT_RELAY_URL
        } else {
            relay_url
        };
        return Ok((normalize_base_url(effective_relay)?, None, true));
    }
    Err(HexError::InvalidInput(
        "缺少栖影应用凭证（app_key / hda_），且已关闭内置借用中转回落".into(),
    ))
}

#[derive(Debug, Default)]
struct ThrottleState {
    last_req_at: Option<Instant>,
    cooldown_until: Option<Instant>,
}

pub struct HdhavenClient {
    api_base_url: String,
    app_key: Option<String>,
    access_token: String,
    http: reqwest::Client,
    min_gap: Duration,
    throttle: Mutex<ThrottleState>,
}

impl HdhavenClient {
    pub fn new(
        api_base_url: &str,
        app_key: Option<&str>,
        access_token: &str,
        proxy_url: Option<&str>,
        insecure_tls: bool,
        timeout_sec: u64,
    ) -> Result<Self> {
        let api_base_url = normalize_base_url(api_base_url)?;
        let http = build_http_client(timeout_sec, proxy_url, insecure_tls)?;
        let normalized_key = app_key
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Ok(Self {
            api_base_url,
            app_key: normalized_key,
            access_token: access_token.trim().to_owned(),
            http,
            min_gap: DEFAULT_MIN_GAP,
            throttle: Mutex::new(ThrottleState::default()),
        })
    }

    #[cfg(test)]
    fn with_min_gap(mut self, gap: Duration) -> Self {
        self.min_gap = gap;
        self
    }

    async fn throttle(&self) -> Result<()> {
        loop {
            let wait = {
                let mut st = self.throttle.lock().await;
                let now = Instant::now();
                if let Some(until) = st.cooldown_until {
                    if now < until {
                        let rem = until.saturating_duration_since(now).as_secs().max(1);
                        return Err(HexError::RateLimited(format!(
                            "栖影账号限流冷却中（剩余 {rem} 秒）"
                        )));
                    }
                    st.cooldown_until = None;
                }
                let mut need = Duration::ZERO;
                if !self.min_gap.is_zero()
                    && let Some(last) = st.last_req_at
                {
                    let elapsed = now.saturating_duration_since(last);
                    if elapsed < self.min_gap {
                        need = self.min_gap - elapsed;
                    }
                }
                if need.is_zero() {
                    st.last_req_at = Some(now);
                    return Ok(());
                }
                need
            };
            tokio::time::sleep(wait).await;
        }
    }

    async fn set_cooldown(&self, seconds: u64) {
        let clamped = if seconds == 0 {
            DEFAULT_COOLDOWN_SEC
        } else {
            seconds.min(MAX_COOLDOWN_SEC)
        };
        let mut st = self.throttle.lock().await;
        st.cooldown_until = Some(Instant::now() + Duration::from_secs(clamped));
    }

    pub async fn cooldown_remaining_secs(&self) -> u64 {
        let mut st = self.throttle.lock().await;
        if let Some(until) = st.cooldown_until {
            let now = Instant::now();
            if now < until {
                return until.saturating_duration_since(now).as_secs().max(1);
            }
            st.cooldown_until = None;
        }
        0
    }

    async fn do_json<T: DeserializeOwned>(
        &self,
        method: reqwest::Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<T> {
        self.do_json_with_meta(method, path, query, body)
            .await
            .map(|(data, _)| data)
    }

    async fn do_json_with_meta<T: DeserializeOwned>(
        &self,
        method: reqwest::Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<(T, Option<ApiMeta>)> {
        if self.access_token.is_empty() {
            return Err(HexError::Auth(
                "尚未完成栖影 OAuth 授权（缺少 hdt_ Token）".into(),
            ));
        }

        self.throttle().await?;

        let mut url = Url::parse(&format!("{}{}{}", self.api_base_url, API_PATH_PREFIX, path))
            .map_err(|e| HexError::InvalidInput(format!("栖影请求地址无效: {e}")))?;
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in query {
                pairs.append_pair(k, v);
            }
        }

        let mut req = self
            .http
            .request(method, url)
            .header("Authorization", format!("Bearer {}", self.access_token))
            .header("Accept", "application/json");
        if let Some(ref key) = self.app_key {
            req = req.header("X-HDHaven-App-Key", key);
        }
        if let Some(payload) = body {
            req = req.json(payload);
        }

        let resp = req
            .send()
            .await
            .map_err(|e| HexError::Network(format!("请求栖影 OPENAPI 失败: {e}")))?;
        let status = resp.status();
        let raw = read_limited_body(resp, MAX_API_BODY_BYTES).await?;

        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let api_err = parse_hdhaven_api_error(&raw);
            self.set_cooldown(api_err.retry_after.unwrap_or(0)).await;
            let code = if api_err.code.is_empty() {
                "RATE_LIMITED"
            } else {
                api_err.code.as_str()
            };
            let msg = if api_err.message.is_empty() {
                "请求过于频繁"
            } else {
                api_err.message.as_str()
            };
            return Err(HexError::RateLimited(format!(
                "栖影接口错误({code}): {msg}"
            )));
        }

        if !status.is_success() {
            let api_err = parse_hdhaven_api_error(&raw);
            let detail = if api_err.code == "INVALID_APP_CREDENTIAL" {
                format!(
                    "栖影接口错误(INVALID_APP_CREDENTIAL): {}（请检查自有应用凭证 app_key，或清空 app_key 并启用内置借用中转）",
                    api_err.message
                )
            } else if !api_err.code.is_empty() {
                format!("栖影接口错误({}): {}", api_err.code, api_err.message)
            } else {
                let fallback = String::from_utf8_lossy(&raw).trim().to_owned();
                format!("栖影接口错误(HTTP {}): {}", status.as_u16(), fallback)
            };
            return Err(match status.as_u16() {
                401 => HexError::Auth(detail),
                403 => HexError::RiskBlocked(detail),
                404 => HexError::NotFound(detail),
                _ => HexError::Upstream {
                    code: i64::from(status.as_u16()),
                    message: detail,
                },
            });
        }

        let env: ApiEnvelope = serde_json::from_slice(&raw).map_err(|e| HexError::Upstream {
            code: 502,
            message: format!("解析栖影响应失败: {e}"),
        })?;
        let data_val = env.data.unwrap_or(Value::Null);
        let parsed = serde_json::from_value::<T>(data_val).map_err(|e| HexError::Upstream {
            code: 502,
            message: format!("解析栖影 data 失败: {e}"),
        })?;
        Ok((parsed, env.meta))
    }
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    let opt = Option::<T>::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

#[derive(Debug, Default, Deserialize)]
struct HdhavenApiError {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    code: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    message: String,
    #[serde(default)]
    retry_after: Option<u64>,
    #[serde(default)]
    error: Option<Box<HdhavenApiError>>,
}

fn parse_hdhaven_api_error(raw: &[u8]) -> HdhavenApiError {
    let mut parsed = serde_json::from_slice::<HdhavenApiError>(raw).unwrap_or_default();
    if parsed.code.is_empty()
        && parsed.message.is_empty()
        && let Some(nested) = parsed.error.take()
    {
        return *nested;
    }
    parsed
}

#[derive(Debug, Default, Deserialize)]
struct ApiMeta {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    page: u64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    page_size: u64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    total: u64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    total_pages: u64,
}

#[derive(Debug, Deserialize)]
struct ApiEnvelope {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    #[allow(dead_code)]
    success: bool,
    #[serde(default)]
    data: Option<Value>,
    #[serde(default)]
    meta: Option<ApiMeta>,
}

#[derive(Debug, Default, Deserialize)]
struct HdhavenResource {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    slug: String,
    #[serde(default)]
    tmdb_id: Value,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    media_type: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    title: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    media_title: String,
    #[serde(default)]
    media_year: Value,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    media_overview: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    poster_path: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    backdrop_path: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pan_type: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    share_size: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    links_count: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    file_count: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    episode_range: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    release_status: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    episode_count: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    latest_episode: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    new_episode_count: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    version_tags: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    video_resolution: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    source: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    subtitle_language: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    subtitle_type: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    remark: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    genres: Vec<String>,
    #[serde(default)]
    douban_rating: Value,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    unlock_points: i32,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    original_points: i32,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    hide_link: bool,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    is_unlocked: bool,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    validate_status: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    created_at: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    updated_at: String,
}

#[derive(Debug, Default, Deserialize)]
struct HdhavenMe {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    user_number: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    nickname: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    points: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    is_member: bool,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    checkin_today: bool,
    #[serde(default)]
    daily_quota: Option<Value>,
    #[serde(default)]
    level: Option<Value>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    level_name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    member_type: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    member_expires_at: String,
}

#[derive(Debug, Default, Deserialize)]
struct HdhavenUnlockResponse {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    url: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    access_code: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    already_owned: bool,
    #[serde(default)]
    points_left: Option<i64>,
    #[serde(default)]
    points_spent: Option<i32>,
}

#[derive(Debug, Default, Deserialize)]
pub struct HdhavenTokenResponse {
    #[serde(default)]
    pub access_token: String,
    #[serde(default)]
    pub token_type: String,
    #[serde(default)]
    pub scope: String,
    #[serde(default)]
    pub user_number: i64,
}

struct HdhavenAccountSlot {
    index: usize,
    label: String,
    is_primary: bool,
    token_hint: String,
    client: HdhavenClient,
    cached_points: Mutex<Option<i64>>,
    cached_checkin_today: Mutex<Option<bool>>,
    cached_user_number: Mutex<Option<i64>>,
    cached_nickname: Mutex<Option<String>>,
}

impl HdhavenAccountSlot {
    async fn display_label(&self) -> String {
        let trimmed = self.label.trim();
        let is_generic = trimmed.is_empty() || trimmed == "主账号" || trimmed.starts_with("账号 #");
        if is_generic {
            let nick = self
                .cached_nickname
                .lock()
                .await
                .clone()
                .unwrap_or_default();
            let num = self.cached_user_number.lock().await.unwrap_or(0);
            if !nick.is_empty() && num > 0 {
                return format!("{nick} (#{num})");
            }
            if !nick.is_empty() {
                return nick;
            }
            if num > 0 {
                return format!("用户 #{num}");
            }
        }
        self.label.clone()
    }

    async fn record_me(&self, me: &HdhavenMe) {
        *self.cached_points.lock().await = Some(me.points);
        *self.cached_checkin_today.lock().await = Some(me.checkin_today);
        if me.user_number > 0 {
            *self.cached_user_number.lock().await = Some(me.user_number);
        }
        let nick = me.nickname.trim();
        if !nick.is_empty() {
            *self.cached_nickname.lock().await = Some(nick.to_owned());
        }
    }

    async fn record_points_left(&self, points_left: Option<i64>) {
        if let Some(pts) = points_left {
            *self.cached_points.lock().await = Some(pts);
        }
    }
}

pub struct HdhavenSource {
    id: String,
    base_url: String,
    relay_url: String,
    api_base_url: String,
    client_id: String,
    app_key: Option<String>,
    use_borrowed_app: bool,
    using_relay: bool,
    max_unlock_points: i32,
    proxy_url: Option<String>,
    insecure_tls: bool,
    timeout_sec: u64,
    accounts: Vec<Arc<HdhavenAccountSlot>>,
    extra_accounts_count: usize,
    rr_cursor: AtomicUsize,
}

impl HdhavenSource {
    pub fn from_config(cfg: HdhavenConfig) -> Result<Self> {
        let (api_base_url, app_key, using_relay) = cfg.effective_api_endpoint()?;

        let (entries, extra_accounts_count) = parse_hdhaven_accounts(
            &cfg.access_token,
            &cfg.oauth_account_label,
            &cfg.accounts_raw,
        );

        let base_url = normalize_base_url(&cfg.base_url)?;
        let client_id = cfg.effective_client_id();

        let mut accounts = Vec::with_capacity(entries.len());
        for (idx, entry) in entries.into_iter().enumerate() {
            let client = HdhavenClient::new(
                &api_base_url,
                app_key.as_deref(),
                &entry.access_token,
                cfg.proxy_url.as_deref(),
                cfg.insecure_tls,
                cfg.timeout_sec,
            )?;
            let token_hint = mask_token_hint(&entry.access_token);
            accounts.push(Arc::new(HdhavenAccountSlot {
                index: idx,
                label: entry.label,
                is_primary: entry.is_primary,
                token_hint,
                client,
                cached_points: Mutex::new(None),
                cached_checkin_today: Mutex::new(None),
                cached_user_number: Mutex::new(None),
                cached_nickname: Mutex::new(None),
            }));
        }

        Ok(Self {
            id: cfg.id,
            base_url,
            relay_url: cfg.relay_url.trim().to_owned(),
            api_base_url,
            client_id,
            app_key,
            use_borrowed_app: cfg.use_borrowed_app,
            using_relay,
            max_unlock_points: cfg.max_unlock_points.max(0),
            proxy_url: cfg.proxy_url,
            insecure_tls: cfg.insecure_tls,
            timeout_sec: cfg.timeout_sec,
            accounts,
            extra_accounts_count,
            rr_cursor: AtomicUsize::new(0),
        })
    }

    pub fn from_plugin_instance(
        id: &str,
        cfg: &PluginInstanceConfig,
        proxy_url: Option<String>,
    ) -> Result<Self> {
        Self::from_config(HdhavenConfig::from_plugin_instance(id, cfg, proxy_url))
    }

    pub fn app_key(&self) -> Option<&str> {
        self.app_key.as_deref()
    }

    pub fn api_base_url(&self) -> &str {
        &self.api_base_url
    }

    pub fn using_relay(&self) -> bool {
        self.using_relay
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    pub fn account_count(&self) -> usize {
        self.accounts.len()
    }

    /// 将一次新的 OAuth 授权结果智能合并进当前实例账号池：
    /// - 同账号（同 `user_number` 或同 Token）重新授权：原地刷新 Token；
    /// - 不同账号（例如无痕窗口授权第 2/3/4... 个号）：保留原主账号并自动追加到 `accounts` 多账号池；
    /// - 单主号失效（401）时重新授权：直接替换失效主号。
    pub async fn plan_oauth_merge(
        &self,
        new_token: &str,
        new_label: &str,
        new_user_number: i64,
    ) -> OAuthMergePlan {
        let mut join_set = JoinSet::new();
        for (idx, slot) in self.accounts.iter().enumerate() {
            let cached_num = *slot.cached_user_number.lock().await;
            if cached_num.is_some() {
                continue;
            }
            let slot = Arc::clone(slot);
            join_set.spawn(async move {
                let res = slot
                    .client
                    .do_json::<HdhavenMe>(reqwest::Method::GET, "/me", &[], None)
                    .await;
                match res {
                    Ok(me) => {
                        slot.record_me(&me).await;
                        (idx, false)
                    }
                    Err(HexError::Auth(_)) => (idx, true),
                    Err(_) => (idx, false),
                }
            });
        }

        let mut auth_failed = vec![false; self.accounts.len()];
        while let Some(joined) = join_set.join_next().await {
            if let Ok((idx, is_auth_err)) = joined
                && idx < auth_failed.len()
            {
                auth_failed[idx] = is_auth_err;
            }
        }

        let mut primary_opt: Option<(usize, &Arc<HdhavenAccountSlot>)> = None;
        let mut extra_slots: Vec<(usize, &Arc<HdhavenAccountSlot>)> = Vec::new();
        for (idx, slot) in self.accounts.iter().enumerate() {
            if slot.is_primary && primary_opt.is_none() {
                primary_opt = Some((idx, slot));
            } else {
                extra_slots.push((idx, slot));
            }
        }

        let matches_slot = |slot_tok: &str, slot_num: Option<i64>| -> bool {
            slot_tok == new_token || (new_user_number > 0 && slot_num == Some(new_user_number))
        };

        if let Some((p_idx, p_slot)) = primary_opt {
            let p_num = *p_slot.cached_user_number.lock().await;
            let replace_dead_primary = extra_slots.is_empty() && auth_failed[p_idx];
            if matches_slot(&p_slot.client.access_token, p_num) || replace_dead_primary {
                let total = 1 + extra_slots.len();
                let summary_label = format_oauth_summary_label(new_label, total);
                let mut persist_extra = serde_json::Map::new();
                persist_extra.insert("access_token".into(), json!(new_token));
                persist_extra.insert("oauth_account_label".into(), json!(summary_label));
                return OAuthMergePlan {
                    persist_extra,
                    result_access_token: Some(new_token.to_owned()),
                    result_accounts: None,
                    summary_label,
                    total_accounts: total,
                    action_kind: "refresh_primary",
                };
            }

            let mut lines: Vec<String> = Vec::with_capacity(extra_slots.len() + 1);
            let mut replaced_extra = false;
            for (_, slot) in &extra_slots {
                let s_num = *slot.cached_user_number.lock().await;
                if !replaced_extra && matches_slot(&slot.client.access_token, s_num) {
                    lines.push(format_pool_account_line(new_label, new_token));
                    replaced_extra = true;
                } else {
                    let lbl = slot.display_label().await;
                    lines.push(format_pool_account_line(&lbl, &slot.client.access_token));
                }
            }
            if !replaced_extra {
                lines.push(format_pool_account_line(new_label, new_token));
            }

            let accounts_text = lines.join("\n");
            let total = 1 + lines.len();
            let primary_display = p_slot.display_label().await;
            let summary_label = format_oauth_summary_label(&primary_display, total);
            let mut persist_extra = serde_json::Map::new();
            persist_extra.insert("accounts".into(), json!(accounts_text));
            persist_extra.insert("oauth_account_label".into(), json!(summary_label));
            return OAuthMergePlan {
                persist_extra,
                result_access_token: None,
                result_accounts: Some(accounts_text),
                summary_label,
                total_accounts: total,
                action_kind: if replaced_extra {
                    "refresh_extra"
                } else {
                    "append_extra"
                },
            };
        }

        // 无主号但有 accounts 列表时：命中则原地刷新，否则设为新主号
        let mut lines: Vec<String> = Vec::with_capacity(extra_slots.len());
        let mut replaced_extra = false;
        for (_, slot) in &extra_slots {
            let s_num = *slot.cached_user_number.lock().await;
            if !replaced_extra && matches_slot(&slot.client.access_token, s_num) {
                lines.push(format_pool_account_line(new_label, new_token));
                replaced_extra = true;
            } else {
                let lbl = slot.display_label().await;
                lines.push(format_pool_account_line(&lbl, &slot.client.access_token));
            }
        }
        if replaced_extra {
            let accounts_text = lines.join("\n");
            let total = lines.len();
            let summary_label = format_oauth_summary_label(new_label, total);
            let mut persist_extra = serde_json::Map::new();
            persist_extra.insert("accounts".into(), json!(accounts_text));
            persist_extra.insert("oauth_account_label".into(), json!(summary_label));
            return OAuthMergePlan {
                persist_extra,
                result_access_token: None,
                result_accounts: Some(accounts_text),
                summary_label,
                total_accounts: total,
                action_kind: "refresh_extra",
            };
        }

        let total = 1 + extra_slots.len();
        let summary_label = format_oauth_summary_label(new_label, total);
        let mut persist_extra = serde_json::Map::new();
        persist_extra.insert("access_token".into(), json!(new_token));
        persist_extra.insert("oauth_account_label".into(), json!(summary_label));
        OAuthMergePlan {
            persist_extra,
            result_access_token: Some(new_token.to_owned()),
            result_accounts: None,
            summary_label,
            total_accounts: total,
            action_kind: "set_primary",
        }
    }

    /// 从账号池移除指定索引的账号，并返回可直接交给宿主 `save_config` 的完整配置补丁。
    pub async fn plan_remove_account(&self, remove_index: usize) -> Result<RemoveAccountPlan> {
        let Some(target) = self.accounts.get(remove_index) else {
            return Err(HexError::InvalidInput(format!(
                "指定的账号索引 #{remove_index} 超出范围（当前共 {} 个账号）",
                self.accounts.len()
            )));
        };
        let removed_label = target.display_label().await;

        let mut remaining: Vec<(String, String)> =
            Vec::with_capacity(self.accounts.len().saturating_sub(1));
        for (idx, slot) in self.accounts.iter().enumerate() {
            if idx == remove_index {
                continue;
            }
            let lbl = slot.display_label().await;
            remaining.push((lbl, slot.client.access_token.clone()));
        }

        let remaining_count = remaining.len();
        let config_patch = if remaining.is_empty() {
            json!({
                "password": "__CLEAR__",
                "extra": {
                    "access_token": "__CLEAR__",
                    "accounts": "__CLEAR__",
                    "oauth_account_label": "",
                }
            })
        } else {
            let (first_label, first_token) = remaining[0].clone();
            let summary_label = format_oauth_summary_label(&first_label, remaining_count);
            let extra_accounts = if remaining.len() > 1 {
                remaining[1..]
                    .iter()
                    .map(|(lbl, tok)| format_pool_account_line(lbl, tok))
                    .collect::<Vec<_>>()
                    .join("\n")
            } else {
                "__CLEAR__".to_owned()
            };
            json!({
                "password": "__CLEAR__",
                "extra": {
                    "access_token": first_token,
                    "accounts": extra_accounts,
                    "oauth_account_label": summary_label,
                }
            })
        };

        Ok(RemoveAccountPlan {
            removed_index: remove_index,
            removed_label,
            remaining_count,
            config_patch,
        })
    }

    #[cfg(test)]
    fn with_min_gap(mut self, gap: Duration) -> Self {
        self.accounts = self
            .accounts
            .into_iter()
            .map(|slot| {
                let mut inner = Arc::into_inner(slot).expect("unique slot during test setup");
                inner.client = inner.client.with_min_gap(gap);
                Arc::new(inner)
            })
            .collect();
        self
    }

    async fn ordered_read_accounts(&self) -> Vec<Arc<HdhavenAccountSlot>> {
        let n = self.accounts.len();
        if n <= 1 {
            return self.accounts.clone();
        }
        let start = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % n;
        let mut ranked: Vec<(u8, u64, usize, Arc<HdhavenAccountSlot>)> = Vec::with_capacity(n);
        for offset in 0..n {
            let idx = (start + offset) % n;
            let slot = Arc::clone(&self.accounts[idx]);
            let cd = slot.client.cooldown_remaining_secs().await;
            let bucket = if cd == 0 { 0 } else { 1 };
            ranked.push((bucket, cd, offset, slot));
        }
        ranked.sort_by_key(|(bucket, cd, offset, _)| (*bucket, *cd, *offset));
        ranked.into_iter().map(|(_, _, _, s)| s).collect()
    }

    async fn resolve_pinned_account(
        &self,
        account_index: Option<usize>,
        account_label: Option<&str>,
    ) -> Result<Option<Arc<HdhavenAccountSlot>>> {
        if let Some(idx) = account_index {
            let slot = self.accounts.get(idx).ok_or_else(|| {
                HexError::InvalidInput(format!(
                    "指定的账号索引 #{idx} 超出范围（当前共 {} 个账号）",
                    self.accounts.len()
                ))
            })?;
            return Ok(Some(Arc::clone(slot)));
        }
        if let Some(raw_lbl) = account_label {
            let target = raw_lbl.trim();
            if !target.is_empty() {
                for slot in &self.accounts {
                    if slot.label.eq_ignore_ascii_case(target)
                        || slot.display_label().await.eq_ignore_ascii_case(target)
                    {
                        return Ok(Some(Arc::clone(slot)));
                    }
                }
                return Err(HexError::InvalidInput(format!(
                    "未在栖影账号池中找到名为「{target}」的账号"
                )));
            }
        }
        Ok(None)
    }

    async fn ordered_unlock_accounts(
        &self,
        max_points: i32,
        pinned: Option<Arc<HdhavenAccountSlot>>,
    ) -> Vec<Arc<HdhavenAccountSlot>> {
        if let Some(slot) = pinned {
            return vec![slot];
        }
        let n = self.accounts.len();
        if n <= 1 {
            return self.accounts.clone();
        }
        let start = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % n;
        let mut ranked: Vec<(u8, i64, u64, usize, Arc<HdhavenAccountSlot>)> = Vec::with_capacity(n);
        for offset in 0..n {
            let idx = (start + offset) % n;
            let slot = Arc::clone(&self.accounts[idx]);
            let cd = slot.client.cooldown_remaining_secs().await;
            let known_pts = *slot.cached_points.lock().await;
            let (bucket, neg_pts_order) = if cd > 0 {
                (3u8, 0i64)
            } else if max_points > 0 {
                match known_pts {
                    Some(p) if p >= i64::from(max_points) => (0u8, 0i64),
                    None => (1u8, 0i64),
                    Some(p) => (2u8, -p),
                }
            } else {
                (0u8, 0i64)
            };
            ranked.push((bucket, neg_pts_order, cd, offset, slot));
        }
        ranked.sort_by_key(|(b, pts, cd, off, _)| (*b, *pts, *cd, *off));
        ranked.into_iter().map(|(_, _, _, _, s)| s).collect()
    }

    async fn do_read_json_with_meta<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<(T, Option<ApiMeta>)> {
        let candidates = self.ordered_read_accounts().await;
        if candidates.is_empty() {
            return Err(HexError::Auth(
                "尚未登录任何栖影账号，请在「栖影资源与权益」面板点击「添加账号」完成 OAuth 授权"
                    .into(),
            ));
        }
        let mut last_err: Option<HexError> = None;
        let total = candidates.len();

        for (attempt, slot) in candidates.into_iter().enumerate() {
            match slot
                .client
                .do_json_with_meta::<T>(reqwest::Method::GET, path, query, None)
                .await
            {
                Ok(ok) => return Ok(ok),
                Err(err) => {
                    let can_failover = should_failover_read(&err) && attempt + 1 < total;
                    if !can_failover {
                        return Err(err);
                    }
                    last_err = Some(err);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| HexError::Upstream {
            code: 502,
            message: "栖影账号池无可用账号".into(),
        }))
    }

    pub async fn search_with_providers(
        &self,
        query: &SearchQuery,
        providers: &[String],
        limit: Option<usize>,
    ) -> Result<SourceItemsResponse> {
        let limit_val = limit.filter(|&n| n > 0).unwrap_or(50);
        let page_size = limit_val.min(50);

        let mut params: Vec<(&str, String)> = Vec::new();
        let kw = query.keyword.trim();
        if !kw.is_empty() {
            params.push(("q", kw.to_owned()));
        }
        let media_type = normalize_media_type(&query.media_type);
        if matches!(media_type, "movie" | "tv" | "music") {
            params.push(("type", media_type.to_owned()));
        }
        if let Some(tmdb) = query.tmdb_id
            && tmdb > 0
        {
            params.push(("tmdb_id", tmdb.to_string()));
        }
        if let Some(season) = query.season
            && season > 0
        {
            params.push(("season", season.to_string()));
        }
        if let Some(episode) = query.episode
            && episode > 0
        {
            params.push(("episode", episode.to_string()));
        }
        params.push(("sort", "newest".to_owned()));
        params.push(("page", "1".to_owned()));
        params.push(("page_size", page_size.to_string()));

        let (data, _): (Vec<HdhavenResource>, Option<ApiMeta>) =
            self.do_read_json_with_meta("/resources", &params).await?;

        let provider_filter: HashSet<String> = providers
            .iter()
            .map(|p| normalize_pan_provider(p))
            .filter(|p| !p.is_empty())
            .collect();

        let mut items = Vec::with_capacity(data.len().min(limit_val));
        for res in data {
            if res.slug.trim().is_empty() {
                continue;
            }
            let provider = normalize_pan_provider(&res.pan_type);
            if !provider_filter.is_empty() && !provider_filter.contains(&provider) {
                continue;
            }
            items.push(resource_to_source_item(&self.base_url, res, provider));
            if items.len() >= limit_val {
                break;
            }
        }

        Ok(SourceItemsResponse {
            items,
            warnings: Vec::new(),
        })
    }

    pub async fn fetch_detail(&self, external_id: &str, detail_url: &str) -> Result<SourceItem> {
        let slug = resolve_slug(external_id, detail_url)?;
        let path = build_resource_path(&slug, None)?;
        let (res, _): (HdhavenResource, Option<ApiMeta>) =
            self.do_read_json_with_meta(&path, &[]).await?;
        let provider = normalize_pan_provider(&res.pan_type);
        Ok(resource_to_source_item(&self.base_url, res, provider))
    }

    pub async fn fetch_payload(
        &self,
        external_id: &str,
        allow_paid_unlock: bool,
    ) -> Result<SourcePayload> {
        let max_points = if allow_paid_unlock && self.max_unlock_points > 0 {
            self.max_unlock_points
        } else {
            0
        };
        self.unlock_with_max_points(external_id, max_points, None)
            .await
            .map(|out| out.payload)
    }

    async fn unlock_with_max_points(
        &self,
        external_id: &str,
        max_points: i32,
        pinned: Option<Arc<HdhavenAccountSlot>>,
    ) -> Result<HdhavenUnlockOutcome> {
        let slug = resolve_slug(external_id, "")?;
        let path = build_resource_path(&slug, Some("unlock"))?;
        let effective_max = max_points.max(0);
        let body = json!({ "max_points": effective_max });

        let is_pinned = pinned.is_some();
        let candidates = self.ordered_unlock_accounts(effective_max, pinned).await;
        if candidates.is_empty() {
            return Err(HexError::Auth(
                "尚未登录任何栖影账号，请在「栖影资源与权益」面板点击「添加账号」完成 OAuth 授权"
                    .into(),
            ));
        }
        let total = candidates.len();
        let mut last_err: Option<HexError> = None;

        for (attempt, slot) in candidates.into_iter().enumerate() {
            match slot
                .client
                .do_json::<HdhavenUnlockResponse>(reqwest::Method::POST, &path, &[], Some(&body))
                .await
            {
                Ok(unlock) => {
                    let lines = split_non_empty_lines(&unlock.url);
                    let first = lines.first().cloned().unwrap_or_default();
                    if first.is_empty() {
                        return Err(HexError::Upstream {
                            code: 502,
                            message: "栖影解锁成功但未返回分享地址".into(),
                        });
                    }
                    slot.record_points_left(unlock.points_left).await;
                    let kind = payload_kind_for_url(&first).to_owned();
                    let magnet = if kind == "magnet" {
                        first.clone()
                    } else {
                        String::new()
                    };
                    let payload = SourcePayload {
                        kind,
                        magnet,
                        url: first,
                        receive_code: unlock.access_code.trim().to_owned(),
                        already_unlocked: unlock.already_owned,
                        cost_points: unlock.points_spent.unwrap_or(0).max(0),
                        ..Default::default()
                    };
                    let account_label = slot.display_label().await;
                    return Ok(HdhavenUnlockOutcome {
                        payload,
                        points_left: unlock.points_left,
                        urls: lines,
                        account_index: slot.index,
                        account_label,
                    });
                }
                Err(err) => {
                    let can_failover =
                        !is_pinned && should_failover_unlock(&err) && attempt + 1 < total;
                    if !can_failover {
                        return Err(err);
                    }
                    last_err = Some(err);
                }
            }
        }

        Err(last_err.unwrap_or_else(|| HexError::Upstream {
            code: 502,
            message: "栖影账号池无可用账号完成解锁".into(),
        }))
    }

    async fn fetch_all_accounts_status(&self) -> Vec<AccountStatusSnapshot> {
        let mut join_set = JoinSet::new();
        for slot in &self.accounts {
            let slot = Arc::clone(slot);
            join_set.spawn(async move {
                let res = slot
                    .client
                    .do_json::<HdhavenMe>(reqwest::Method::GET, "/me", &[], None)
                    .await;
                let cooldown = slot.client.cooldown_remaining_secs().await;
                match res {
                    Ok(me) => {
                        slot.record_me(&me).await;
                        let display_label = slot.display_label().await;
                        AccountStatusSnapshot {
                            index: slot.index,
                            label: slot.label.clone(),
                            display_label,
                            is_primary: slot.is_primary,
                            token_hint: slot.token_hint.clone(),
                            in_cooldown: cooldown > 0,
                            cooldown_remaining_sec: cooldown,
                            me: Ok(me),
                        }
                    }
                    Err(err) => {
                        let display_label = slot.display_label().await;
                        AccountStatusSnapshot {
                            index: slot.index,
                            label: slot.label.clone(),
                            display_label,
                            is_primary: slot.is_primary,
                            token_hint: slot.token_hint.clone(),
                            in_cooldown: cooldown > 0,
                            cooldown_remaining_sec: cooldown,
                            me: Err(err.to_string()),
                        }
                    }
                }
            });
        }

        let mut snapshots = Vec::with_capacity(self.accounts.len());
        while let Some(joined) = join_set.join_next().await {
            if let Ok(snap) = joined {
                snapshots.push(snap);
            }
        }
        snapshots.sort_by_key(|s| s.index);
        snapshots
    }

    async fn batch_checkin(
        &self,
        pinned: Option<Arc<HdhavenAccountSlot>>,
    ) -> Result<SourceActionResponse> {
        let targets: Vec<Arc<HdhavenAccountSlot>> = match pinned {
            Some(slot) => vec![slot],
            None => self.accounts.clone(),
        };
        if targets.is_empty() {
            return Err(HexError::Auth(
                "尚未登录任何栖影账号，请在「栖影资源与权益」面板点击「添加账号」完成 OAuth 授权"
                    .into(),
            ));
        }
        let is_single_target = targets.len() == 1;

        let mut join_set = JoinSet::new();
        for slot in targets {
            join_set.spawn(async move {
                let res = slot
                    .client
                    .do_json::<Value>(reqwest::Method::POST, "/checkin", &[], Some(&json!({})))
                    .await;
                let label = slot.display_label().await;
                match res {
                    Ok(data) => {
                        *slot.cached_checkin_today.lock().await = Some(true);
                        if let Some(pts_left) = extract_points_left_from_checkin(&data) {
                            *slot.cached_points.lock().await = Some(pts_left);
                        }
                        let gained = extract_points_gained_from_checkin(&data);
                        let already = data
                            .get("already_checked_in")
                            .or_else(|| data.get("already_signed"))
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        CheckinAccountResult {
                            index: slot.index,
                            label,
                            ok: true,
                            already_checked_in: already,
                            points_gained: gained,
                            message: if already {
                                "今日已签到".into()
                            } else if gained > 0 {
                                format!("签到成功，+{gained} 积分")
                            } else {
                                "签到成功".into()
                            },
                            error: String::new(),
                            raw: data,
                        }
                    }
                    Err(err) => {
                        if is_already_checked_in_error(&err) {
                            *slot.cached_checkin_today.lock().await = Some(true);
                            CheckinAccountResult {
                                index: slot.index,
                                label,
                                ok: true,
                                already_checked_in: true,
                                points_gained: 0,
                                message: "今日已签到".into(),
                                error: String::new(),
                                raw: json!({ "already_checked_in": true }),
                            }
                        } else {
                            CheckinAccountResult {
                                index: slot.index,
                                label,
                                ok: false,
                                already_checked_in: false,
                                points_gained: 0,
                                message: String::new(),
                                error: err.to_string(),
                                raw: Value::Null,
                            }
                        }
                    }
                }
            });
        }

        let mut results = Vec::new();
        while let Some(joined) = join_set.join_next().await {
            if let Ok(item) = joined {
                results.push(item);
            }
        }
        results.sort_by_key(|r| r.index);

        let account_count = results.len();
        let newly_checked = results
            .iter()
            .filter(|r| r.ok && !r.already_checked_in)
            .count();
        let already_count = results
            .iter()
            .filter(|r| r.ok && r.already_checked_in)
            .count();
        let failed_count = results.iter().filter(|r| !r.ok).count();
        let total_points_gained: i64 = results.iter().map(|r| r.points_gained).sum();

        if is_single_target && let Some(first) = results.first() {
            if !first.ok {
                return Err(HexError::Upstream {
                    code: 502,
                    message: first.error.clone(),
                });
            }
            let mut data = if first.raw.is_object() {
                first.raw.clone()
            } else {
                json!({ "result": first.raw })
            };
            if let Some(obj) = data.as_object_mut() {
                obj.insert("account_index".into(), json!(first.index));
                obj.insert("account_label".into(), json!(first.label));
                obj.insert("already_checked_in".into(), json!(first.already_checked_in));
                obj.insert("points_gained".into(), json!(first.points_gained));
                obj.insert("results".into(), json!([first.to_json()]));
            }
            let msg = if first.already_checked_in {
                format!("{} 今日已签到", first.label)
            } else if first.points_gained > 0 {
                format!("{} 签到成功（+{} 积分）", first.label, first.points_gained)
            } else {
                format!("{} 每日签到完成", first.label)
            };
            return Ok(SourceActionResponse {
                ok: true,
                message: msg,
                data,
            });
        }

        let any_ok = newly_checked + already_count > 0;
        let mut msg = format!(
            "批量签到完成（共 {account_count} 个账号）：新签 {newly_checked}、已签 {already_count}"
        );
        if failed_count > 0 {
            msg.push_str(&format!("、失败 {failed_count}"));
        }
        if total_points_gained > 0 {
            msg.push_str(&format!("，共 +{total_points_gained} 积分"));
        }

        Ok(SourceActionResponse {
            ok: any_ok,
            message: msg,
            data: json!({
                "account_count": account_count,
                "newly_checked_count": newly_checked,
                "already_checked_in_count": already_count,
                "failed_count": failed_count,
                "total_points_gained": total_points_gained,
                "results": results.iter().map(CheckinAccountResult::to_json).collect::<Vec<_>>(),
            }),
        })
    }

    pub async fn execute_action(
        &self,
        action: &str,
        params: &Value,
    ) -> Result<SourceActionResponse> {
        match action.trim().to_ascii_lowercase().as_str() {
            "account_info" | "account_status" => {
                let snapshots = self.fetch_all_accounts_status().await;
                let using_borrowed_app = self.using_relay;
                let account_count = snapshots.len();
                let available_count = snapshots.iter().filter(|s| s.me.is_ok()).count();

                let healthy_count = snapshots
                    .iter()
                    .filter(|s| s.me.is_ok() && !s.in_cooldown)
                    .count();
                let checked_in_count = snapshots
                    .iter()
                    .filter(|s| s.me.as_ref().is_ok_and(|m| m.checkin_today))
                    .count();
                let total_points: i64 = snapshots
                    .iter()
                    .filter_map(|s| s.me.as_ref().ok().map(|m| m.points))
                    .sum();

                let mut has_unlimited_quota = false;
                let mut sum_daily_limit: i64 = 0;
                let mut saw_daily_limit = false;
                let mut accounts_json = Vec::with_capacity(account_count);

                for snap in &snapshots {
                    match &snap.me {
                        Ok(me) => {
                            let (limit_opt, unlimited) = extract_daily_limit(me);
                            if unlimited {
                                has_unlimited_quota = true;
                            } else if let Some(lim) = limit_opt {
                                sum_daily_limit += lim;
                                saw_daily_limit = true;
                            }
                            accounts_json.push(json!({
                                "index": snap.index,
                                "label": snap.label,
                                "display_label": snap.display_label,
                                "is_primary": snap.is_primary,
                                "token_hint": snap.token_hint,
                                "ok": true,
                                "error": "",
                                "in_cooldown": snap.in_cooldown,
                                "cooldown_remaining_sec": snap.cooldown_remaining_sec,
                                "user_number": me.user_number,
                                "nickname": me.nickname,
                                "points": me.points,
                                "is_member": me.is_member,
                                "checkin_today": me.checkin_today,
                                "daily_quota": me.daily_quota,
                                "daily_limit": limit_opt,
                                "unlimited_quota": unlimited,
                                "level": me.level,
                                "level_name": me.level_name,
                                "member_type": me.member_type,
                                "member_expires_at": me.member_expires_at,
                            }));
                        }
                        Err(err_msg) => {
                            accounts_json.push(json!({
                                "index": snap.index,
                                "label": snap.label,
                                "display_label": snap.display_label,
                                "is_primary": snap.is_primary,
                                "token_hint": snap.token_hint,
                                "ok": false,
                                "error": err_msg,
                                "in_cooldown": snap.in_cooldown,
                                "cooldown_remaining_sec": snap.cooldown_remaining_sec,
                            }));
                        }
                    }
                }

                let primary_me = snapshots.iter().find_map(|s| s.me.as_ref().ok());
                let total_daily_limit_val = if has_unlimited_quota {
                    json!(-1)
                } else if saw_daily_limit {
                    json!(sum_daily_limit)
                } else {
                    Value::Null
                };

                let message = if account_count == 0 {
                    "尚未登录任何栖影账号，点击「添加账号」即可授权接入".to_owned()
                } else if let Some(me) = primary_me {
                    if account_count <= 1 {
                        format!(
                            "用户 #{} {}，积分 {}，今日签到：{}",
                            me.user_number,
                            me.nickname,
                            me.points,
                            if me.checkin_today {
                                "已签到"
                            } else {
                                "未签到"
                            }
                        )
                    } else {
                        format!(
                            "共 {account_count} 个账号（可用 {available_count}/{account_count}），总积分 {total_points}，今日已签 {checked_in_count}/{available_count}"
                        )
                    }
                } else {
                    let first_err = snapshots
                        .first()
                        .and_then(|s| s.me.as_ref().err())
                        .map(String::as_str)
                        .unwrap_or("授权已失效");
                    format!("共 {account_count} 个账号（全部暂不可用：{first_err}）")
                };

                Ok(SourceActionResponse {
                    ok: true,
                    message,
                    data: json!({
                        "user_number": primary_me.map(|m| m.user_number).unwrap_or(0),
                        "nickname": primary_me.map(|m| m.nickname.as_str()).unwrap_or(""),
                        "points": primary_me.map(|m| m.points).unwrap_or(0),
                        "is_member": primary_me.map(|m| m.is_member).unwrap_or(false),
                        "checkin_today": primary_me.map(|m| m.checkin_today).unwrap_or(false),
                        "daily_quota": primary_me.and_then(|m| m.daily_quota.clone()).unwrap_or(Value::Null),
                        "level": primary_me.and_then(|m| m.level.clone()).unwrap_or(Value::Null),
                        "level_name": primary_me.map(|m| m.level_name.as_str()).unwrap_or(""),
                        "member_type": primary_me.map(|m| m.member_type.as_str()).unwrap_or(""),
                        "member_expires_at": primary_me.map(|m| m.member_expires_at.as_str()).unwrap_or(""),
                        "max_unlock_points": self.max_unlock_points,
                        "using_borrowed_app": using_borrowed_app,
                        "using_relay": self.using_relay,
                        "base_url": self.base_url,
                        "api_base_url": self.api_base_url,
                        "account_count": account_count,
                        "available_account_count": available_count,
                        "healthy_account_count": healthy_count,
                        "checked_in_count": checked_in_count,
                        "total_points": total_points,
                        "has_unlimited_quota": has_unlimited_quota,
                        "total_daily_limit": total_daily_limit_val,
                        "extra_accounts_count": self.extra_accounts_count,
                        "accounts": accounts_json,
                    }),
                })
            }
            "checkin" | "daily_signin" => {
                let acc_idx = param_u64(params, &["account_index"]).map(|n| n as usize);
                let acc_lbl = param_str(params, &["account_label"]);
                let pinned = self
                    .resolve_pinned_account(acc_idx, acc_lbl.as_deref())
                    .await?;
                self.batch_checkin(pinned).await
            }
            "search_resources" | "list_resources" => {
                let page = param_u64(params, &["page"]).unwrap_or(1).max(1);
                let page_size = param_u64(params, &["page_size", "size"])
                    .unwrap_or(20)
                    .clamp(1, 50);
                let mut query_params: Vec<(&str, String)> = Vec::new();
                if let Some(q) = param_str(params, &["q", "keyword"]) {
                    query_params.push(("q", q));
                }
                if let Some(raw_type) = param_str(params, &["type", "media_type"]) {
                    let norm = normalize_media_type(&raw_type);
                    if matches!(norm, "movie" | "tv" | "music") {
                        query_params.push(("type", norm.to_owned()));
                    }
                }
                if let Some(tmdb_id) = param_u64(params, &["tmdb_id"])
                    && tmdb_id > 0
                {
                    query_params.push(("tmdb_id", tmdb_id.to_string()));
                }
                if let Some(season) = param_u64(params, &["season"])
                    && season > 0
                {
                    query_params.push(("season", season.to_string()));
                }
                if let Some(episode) = param_u64(params, &["episode"])
                    && episode > 0
                {
                    query_params.push(("episode", episode.to_string()));
                }
                let pan_filter = param_str(params, &["pan", "pan_type", "provider"])
                    .map(|p| normalize_pan_provider(&p))
                    .filter(|p| !p.is_empty());
                if let Some(ref pan) = pan_filter {
                    let api_pan = match pan.as_str() {
                        "guangyapan" => "guangya",
                        other => other,
                    };
                    query_params.push(("pan", api_pan.to_owned()));
                }
                if let Some(res) = param_str(params, &["resolution", "video_resolution"]) {
                    query_params.push(("resolution", res));
                }
                let sort = param_str(params, &["sort"]).unwrap_or_else(|| "newest".to_owned());
                query_params.push(("sort", sort));
                query_params.push(("page", page.to_string()));
                query_params.push(("page_size", page_size.to_string()));

                let (resources, meta): (Vec<HdhavenResource>, Option<ApiMeta>) = self
                    .do_read_json_with_meta("/resources", &query_params)
                    .await?;

                let mut items = Vec::with_capacity(resources.len());
                for res in resources {
                    if res.slug.trim().is_empty() {
                        continue;
                    }
                    let provider = normalize_pan_provider(&res.pan_type);
                    if let Some(ref want) = pan_filter
                        && &provider != want
                    {
                        continue;
                    }
                    items.push(resource_to_ui_json(&self.base_url, &res, &provider));
                }

                let cur_page = meta
                    .as_ref()
                    .map(|m| m.page)
                    .filter(|&p| p > 0)
                    .unwrap_or(page);
                let cur_page_size = meta
                    .as_ref()
                    .map(|m| m.page_size)
                    .filter(|&s| s > 0)
                    .unwrap_or(page_size);
                let total = meta
                    .as_ref()
                    .map(|m| m.total)
                    .filter(|&t| t > 0)
                    .unwrap_or(items.len() as u64);
                let total_pages = meta
                    .as_ref()
                    .map(|m| m.total_pages)
                    .filter(|&tp| tp > 0)
                    .unwrap_or_else(|| {
                        if total == 0 {
                            1
                        } else {
                            total.div_ceil(cur_page_size)
                        }
                    });

                Ok(SourceActionResponse {
                    ok: true,
                    message: format!("共找到 {total} 条栖影资源"),
                    data: json!({
                        "items": items,
                        "total": total,
                        "page": cur_page,
                        "page_size": cur_page_size,
                        "total_pages": total_pages,
                    }),
                })
            }
            "resource_detail" => {
                let slug =
                    param_str(params, &["slug", "external_id", "resource_id"]).unwrap_or_default();
                if slug.is_empty() {
                    return Err(HexError::InvalidInput("请提供资源 slug".into()));
                }
                let path = build_resource_path(&slug, None)?;
                let (res, _): (HdhavenResource, Option<ApiMeta>) =
                    self.do_read_json_with_meta(&path, &[]).await?;
                let provider = normalize_pan_provider(&res.pan_type);
                let ui_res = resource_to_ui_json(&self.base_url, &res, &provider);
                Ok(SourceActionResponse {
                    ok: true,
                    message: "已获取资源详情".into(),
                    data: json!({ "resource": ui_res }),
                })
            }
            "unlock_resource" | "unlock_share" => {
                let slug = params
                    .get("slug")
                    .or_else(|| params.get("external_id"))
                    .or_else(|| params.get("resource_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if slug.is_empty() {
                    return Err(HexError::InvalidInput("请提供要解锁的资源 slug".into()));
                }
                let max_points = params
                    .get("max_points")
                    .and_then(|v| {
                        v.as_i64()
                            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
                    })
                    .map(|n| n.clamp(0, i32::MAX as i64) as i32)
                    .unwrap_or(self.max_unlock_points);
                let acc_idx = param_u64(params, &["account_index"]).map(|n| n as usize);
                let acc_lbl = param_str(params, &["account_label"]);
                let pinned = self
                    .resolve_pinned_account(acc_idx, acc_lbl.as_deref())
                    .await?;
                let outcome = self
                    .unlock_with_max_points(slug, max_points, pinned)
                    .await?;
                let msg = if self.accounts.len() > 1 {
                    if outcome.payload.already_unlocked {
                        format!(
                            "资源已解锁（账号：{}），返回已有分享链接",
                            outcome.account_label
                        )
                    } else {
                        format!("资源解锁成功（账号：{}）", outcome.account_label)
                    }
                } else if outcome.payload.already_unlocked {
                    "资源已解锁，返回已有分享链接".into()
                } else {
                    "资源解锁成功".into()
                };
                Ok(SourceActionResponse {
                    ok: true,
                    message: msg,
                    data: json!({
                        "slug": slug,
                        "url": outcome.payload.url,
                        "urls": outcome.urls,
                        "receive_code": outcome.payload.receive_code,
                        "kind": outcome.payload.kind,
                        "already_unlocked": outcome.payload.already_unlocked,
                        "cost_points": outcome.payload.cost_points,
                        "points_left": outcome.points_left,
                        "account_index": outcome.account_index,
                        "account_label": outcome.account_label,
                    }),
                })
            }
            "add_account" => {
                let custom_label =
                    param_str(params, &["label", "remark", "note"]).unwrap_or_default();
                let direct_token = param_str(params, &["access_token", "token"])
                    .map(|s| strip_bearer_prefix(&s).to_owned())
                    .unwrap_or_default();

                let (access_token, has_unlock_scope, granted_scope) = if !direct_token.is_empty() {
                    (direct_token, true, String::new())
                } else {
                    let callback_input =
                        param_str(params, &["callback_url", "code"]).unwrap_or_default();
                    if callback_input.is_empty() {
                        return Err(HexError::InvalidInput(
                            "请粘贴栖影授权后跳转的回调链接 / 授权码，或直接填写 hdt_ Token".into(),
                        ));
                    }
                    let (code, parsed_redirect) = extract_code_and_redirect(&callback_input)?;
                    let redirect_uri = param_str(params, &["redirect_uri"])
                        .or(parsed_redirect)
                        .unwrap_or_else(|| HDHAVEN_DEFAULT_REDIRECT_URI.to_owned());
                    let code_verifier = param_str(params, &["code_verifier"]);
                    let tok = exchange_oauth_token(
                        &self.api_base_url,
                        self.app_key.as_deref(),
                        &code,
                        &redirect_uri,
                        code_verifier.as_deref(),
                        self.proxy_url.as_deref(),
                        self.insecure_tls,
                        self.timeout_sec,
                    )
                    .await?;
                    let has_unlock = tok
                        .scope
                        .split_whitespace()
                        .any(|s| s == "resources:unlock");
                    (tok.access_token, has_unlock, tok.scope)
                };

                let probe_client = HdhavenClient::new(
                    &self.api_base_url,
                    self.app_key.as_deref(),
                    &access_token,
                    self.proxy_url.as_deref(),
                    self.insecure_tls,
                    self.timeout_sec,
                )?;
                let me: HdhavenMe = probe_client
                    .do_json(reqwest::Method::GET, "/me", &[], None)
                    .await?;

                let default_label = if !me.nickname.trim().is_empty() && me.user_number > 0 {
                    format!("{} (#{})", me.nickname.trim(), me.user_number)
                } else if !me.nickname.trim().is_empty() {
                    me.nickname.trim().to_owned()
                } else if me.user_number > 0 {
                    format!("用户 #{}", me.user_number)
                } else {
                    "栖影账号".to_owned()
                };
                let effective_label = if !custom_label.is_empty() {
                    custom_label
                } else {
                    default_label
                };

                let plan = self
                    .plan_oauth_merge(&access_token, &effective_label, me.user_number)
                    .await;
                let mut patch_extra = plan.persist_extra.clone();
                if !patch_extra.contains_key("access_token")
                    && let Some(primary) = self.accounts.iter().find(|s| s.is_primary)
                {
                    patch_extra.insert(
                        "access_token".into(),
                        json!(primary.client.access_token.clone()),
                    );
                }
                let config_patch = json!({
                    "password": "__CLEAR__",
                    "extra": Value::Object(patch_extra),
                });

                let mut msg = match plan.action_kind {
                    "append_extra" => format!(
                        "已添加栖影账号「{}」（当前共 {} 个账号）",
                        effective_label, plan.total_accounts
                    ),
                    "refresh_primary" | "refresh_extra" => format!(
                        "已刷新栖影账号「{}」的登录授权（当前共 {} 个账号）",
                        effective_label, plan.total_accounts
                    ),
                    _ => format!("已登录栖影账号「{}」", effective_label),
                };
                if !has_unlock_scope {
                    msg.push_str(
                        "；注意：本次授权未包含「解锁资源」权限，如需解锁请重新授权并勾选该项",
                    );
                }

                Ok(SourceActionResponse {
                    ok: true,
                    message: msg,
                    data: json!({
                        "config_patch": config_patch,
                        "action_kind": plan.action_kind,
                        "total_accounts": plan.total_accounts,
                        "summary_label": plan.summary_label,
                        "has_unlock_scope": has_unlock_scope,
                        "scope": granted_scope,
                        "account": {
                            "label": effective_label,
                            "token_hint": mask_token_hint(&access_token),
                            "user_number": me.user_number,
                            "nickname": me.nickname,
                            "points": me.points,
                            "is_member": me.is_member,
                            "checkin_today": me.checkin_today,
                        },
                    }),
                })
            }
            "remove_account" => {
                let idx = param_u64(params, &["account_index", "index"]).ok_or_else(|| {
                    HexError::InvalidInput("请提供要移除的账号序号 account_index".into())
                })? as usize;
                let plan = self.plan_remove_account(idx).await?;
                let msg = if plan.remaining_count == 0 {
                    format!(
                        "已移除栖影账号「{}」，当前账号列表已清空",
                        plan.removed_label
                    )
                } else {
                    format!(
                        "已移除栖影账号「{}」（剩余 {} 个账号）",
                        plan.removed_label, plan.remaining_count
                    )
                };
                Ok(SourceActionResponse {
                    ok: true,
                    message: msg,
                    data: json!({
                        "config_patch": plan.config_patch,
                        "removed_index": plan.removed_index,
                        "removed_label": plan.removed_label,
                        "remaining_count": plan.remaining_count,
                    }),
                })
            }
            "oauth_authorize_url" => {
                let mut merged = params.clone();
                if let Some(obj) = merged.as_object_mut() {
                    obj.entry("base_url".to_owned())
                        .or_insert_with(|| json!(self.base_url));
                    obj.entry("client_id".to_owned())
                        .or_insert_with(|| json!(self.client_id));
                }
                build_oauth_authorize_action(&merged)
            }
            "oauth_exchange_code" => {
                let mut merged = params.clone();
                if let Some(obj) = merged.as_object_mut() {
                    obj.entry("base_url".to_owned())
                        .or_insert_with(|| json!(self.base_url));
                    if !self.relay_url.is_empty() {
                        obj.entry("relay_url".to_owned())
                            .or_insert_with(|| json!(self.relay_url));
                    }
                    if let Some(ref key) = self.app_key {
                        obj.entry("app_key".to_owned())
                            .or_insert_with(|| json!(key));
                    }
                    obj.entry("use_borrowed_app".to_owned())
                        .or_insert_with(|| json!(self.use_borrowed_app));
                    if let Some(ref proxy) = self.proxy_url {
                        obj.entry("proxy_url".to_owned())
                            .or_insert_with(|| json!(proxy));
                    }
                    obj.entry("insecure_tls".to_owned())
                        .or_insert_with(|| json!(self.insecure_tls));
                    obj.entry("timeout_sec".to_owned())
                        .or_insert_with(|| json!(self.timeout_sec));
                }
                exchange_oauth_code_action(&merged).await
            }
            other => Err(HexError::InvalidInput(format!(
                "unsupported instance action {other} for hdhaven"
            ))),
        }
    }
}

pub struct RemoveAccountPlan {
    pub removed_index: usize,
    pub removed_label: String,
    pub remaining_count: usize,
    pub config_patch: Value,
}

struct HdhavenUnlockOutcome {
    payload: SourcePayload,
    points_left: Option<i64>,
    urls: Vec<String>,
    account_index: usize,
    account_label: String,
}

struct AccountStatusSnapshot {
    index: usize,
    label: String,
    display_label: String,
    is_primary: bool,
    token_hint: String,
    in_cooldown: bool,
    cooldown_remaining_sec: u64,
    me: std::result::Result<HdhavenMe, String>,
}

struct CheckinAccountResult {
    index: usize,
    label: String,
    ok: bool,
    already_checked_in: bool,
    points_gained: i64,
    message: String,
    error: String,
    raw: Value,
}

impl CheckinAccountResult {
    fn to_json(&self) -> Value {
        json!({
            "index": self.index,
            "label": self.label,
            "ok": self.ok,
            "already_checked_in": self.already_checked_in,
            "points_gained": self.points_gained,
            "message": self.message,
            "error": self.error,
        })
    }
}

fn should_failover_read(err: &HexError) -> bool {
    matches!(
        err,
        HexError::RateLimited(_)
            | HexError::Auth(_)
            | HexError::RiskBlocked(_)
            | HexError::Network(_)
    )
}

fn should_failover_unlock(err: &HexError) -> bool {
    match err {
        HexError::RateLimited(_)
        | HexError::Auth(_)
        | HexError::RiskBlocked(_)
        | HexError::Network(_) => true,
        HexError::Upstream { message, .. } => {
            let upper = message.to_ascii_uppercase();
            if upper.contains("PRICE_EXCEEDS_LIMIT") {
                return false;
            }
            upper.contains("INSUFFICIENT_POINTS")
                || upper.contains("NOT_ENOUGH_POINTS")
                || upper.contains("POINTS_NOT_ENOUGH")
                || upper.contains("QUOTA_EXCEEDED")
                || upper.contains("DAILY_LIMIT")
                || upper.contains("RATE_LIMIT")
                || message.contains("积分不足")
                || message.contains("额度已用完")
                || message.contains("次数已用完")
        }
        _ => false,
    }
}

fn is_already_checked_in_error(err: &HexError) -> bool {
    let msg = err.to_string();
    let upper = msg.to_ascii_uppercase();
    upper.contains("ALREADY_CHECKED_IN")
        || upper.contains("ALREADY_SIGNED")
        || msg.contains("今日已签到")
        || msg.contains("已经签到")
        || msg.contains("已签到")
        || msg.contains("重复签到")
}

fn extract_daily_limit(me: &HdhavenMe) -> (Option<i64>, bool) {
    let check_val = |v: &Value| -> (Option<i64>, bool) {
        if let Some(n) = v.as_i64() {
            return if n < 0 {
                (None, true)
            } else {
                (Some(n), false)
            };
        }
        if let Some(obj) = v.as_object() {
            if obj
                .get("unlimited")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                return (None, true);
            }
            for k in ["limit", "daily_limit", "api_daily_limit", "total"] {
                if let Some(n) = obj.get(k).and_then(Value::as_i64) {
                    return if n < 0 {
                        (None, true)
                    } else {
                        (Some(n), false)
                    };
                }
            }
        }
        (None, false)
    };

    if let Some(ref q) = me.daily_quota {
        let res = check_val(q);
        if res.0.is_some() || res.1 {
            return res;
        }
    }
    if let Some(ref lv) = me.level {
        let res = check_val(lv);
        if res.0.is_some() || res.1 {
            return res;
        }
    }
    (None, false)
}

fn extract_points_gained_from_checkin(v: &Value) -> i64 {
    for k in ["points_gained", "reward_points", "earned", "points"] {
        if let Some(n) = v.get(k).and_then(Value::as_i64)
            && n > 0
        {
            return n;
        }
    }
    0
}

fn extract_points_left_from_checkin(v: &Value) -> Option<i64> {
    for k in ["points_left", "total_points", "balance"] {
        if let Some(n) = v.get(k).and_then(Value::as_i64) {
            return Some(n);
        }
    }
    None
}

#[async_trait]
impl ResourceSource for HdhavenSource {
    fn id(&self) -> &str {
        &self.id
    }

    fn kind(&self) -> &str {
        HDHAVEN_PLUGIN_ID
    }

    async fn search(&self, query: &SearchQuery) -> Result<Vec<CandidateInput>> {
        let resp = self.search_rich(query).await?;
        Ok(resp
            .items
            .into_iter()
            .map(|item| item.into_candidate_input_for(&self.id, HDHAVEN_PLUGIN_ID))
            .collect())
    }

    async fn search_rich(&self, query: &SearchQuery) -> Result<SourceItemsResponse> {
        self.search_with_providers(query, &[], None).await
    }

    async fn diagnose(&self) -> Result<SourceDiagnoseResult> {
        let start = Instant::now();
        let snapshots = self.fetch_all_accounts_status().await;
        let total = snapshots.len();
        let mut checks = Vec::new();
        let mut ok_count = 0usize;
        let mut total_points = 0i64;

        if total == 0 {
            checks.push(DiagnoseCheck {
                name: "账号登录状态".into(),
                ok: false,
                message: "尚未登录任何栖影账号，请打开「栖影资源与权益」面板点击「添加账号」完成 OAuth 授权".into(),
            });
            return Ok(SourceDiagnoseResult {
                ok: false,
                latency_ms: start.elapsed().as_millis() as i64,
                message: "尚未登录任何栖影账号".into(),
                sample_count: 0,
                checks,
            });
        }

        if total == 1
            && let Some(snap) = snapshots.first()
        {
            match &snap.me {
                Ok(me) => {
                    checks.push(DiagnoseCheck {
                        name: "授权校验 GET /me".into(),
                        ok: true,
                        message: "Token 有效".into(),
                    });
                    checks.push(DiagnoseCheck {
                        name: "账号信息".into(),
                        ok: true,
                        message: format!(
                            "用户 #{} {}，积分 {}",
                            me.user_number, me.nickname, me.points
                        ),
                    });
                    checks.push(DiagnoseCheck {
                        name: "会员与签到".into(),
                        ok: true,
                        message: format!(
                            "is_member={}，今日签到={}",
                            me.is_member, me.checkin_today
                        ),
                    });
                    return Ok(SourceDiagnoseResult {
                        ok: true,
                        latency_ms: start.elapsed().as_millis() as i64,
                        message: "栖影连接正常".into(),
                        sample_count: 1,
                        checks,
                    });
                }
                Err(err) => {
                    checks.push(DiagnoseCheck {
                        name: "授权校验 GET /me".into(),
                        ok: false,
                        message: err.clone(),
                    });
                    return Ok(SourceDiagnoseResult {
                        ok: false,
                        latency_ms: start.elapsed().as_millis() as i64,
                        message: format!("栖影授权校验失败: {err}"),
                        sample_count: 0,
                        checks,
                    });
                }
            }
        }

        for snap in &snapshots {
            match &snap.me {
                Ok(me) => {
                    ok_count += 1;
                    total_points += me.points;
                    checks.push(DiagnoseCheck {
                        name: format!("账号 #{} ({})", snap.index + 1, snap.display_label),
                        ok: true,
                        message: format!(
                            "用户 #{} {}，积分 {}，会员={}，今日签到={}{}",
                            me.user_number,
                            me.nickname,
                            me.points,
                            me.is_member,
                            me.checkin_today,
                            if snap.in_cooldown {
                                format!("（冷却中 {}s）", snap.cooldown_remaining_sec)
                            } else {
                                String::new()
                            }
                        ),
                    });
                }
                Err(err) => {
                    checks.push(DiagnoseCheck {
                        name: format!("账号 #{} ({})", snap.index + 1, snap.label),
                        ok: false,
                        message: err.clone(),
                    });
                }
            }
        }

        checks.push(DiagnoseCheck {
            name: "多账号池汇总".into(),
            ok: ok_count > 0,
            message: format!("可用账号 {ok_count}/{total}，总积分 {total_points}"),
        });

        let message = if ok_count == total {
            format!("栖影多账号池全部正常（{ok_count}/{total} 可用，总积分 {total_points}）")
        } else if ok_count > 0 {
            format!("栖影多账号池部分可用（{ok_count}/{total} 可用，总积分 {total_points}）")
        } else {
            format!("栖影多账号池全部不可用（0/{total}）")
        };

        Ok(SourceDiagnoseResult {
            ok: ok_count > 0,
            latency_ms: start.elapsed().as_millis() as i64,
            message,
            sample_count: ok_count,
            checks,
        })
    }
}

/// 生成栖影 OAuth 授权链接（插件级与实例级共用）。
pub fn build_oauth_authorize_action(params: &Value) -> Result<SourceActionResponse> {
    let base_url = normalize_base_url(
        params
            .get("base_url")
            .and_then(Value::as_str)
            .unwrap_or(HDHAVEN_DEFAULT_BASE_URL),
    )?;
    let use_borrowed = params
        .get("use_borrowed_app")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let client_id = resolve_effective_client_id(
        params
            .get("client_id")
            .and_then(Value::as_str)
            .unwrap_or(""),
        use_borrowed,
    );
    if client_id.is_empty() {
        return Err(HexError::InvalidInput(
            "缺少 client_id（若已关闭内置借用应用，请填写自有栖影应用的 client_id）".into(),
        ));
    }

    let redirect_uri = params
        .get("redirect_uri")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(HDHAVEN_DEFAULT_REDIRECT_URI);
    let scope = params
        .get("scope")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(HDHAVEN_DEFAULT_SCOPE);
    let state = params
        .get("state")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().simple().to_string());

    let mut url = Url::parse(&format!("{base_url}{OAUTH_AUTHORIZE_PATH}"))
        .map_err(|e| HexError::InvalidInput(format!("构造栖影授权链接失败: {e}")))?;
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &client_id)
        .append_pair("redirect_uri", redirect_uri)
        .append_pair("scope", scope)
        .append_pair("state", &state);

    Ok(SourceActionResponse {
        ok: true,
        message: "请在浏览器打开授权链接并登录栖影；授权页务必手动勾选「解锁资源」权限，同意后把跳转地址栏中的完整回调 URL（或 code）传给 oauth_exchange_code 换取 hdt_ Token。".into(),
        data: json!({
            "authorize_url": url.as_str(),
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "scope": scope,
            "state": state,
        }),
    })
}

/// 用授权码（或完整回调 URL）向栖影换取长期 `hdt_` Token（插件级与实例级共用）。
pub async fn exchange_oauth_code_action(params: &Value) -> Result<SourceActionResponse> {
    let base_url = params
        .get("base_url")
        .and_then(Value::as_str)
        .unwrap_or(HDHAVEN_DEFAULT_BASE_URL);
    let relay_url = params
        .get("relay_url")
        .and_then(Value::as_str)
        .unwrap_or("");
    let use_borrowed = params
        .get("use_borrowed_app")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let (api_base_url, app_key, _using_relay) = resolve_api_endpoint(
        base_url,
        params.get("app_key").and_then(Value::as_str).unwrap_or(""),
        relay_url,
        use_borrowed,
    )?;

    let raw_input = params
        .get("callback_url")
        .or_else(|| params.get("code"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let (code, inferred_redirect) = extract_code_and_redirect(raw_input)?;
    let redirect_uri = params
        .get("redirect_uri")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or(inferred_redirect)
        .unwrap_or_else(|| HDHAVEN_DEFAULT_REDIRECT_URI.to_owned());
    let code_verifier = params
        .get("code_verifier")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let proxy_url = params
        .get("proxy_url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let insecure_tls = params
        .get("insecure_tls")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let timeout_sec = params
        .get("timeout_sec")
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_TIMEOUT_SEC)
        .max(5);

    let tok = exchange_oauth_token(
        &api_base_url,
        app_key.as_deref(),
        &code,
        &redirect_uri,
        code_verifier,
        proxy_url,
        insecure_tls,
        timeout_sec,
    )
    .await?;

    let mut nickname = String::new();
    let mut user_number = tok.user_number;
    if let Ok(mut client) = HdhavenClient::new(
        &api_base_url,
        app_key.as_deref(),
        &tok.access_token,
        proxy_url,
        insecure_tls,
        timeout_sec.min(15),
    ) {
        client.min_gap = Duration::ZERO;
        if let Ok(me) = client
            .do_json::<HdhavenMe>(reqwest::Method::GET, "/me", &[], None)
            .await
        {
            let trimmed = me.nickname.trim();
            if !trimmed.is_empty() {
                nickname = trimmed.to_owned();
            }
            if me.user_number > 0 {
                user_number = me.user_number;
            }
        }
    }

    let account_label = if !nickname.is_empty() && user_number > 0 {
        format!("{nickname}(#{user_number})")
    } else if !nickname.is_empty() {
        nickname.clone()
    } else if user_number > 0 {
        format!("用户#{user_number}")
    } else {
        "栖影账号".to_owned()
    };
    let pool_entry_line = format!("{account_label}:{}", tok.access_token);

    let has_unlock = tok
        .scope
        .split_whitespace()
        .any(|s| s == "resources:unlock");
    let message = if has_unlock {
        format!("栖影授权成功（{account_label}），可作为主 Token 使用或追加到多账号池。")
    } else {
        format!(
            "栖影授权成功（{account_label}），但当前权限不含 resources:unlock（无法解锁分享链接），建议重新授权并在授权页手动勾选「解锁资源」。"
        )
    };

    Ok(SourceActionResponse {
        ok: true,
        message,
        data: json!({
            "access_token": tok.access_token,
            "token_type": tok.token_type,
            "scope": tok.scope,
            "user_number": user_number,
            "nickname": nickname,
            "account_label": account_label,
            "pool_entry_line": pool_entry_line,
            "has_unlock_scope": has_unlock,
        }),
    })
}

/// OAuth 回调合并进实例多账号池后的写入计划。
#[derive(Debug, Clone)]
pub struct OAuthMergePlan {
    pub persist_extra: serde_json::Map<String, Value>,
    pub result_access_token: Option<String>,
    pub result_accounts: Option<String>,
    pub summary_label: String,
    pub total_accounts: usize,
    pub action_kind: &'static str,
}

#[derive(Debug, Clone)]
enum HdhavenOAuthStatus {
    Pending,
    Completed { message: String, data: Value },
    Failed(String),
}

#[derive(Debug, Clone)]
struct HdhavenOAuthSession {
    state: String,
    instance_id: String,
    api_base_url: String,
    app_key: Option<String>,
    redirect_uri: String,
    proxy_url: Option<String>,
    insecure_tls: bool,
    timeout_sec: u64,
    created_at: Instant,
    status: HdhavenOAuthStatus,
}

/// 栖影原生 OAuth 会话管理器（支撑 Lux `auth_flows` 一键授权、自动回调与手动粘贴回调）。
#[derive(Default)]
pub struct HdhavenOAuthStore {
    sessions: DashMap<String, HdhavenOAuthSession>,
}

impl HdhavenOAuthStore {
    pub fn new() -> Self {
        Self {
            sessions: DashMap::new(),
        }
    }

    fn prune(&self) {
        let now = Instant::now();
        self.sessions
            .retain(|_, s| now.saturating_duration_since(s.created_at) < OAUTH_SESSION_TTL);

        if self.sessions.len() >= MAX_OAUTH_SESSIONS {
            let mut entries: Vec<(String, Instant)> = self
                .sessions
                .iter()
                .map(|e| (e.key().clone(), e.value().created_at))
                .collect();
            entries.sort_by_key(|(_, created)| *created);
            let remove_count = entries.len().saturating_sub(MAX_OAUTH_SESSIONS - 1);
            for (k, _) in entries.into_iter().take(remove_count) {
                self.sessions.remove(&k);
            }
        }
    }

    pub fn start_flow(&self, params: &Value, fallback: Option<&HdhavenSource>) -> Result<Value> {
        self.prune();

        let raw_base = params
            .get("base_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| fallback.map(|s| s.base_url.as_str()))
            .unwrap_or(HDHAVEN_DEFAULT_BASE_URL);
        let base_url = normalize_base_url(raw_base)?;

        let use_borrowed = params
            .get("use_borrowed_app")
            .and_then(Value::as_bool)
            .unwrap_or_else(|| fallback.map(|s| s.use_borrowed_app).unwrap_or(true));

        let own_client_id = params
            .get("client_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                fallback
                    .map(|s| s.client_id.as_str())
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or("");
        let client_id = resolve_effective_client_id(own_client_id, use_borrowed);
        if client_id.is_empty() {
            return Err(HexError::InvalidInput(
                "缺少 client_id（若已关闭内置借用应用，请填写自有栖影应用的 client_id）".into(),
            ));
        }

        let own_app_key = params
            .get("app_key")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| fallback.and_then(|s| s.app_key.as_deref()))
            .unwrap_or("");
        let relay_url = params
            .get("relay_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                fallback
                    .map(|s| s.relay_url.as_str())
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or("");
        let (api_base_url, app_key, _using_relay) =
            resolve_api_endpoint(&base_url, own_app_key, relay_url, use_borrowed)?;

        let session_id = format!("hdh_{}", Uuid::new_v4().simple());
        let state = session_id.clone();

        let explicit_redirect = params
            .get("redirect_uri")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| s.starts_with("http://") || s.starts_with("https://"));
        let callback_origin = params
            .get("callback_origin")
            .and_then(Value::as_str)
            .map(str::trim)
            .map(|s| s.trim_end_matches('/'))
            .filter(|s| s.starts_with("http://") || s.starts_with("https://"));

        let redirect_uri = if let Some(redir) = explicit_redirect {
            redir.to_owned()
        } else if let Some(origin) = callback_origin {
            format!("{origin}/api/plugins/{HDHAVEN_PLUGIN_ID}/oauth/callback/{session_id}")
        } else {
            HDHAVEN_DEFAULT_REDIRECT_URI.to_owned()
        };

        let scope = params
            .get("scope")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(HDHAVEN_DEFAULT_SCOPE)
            .to_owned();

        let mut url = Url::parse(&format!("{base_url}{OAUTH_AUTHORIZE_PATH}"))
            .map_err(|e| HexError::InvalidInput(format!("构造栖影授权链接失败: {e}")))?;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &client_id)
            .append_pair("redirect_uri", &redirect_uri)
            .append_pair("scope", &scope)
            .append_pair("state", &state);
        let authorize_url = url.to_string();

        let instance_id = params
            .get("instance_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_owned();
        let proxy_url = params
            .get("proxy_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| fallback.and_then(|s| s.proxy_url.clone()));
        let insecure_tls = params
            .get("insecure_tls")
            .and_then(Value::as_bool)
            .unwrap_or_else(|| fallback.map(|s| s.insecure_tls).unwrap_or(false));
        let timeout_sec = params
            .get("timeout_sec")
            .and_then(Value::as_u64)
            .unwrap_or_else(|| {
                fallback
                    .map(|s| s.timeout_sec)
                    .unwrap_or(DEFAULT_TIMEOUT_SEC)
            })
            .max(5);

        self.sessions.insert(
            session_id.clone(),
            HdhavenOAuthSession {
                state: state.clone(),
                instance_id,
                api_base_url,
                app_key,
                redirect_uri: redirect_uri.clone(),
                proxy_url,
                insecure_tls,
                timeout_sec,
                created_at: Instant::now(),
                status: HdhavenOAuthStatus::Pending,
            },
        );

        Ok(json!({
            "session_id": session_id,
            "status": "pending",
            "auth_url": authorize_url,
            "authorize_url": authorize_url,
            "redirect_uri": redirect_uri,
            "client_id": client_id,
            "scope": scope,
            "state": state,
            "message": "请点击「前往网页授权」登录栖影；授权页务必手动勾选「解锁资源」权限后再点「同意授权」"
        }))
    }

    pub fn poll_flow(&self, session_id: &str) -> Value {
        self.prune();
        let sid = session_id.trim();
        if sid.is_empty() {
            return json!({
                "session_id": "",
                "status": "expired",
                "message": "缺少授权会话标识 session_id"
            });
        }

        let Some(entry) = self.sessions.get(sid) else {
            return json!({
                "session_id": sid,
                "status": "expired",
                "message": "授权会话不存在或已过期，请关闭后重新发起授权"
            });
        };

        match &entry.status {
            HdhavenOAuthStatus::Pending => json!({
                "session_id": sid,
                "status": "pending",
                "message": "等待在栖影网页完成授权（请务必手动勾选「解锁资源」后再点同意）"
            }),
            HdhavenOAuthStatus::Completed { message, data } => json!({
                "session_id": sid,
                "status": "completed",
                "message": message,
                "result": data
            }),
            HdhavenOAuthStatus::Failed(err) => json!({
                "session_id": sid,
                "status": "failed",
                "message": err
            }),
        }
    }

    /// 从回调参数或会话存储中解析目标 `instance_id`（用于定位已有实例实现多账号智能追加）。
    pub fn resolve_instance_id(&self, params: &Value) -> String {
        if let Some(iid) = params
            .get("instance_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return iid.to_owned();
        }
        let callback_raw = params
            .get("callback_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let parsed_cb = parse_oauth_callback_input(callback_raw);
        let sid_hint = params
            .get("session_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or(parsed_cb.session_id);
        if let Some(sid) = sid_hint
            && let Some(sess) = self.sessions.get(&sid)
            && !sess.instance_id.is_empty()
        {
            return sess.instance_id.clone();
        }
        let state_hint = params
            .get("state")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or(parsed_cb.state);
        if let Some(st) = state_hint
            && let Some(sess) = self.sessions.get(&st)
            && !sess.instance_id.is_empty()
        {
            return sess.instance_id.clone();
        }
        String::new()
    }

    pub async fn complete_callback(
        &self,
        params: &Value,
        existing_source: Option<&HdhavenSource>,
    ) -> Result<SourceActionResponse> {
        self.prune();

        let callback_raw = params
            .get("callback_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let parsed_cb = parse_oauth_callback_input(callback_raw);

        let sid_hint = params
            .get("session_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| parsed_cb.session_id.clone())
            .unwrap_or_default();

        let state_param = params
            .get("state")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| parsed_cb.state.clone())
            .unwrap_or_default();

        let session_key = if !sid_hint.is_empty() && self.sessions.contains_key(&sid_hint) {
            Some(sid_hint.clone())
        } else if !state_param.is_empty() && self.sessions.contains_key(&state_param) {
            Some(state_param.clone())
        } else {
            None
        };

        let existing_session = session_key
            .as_deref()
            .and_then(|k| self.sessions.get(k).map(|e| e.value().clone()));

        if let Some(ref sess) = existing_session
            && let HdhavenOAuthStatus::Completed {
                ref message,
                ref data,
            } = sess.status
        {
            return Ok(SourceActionResponse {
                ok: true,
                message: message.clone(),
                data: data.clone(),
            });
        }

        let err_code = params
            .get("error")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| parsed_cb.error.clone());
        let err_desc = params
            .get("error_description")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| parsed_cb.error_description.clone());
        if let Some(code_str) = err_code {
            let msg = match err_desc {
                Some(desc) => format!("栖影拒绝或取消了授权（{code_str}）: {desc}"),
                None => format!("栖影拒绝或取消了授权（{code_str}）"),
            };
            if let Some(ref key) = session_key
                && let Some(mut entry) = self.sessions.get_mut(key)
            {
                entry.status = HdhavenOAuthStatus::Failed(msg.clone());
            }
            return Err(HexError::InvalidInput(msg));
        }

        if let Some(ref sess) = existing_session
            && !state_param.is_empty()
            && !sess.state.is_empty()
            && state_param != sess.state
        {
            let msg = "OAuth state 校验不匹配，请关闭后重新发起授权".to_owned();
            if let Some(ref key) = session_key
                && let Some(mut entry) = self.sessions.get_mut(key)
            {
                entry.status = HdhavenOAuthStatus::Failed(msg.clone());
            }
            return Err(HexError::InvalidInput(msg));
        }

        let explicit_code = params
            .get("code")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let code = explicit_code.or(parsed_cb.code).ok_or_else(|| {
            HexError::InvalidInput("回调链接中缺少授权码 code，请确认粘贴了完整的跳转地址".into())
        })?;

        let (api_base_url, app_key) = if let Some(ref sess) = existing_session {
            (sess.api_base_url.clone(), sess.app_key.clone())
        } else {
            let raw_base = params
                .get("base_url")
                .and_then(Value::as_str)
                .unwrap_or(HDHAVEN_DEFAULT_BASE_URL);
            let relay_url = params
                .get("relay_url")
                .and_then(Value::as_str)
                .unwrap_or("");
            let use_borrowed = params
                .get("use_borrowed_app")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let (ep, key, _) = resolve_api_endpoint(
                raw_base,
                params.get("app_key").and_then(Value::as_str).unwrap_or(""),
                relay_url,
                use_borrowed,
            )?;
            (ep, key)
        };

        let redirect_uri = if let Some(ref sess) = existing_session {
            sess.redirect_uri.clone()
        } else {
            params
                .get("redirect_uri")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or(parsed_cb.redirect_uri)
                .unwrap_or_else(|| HDHAVEN_DEFAULT_REDIRECT_URI.to_owned())
        };

        let proxy_url = existing_session
            .as_ref()
            .and_then(|s| s.proxy_url.clone())
            .or_else(|| {
                params
                    .get("proxy_url")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            });
        let insecure_tls = existing_session
            .as_ref()
            .map(|s| s.insecure_tls)
            .unwrap_or_else(|| {
                params
                    .get("insecure_tls")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
            });
        let timeout_sec = existing_session
            .as_ref()
            .map(|s| s.timeout_sec)
            .unwrap_or_else(|| {
                params
                    .get("timeout_sec")
                    .and_then(Value::as_u64)
                    .unwrap_or(DEFAULT_TIMEOUT_SEC)
                    .max(5)
            });
        let instance_id = existing_session
            .as_ref()
            .map(|s| s.instance_id.clone())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                params
                    .get("instance_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            })
            .unwrap_or_default();

        let code_verifier = params
            .get("code_verifier")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let tok = match exchange_oauth_token(
            &api_base_url,
            app_key.as_deref(),
            &code,
            &redirect_uri,
            code_verifier,
            proxy_url.as_deref(),
            insecure_tls,
            timeout_sec,
        )
        .await
        {
            Ok(t) => t,
            Err(err) => {
                if let Some(ref key) = session_key
                    && let Some(mut entry) = self.sessions.get_mut(key)
                {
                    entry.status = HdhavenOAuthStatus::Failed(err.to_string());
                }
                return Err(err);
            }
        };

        // Best-effort /me lookup so Lux UI shows nickname + user number.
        let mut nickname = String::new();
        let mut user_number = tok.user_number;
        if let Ok(mut client) = HdhavenClient::new(
            &api_base_url,
            app_key.as_deref(),
            &tok.access_token,
            proxy_url.as_deref(),
            insecure_tls,
            timeout_sec.min(15),
        ) {
            client.min_gap = Duration::ZERO;
            if let Ok(me) = client
                .do_json::<HdhavenMe>(reqwest::Method::GET, "/me", &[], None)
                .await
            {
                let trimmed = me.nickname.trim();
                if !trimmed.is_empty() {
                    nickname = trimmed.to_owned();
                }
                if me.user_number > 0 {
                    user_number = me.user_number;
                }
            }
        }

        let account_label = if !nickname.is_empty() && user_number > 0 {
            format!("{nickname} (#{user_number})")
        } else if !nickname.is_empty() {
            nickname.clone()
        } else if user_number > 0 {
            format!("用户 #{user_number}")
        } else {
            "栖影账号".to_owned()
        };

        let has_unlock = tok
            .scope
            .split_whitespace()
            .any(|s| s == "resources:unlock");

        let merge_plan = if let Some(src) = existing_source {
            Some(
                src.plan_oauth_merge(&tok.access_token, &account_label, user_number)
                    .await,
            )
        } else {
            None
        };

        let (
            oauth_account_label,
            display_account,
            total_accounts,
            merge_action,
            result_access_token,
            result_accounts,
            persist_extra,
        ) = if let Some(plan) = merge_plan {
            let display_acc = match plan.action_kind {
                "append_extra" => {
                    format!(
                        "{account_label}（已追加到多账号池，共 {} 个账号）",
                        plan.total_accounts
                    )
                }
                "refresh_extra" => {
                    format!(
                        "{account_label}（已刷新多账号池中该号 Token，共 {} 个账号）",
                        plan.total_accounts
                    )
                }
                _ => plan.summary_label.clone(),
            };
            (
                plan.summary_label,
                display_acc,
                plan.total_accounts,
                plan.action_kind,
                plan.result_access_token,
                plan.result_accounts,
                Value::Object(plan.persist_extra),
            )
        } else {
            (
                account_label.clone(),
                account_label.clone(),
                1usize,
                "set_primary",
                Some(tok.access_token.clone()),
                None,
                json!({
                    "access_token": tok.access_token,
                    "oauth_account_label": account_label,
                }),
            )
        };

        let action_desc = match merge_action {
            "append_extra" => {
                format!("已保留原主账号并自动追加到多账号池（当前共 {total_accounts} 个账号）")
            }
            "refresh_extra" => {
                format!("已原地刷新多账号池中该账号 Token（当前共 {total_accounts} 个账号）")
            }
            "refresh_primary" if total_accounts > 1 => {
                format!("已原地刷新主账号 Token（多账号池共 {total_accounts} 个账号保持不变）")
            }
            _ => "凭据已自动填入".to_owned(),
        };
        let message = if has_unlock {
            format!("栖影授权成功（{account_label}），{action_desc}。")
        } else {
            format!(
                "栖影授权成功（{account_label}），{action_desc}，但未包含「解锁资源」权限（resources:unlock），无法解锁分享链接；建议重新授权并在栖影网页手动勾选「解锁资源」。"
            )
        };

        let mut data_map = serde_json::Map::new();
        if let Some(tok_str) = result_access_token {
            data_map.insert("access_token".into(), json!(tok_str));
        }
        if let Some(acc_text) = result_accounts {
            data_map.insert("accounts".into(), json!(acc_text));
        }
        data_map.insert("oauth_account_label".into(), json!(oauth_account_label));
        data_map.insert("account".into(), json!(display_account));
        data_map.insert("authorized_account".into(), json!(account_label));
        data_map.insert("nickname".into(), json!(nickname));
        data_map.insert("user_number".into(), json!(user_number));
        data_map.insert("token_type".into(), json!(tok.token_type));
        data_map.insert("scope".into(), json!(tok.scope));
        data_map.insert("has_unlock_scope".into(), json!(has_unlock));
        data_map.insert("instance_id".into(), json!(instance_id));
        data_map.insert("merge_action".into(), json!(merge_action));
        data_map.insert("account_count".into(), json!(total_accounts));
        data_map.insert("persist_extra".into(), persist_extra);
        let data = Value::Object(data_map);

        if let Some(ref key) = session_key
            && let Some(mut entry) = self.sessions.get_mut(key)
        {
            entry.status = HdhavenOAuthStatus::Completed {
                message: message.clone(),
                data: data.clone(),
            };
        }

        Ok(SourceActionResponse {
            ok: true,
            message,
            data,
        })
    }
}

#[derive(Debug, Default)]
struct ParsedCallbackInput {
    code: Option<String>,
    state: Option<String>,
    session_id: Option<String>,
    redirect_uri: Option<String>,
    error: Option<String>,
    error_description: Option<String>,
}

fn parse_oauth_callback_input(raw: &str) -> ParsedCallbackInput {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return ParsedCallbackInput::default();
    }

    let (parsed_url, is_absolute) =
        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            (Url::parse(trimmed).ok(), true)
        } else if trimmed.starts_with('/') {
            (
                Url::parse(&format!("https://placeholder.invalid{trimmed}")).ok(),
                false,
            )
        } else if trimmed.starts_with('?') {
            (
                Url::parse(&format!("https://placeholder.invalid/{trimmed}")).ok(),
                false,
            )
        } else if trimmed.contains("code=") || trimmed.contains("error=") {
            (
                Url::parse(&format!("https://placeholder.invalid/?{trimmed}")).ok(),
                false,
            )
        } else {
            return ParsedCallbackInput {
                code: Some(trimmed.to_owned()),
                ..Default::default()
            };
        };

    let Some(url) = parsed_url else {
        return ParsedCallbackInput {
            code: Some(trimmed.to_owned()),
            ..Default::default()
        };
    };

    let mut out = ParsedCallbackInput::default();
    for (k, v) in url.query_pairs() {
        let val = v.trim();
        if val.is_empty() {
            continue;
        }
        match k.as_ref() {
            "code" => out.code = Some(val.to_owned()),
            "state" => out.state = Some(val.to_owned()),
            "session_id" => out.session_id = Some(val.to_owned()),
            "error" => out.error = Some(val.to_owned()),
            "error_description" => out.error_description = Some(val.to_owned()),
            _ => {}
        }
    }

    if out.session_id.is_none()
        && let Some(segs) = url.path_segments()
    {
        let parts: Vec<&str> = segs.filter(|s| !s.is_empty()).collect();
        if let Some(pos) = parts.iter().position(|s| *s == "callback")
            && let Some(sid) = parts.get(pos + 1)
            && !sid.trim().is_empty()
        {
            out.session_id = Some((*sid).to_owned());
        }
    }

    if is_absolute {
        let mut base = url.clone();
        base.set_query(None);
        base.set_fragment(None);
        out.redirect_uri = Some(base.to_string());
    }

    out
}

#[allow(clippy::too_many_arguments)]
async fn exchange_oauth_token(
    api_base_url: &str,
    app_key: Option<&str>,
    code: &str,
    redirect_uri: &str,
    code_verifier: Option<&str>,
    proxy_url: Option<&str>,
    insecure_tls: bool,
    timeout_sec: u64,
) -> Result<HdhavenTokenResponse> {
    let http = build_http_client(timeout_sec, proxy_url, insecure_tls)?;
    let mut payload = json!({
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": redirect_uri,
    });
    if let Some(verifier) = code_verifier
        && let Some(obj) = payload.as_object_mut()
    {
        obj.insert("code_verifier".to_owned(), json!(verifier));
    }

    let url = format!("{api_base_url}{OAUTH_TOKEN_EXCHANGE_PATH}");
    let mut req = http
        .post(&url)
        .header("Accept", "application/json")
        .json(&payload);
    if let Some(key) = app_key.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.header("X-HDHaven-App-Key", key);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| HexError::Network(format!("换取栖影 Token 失败: {e}")))?;

    let status = resp.status();
    let raw = read_limited_body(resp, 1024 * 1024).await?;
    if !status.is_success() {
        let api_err = serde_json::from_slice::<HdhavenApiError>(&raw).unwrap_or_default();
        let msg = if !api_err.code.is_empty() {
            format!(
                "栖影换取 Token 失败（{} {}）: {}",
                status.as_u16(),
                api_err.code,
                api_err.message
            )
        } else {
            format!(
                "栖影换取 Token 失败（HTTP {}）: {}",
                status.as_u16(),
                String::from_utf8_lossy(&raw).trim()
            )
        };
        return Err(HexError::Upstream {
            code: i64::from(status.as_u16()),
            message: msg,
        });
    }

    let tok: HdhavenTokenResponse =
        serde_json::from_slice(&raw).map_err(|e| HexError::Upstream {
            code: 502,
            message: format!("解析栖影 Token 响应失败: {e}"),
        })?;
    if tok.access_token.trim().is_empty() {
        return Err(HexError::Upstream {
            code: 502,
            message: "栖影 Token 响应缺少 access_token".into(),
        });
    }
    Ok(tok)
}

fn extract_code_and_redirect(input: &str) -> Result<(String, Option<String>)> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(HexError::InvalidInput(
            "请提供栖影授权回调 URL 或授权码 code（hdc_...）".into(),
        ));
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        let parsed = Url::parse(trimmed)
            .map_err(|e| HexError::InvalidInput(format!("回调 URL 无效: {e}")))?;
        let code = parsed
            .query_pairs()
            .find(|(k, _)| k == "code")
            .map(|(_, v)| v.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| HexError::InvalidInput("回调 URL 中未包含 code 参数".into()))?;
        let mut base = parsed.clone();
        base.set_query(None);
        base.set_fragment(None);
        return Ok((code, Some(base.to_string())));
    }
    Ok((trimmed.to_owned(), None))
}

fn build_http_client(
    timeout_sec: u64,
    proxy_url: Option<&str>,
    insecure_tls: bool,
) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_sec.max(5)))
        // 阻止跨主机重定向，避免在走中转服务时把 Authorization 令牌转发到第三方域
        .redirect(reqwest::redirect::Policy::custom(|attempt| {
            if attempt.previous().len() >= 3 {
                return attempt.stop();
            }
            if let Some(prev) = attempt.previous().last()
                && prev.host_str() != attempt.url().host_str()
            {
                return attempt.stop();
            }
            attempt.follow()
        }))
        .user_agent(format!(
            "Hexgate-hdhaven-source/{}",
            hexgate_vfs_sdk::catalog_plugin_version(HDHAVEN_PLUGIN_ID)
        ));
    if insecure_tls {
        builder = builder.danger_accept_invalid_certs(true);
    }
    if let Some(raw_proxy) = proxy_url {
        let p = raw_proxy.trim();
        if !p.is_empty() {
            match p.to_ascii_lowercase().as_str() {
                "direct" | "none" | "off" => {
                    builder = builder.no_proxy();
                }
                _ => {
                    let proxy = reqwest::Proxy::all(p)
                        .map_err(|e| HexError::InvalidInput(format!("代理地址无效 {p:?}: {e}")))?;
                    builder = builder.proxy(proxy);
                }
            }
        }
    }
    builder
        .build()
        .map_err(|e| HexError::Network(format!("构建栖影 HTTP 客户端失败: {e}")))
}

async fn read_limited_body(mut resp: reqwest::Response, max_bytes: usize) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| HexError::Network(format!("读取栖影响应失败: {e}")))?
    {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(HexError::Upstream {
                code: 502,
                message: format!("栖影响应体超过上限（{max_bytes} 字节）"),
            });
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

fn normalize_base_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let effective = if trimmed.is_empty() {
        HDHAVEN_DEFAULT_BASE_URL
    } else {
        trimmed
    };
    let parsed = Url::parse(effective)
        .map_err(|_| HexError::InvalidInput(format!("栖影站点地址无效: {effective}")))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(HexError::InvalidInput(format!(
            "栖影站点地址无效: {effective}"
        )));
    }
    Ok(effective.to_owned())
}

fn resolve_slug(external_id: &str, detail_url: &str) -> Result<String> {
    let ext = external_id.trim();
    if !ext.is_empty() {
        return Ok(ext.to_owned());
    }
    if let Some(slug) = slug_from_detail_url(detail_url) {
        return Ok(slug);
    }
    Err(HexError::InvalidInput("缺少栖影资源 slug".into()))
}

fn build_resource_path(slug: &str, suffix: Option<&str>) -> Result<String> {
    let mut u = Url::parse("https://placeholder.invalid/resources")
        .map_err(|e| HexError::InvalidInput(e.to_string()))?;
    {
        let mut segs = u
            .path_segments_mut()
            .map_err(|_| HexError::InvalidInput("无法编码资源路径".into()))?;
        segs.push(slug);
        if let Some(tail) = suffix {
            segs.push(tail);
        }
    }
    Ok(u.path().to_owned())
}

fn slug_from_detail_url(detail_url: &str) -> Option<String> {
    let parsed = Url::parse(detail_url.trim()).ok()?;
    let segments: Vec<&str> = parsed.path_segments()?.filter(|s| !s.is_empty()).collect();
    if segments.len() >= 2 && segments[segments.len() - 2] == "resources" {
        return Some(segments[segments.len() - 1].to_owned());
    }
    None
}

fn resource_to_source_item(base_url: &str, r: HdhavenResource, provider: String) -> SourceItem {
    let media_title = r.media_title.trim();
    let raw_title = r.title.trim();
    let title = if !media_title.is_empty() {
        media_title.to_owned()
    } else {
        raw_title.to_owned()
    };

    let mut subtitle = if !raw_title.is_empty() && raw_title != title {
        raw_title.to_owned()
    } else {
        String::new()
    };
    let year = value_to_trimmed_string(&r.media_year);
    if !year.is_empty() {
        if !subtitle.is_empty() {
            subtitle.push_str(" · ");
            subtitle.push_str(&year);
        } else {
            subtitle = year;
        }
    }

    let detail_path = build_resource_path(r.slug.trim(), None)
        .unwrap_or_else(|_| format!("/resources/{}", r.slug.trim()));
    let detail_url = format!("{base_url}{detail_path}");
    let tmdb_id = value_to_i64(&r.tmdb_id);
    let size_bytes = parse_share_bytes(&r.share_size);
    let files_hint = label_hints(&r);
    let is_unlocked = r.is_unlocked;
    let unlock_cost = if is_unlocked {
        0
    } else {
        r.unlock_points.max(0)
    };
    let requires_unlock = !is_unlocked && unlock_cost > 0;

    SourceItem {
        external_id: r.slug.trim().to_owned(),
        source_kind: "cloud_share".to_owned(),
        provider,
        category: normalize_media_type(&r.media_type).to_owned(),
        title,
        subtitle,
        detail_url,
        tmdb_id,
        season: 0,
        size_bytes,
        files_hint,
        requires_unlock,
        unlock_cost,
        unlocked: is_unlocked,
        ..Default::default()
    }
}

fn label_hints(r: &HdhavenResource) -> Vec<String> {
    let mut hints = Vec::new();
    let push_trimmed = |dst: &mut Vec<String>, s: &str| {
        let t = s.trim();
        if !t.is_empty() && dst.len() < 50 {
            dst.push(t.to_owned());
        }
    };
    push_trimmed(&mut hints, &r.share_size);
    for v in &r.video_resolution {
        push_trimmed(&mut hints, v);
    }
    for v in &r.source {
        push_trimmed(&mut hints, v);
    }
    for v in &r.subtitle_language {
        push_trimmed(&mut hints, v);
    }
    for v in &r.version_tags {
        push_trimmed(&mut hints, v);
    }
    push_trimmed(&mut hints, &r.episode_range);
    hints
}

fn normalize_media_type(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "movie" | "film" | "电影" => "movie",
        "tv" | "series" | "剧集" | "电视剧" => "tv",
        "music" | "音乐" => "music",
        _ => "",
    }
}

fn normalize_pan_provider(pan_type: &str) -> String {
    match pan_type.trim().to_ascii_lowercase().as_str() {
        "115" => "115".to_owned(),
        "123" | "123pan" => "123".to_owned(),
        "guangya" | "guangyapan" | "光鸭" => "guangyapan".to_owned(),
        "ed2k" => "ed2k".to_owned(),
        "" => String::new(),
        other => other.to_owned(),
    }
}

fn payload_kind_for_url(u: &str) -> &'static str {
    if u.trim().to_ascii_lowercase().starts_with("magnet:?") {
        "magnet"
    } else {
        "link"
    }
}

fn split_non_empty_lines(raw: &str) -> Vec<String> {
    raw.lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

fn parse_share_bytes(raw: &str) -> i64 {
    let upper = raw.trim().to_ascii_uppercase();
    if upper.is_empty() {
        return 0;
    }
    let units: [(&str, f64); 5] = [
        ("TB", (1u64 << 40) as f64),
        ("GB", (1u64 << 30) as f64),
        ("MB", (1u64 << 20) as f64),
        ("KB", (1u64 << 10) as f64),
        ("B", 1.0),
    ];
    let mut mult = 1.0;
    let mut num_str = upper.as_str();
    for (suffix, factor) in units {
        if let Some(prefix) = upper.strip_suffix(suffix) {
            mult = factor;
            num_str = prefix.trim();
            break;
        }
    }
    match num_str.parse::<f64>() {
        Ok(val) if val.is_finite() && val > 0.0 => (val * mult) as i64,
        _ => 0,
    }
}

fn param_str(params: &Value, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(v) = params.get(*k) {
            match v {
                Value::String(s) => {
                    let t = s.trim();
                    if !t.is_empty() {
                        return Some(t.to_owned());
                    }
                }
                Value::Number(n) => return Some(n.to_string()),
                _ => {}
            }
        }
    }
    None
}

fn param_u64(params: &Value, keys: &[&str]) -> Option<u64> {
    for k in keys {
        if let Some(v) = params.get(*k) {
            if let Some(n) = v.as_u64() {
                return Some(n);
            }
            if let Some(s) = v.as_str()
                && let Ok(n) = s.trim().parse::<u64>()
            {
                return Some(n);
            }
        }
    }
    None
}

fn value_to_opt_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64().filter(|f| f.is_finite() && *f > 0.0),
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite() && *f > 0.0),
        _ => None,
    }
}

fn resolve_poster_url(base_url: &str, raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        return trimmed.to_owned();
    }
    if let Some(rest) = trimmed.strip_prefix('/') {
        if !rest.contains('/') {
            return format!("https://image.tmdb.org/t/p/w342/{rest}");
        }
        return format!("{base_url}/{rest}");
    }
    String::new()
}

fn resource_to_ui_json(base_url: &str, r: &HdhavenResource, provider: &str) -> Value {
    let slug = r.slug.trim();
    let media_title = r.media_title.trim();
    let raw_title = r.title.trim();
    let display_title = if !media_title.is_empty() {
        media_title
    } else {
        raw_title
    };
    let detail_path =
        build_resource_path(slug, None).unwrap_or_else(|_| format!("/resources/{slug}"));
    let detail_url = format!("{base_url}{detail_path}");
    let tmdb_id = value_to_i64(&r.tmdb_id);
    let year = value_to_trimmed_string(&r.media_year);
    let effective_cost = if r.is_unlocked {
        0
    } else {
        r.unlock_points.max(0)
    };
    json!({
        "slug": slug,
        "tmdb_id": tmdb_id,
        "media_type": normalize_media_type(&r.media_type),
        "title": raw_title,
        "media_title": media_title,
        "display_title": display_title,
        "media_year": year,
        "media_overview": r.media_overview.trim(),
        "poster_url": resolve_poster_url(base_url, &r.poster_path),
        "backdrop_url": resolve_poster_url(base_url, &r.backdrop_path),
        "pan_type": r.pan_type.trim(),
        "provider": provider,
        "share_size": r.share_size.trim(),
        "size_bytes": parse_share_bytes(&r.share_size),
        "links_count": r.links_count,
        "file_count": r.file_count,
        "episode_range": r.episode_range.trim(),
        "release_status": r.release_status.trim(),
        "episode_count": r.episode_count,
        "latest_episode": r.latest_episode,
        "new_episode_count": r.new_episode_count,
        "version_tags": r.version_tags,
        "video_resolution": r.video_resolution,
        "source": r.source,
        "subtitle_language": r.subtitle_language,
        "subtitle_type": r.subtitle_type,
        "remark": r.remark.trim(),
        "genres": r.genres,
        "douban_rating": value_to_opt_f64(&r.douban_rating),
        "unlock_points": effective_cost,
        "original_points": r.original_points.max(0),
        "hide_link": r.hide_link,
        "is_unlocked": r.is_unlocked,
        "validate_status": r.validate_status.trim(),
        "detail_url": detail_url,
        "created_at": r.created_at.trim(),
        "updated_at": r.updated_at.trim(),
    })
}

fn value_to_i64(v: &Value) -> i64 {
    match v {
        Value::Number(n) => n.as_i64().unwrap_or(0),
        Value::String(s) => s.trim().parse::<i64>().unwrap_or(0),
        _ => 0,
    }
}

fn value_to_trimmed_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.trim().to_owned(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio::sync::Mutex as AsyncMutex;

    async fn spawn_mock_server(router: Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        format!("http://{addr}")
    }

    fn test_source(base_url: &str, max_unlock_points: i32) -> HdhavenSource {
        HdhavenSource::from_config(HdhavenConfig {
            id: "hdhaven-test".into(),
            base_url: base_url.into(),
            relay_url: String::new(),
            client_id: "cid_test".into(),
            app_key: "hda_test".into(),
            use_borrowed_app: true,
            access_token: "hdt_test".into(),
            oauth_account_label: String::new(),
            accounts_raw: String::new(),
            max_unlock_points,
            proxy_url: Some("direct".into()),
            insecure_tls: false,
            timeout_sec: 10,
        })
        .unwrap()
        .with_min_gap(Duration::ZERO)
    }

    #[tokio::test]
    async fn search_maps_resources_and_filters_providers() {
        let app = Router::new().route(
            "/api/openapi/v1/resources",
            get(|headers: HeaderMap| async move {
                assert_eq!(headers.get("authorization").unwrap(), "Bearer hdt_test");
                assert_eq!(headers.get("x-hdhaven-app-key").unwrap(), "hda_test");
                Json(json!({
                    "success": true,
                    "data": [
                        {
                            "slug": "abc123",
                            "tmdb_id": "1396",
                            "media_type": "tv",
                            "media_title": "绝命毒师",
                            "title": "绝命毒师 S01",
                            "media_year": "2008",
                            "pan_type": "115",
                            "share_size": "12.50 GB",
                            "unlock_points": 5,
                            "is_unlocked": false,
                            "video_resolution": ["2160p"],
                            "source": ["WEB-DL"]
                        },
                        {
                            "slug": "free1",
                            "tmdb_id": 603,
                            "media_type": "movie",
                            "media_title": "免费片",
                            "pan_type": "123",
                            "unlock_points": 10,
                            "is_unlocked": true
                        }
                    ]
                }))
            }),
        );
        let base_url = spawn_mock_server(app).await;
        let src = test_source(&base_url, 0);

        let all = src
            .search_with_providers(
                &SearchQuery {
                    keyword: "绝命毒师".into(),
                    media_type: "tv".into(),
                    ..Default::default()
                },
                &[],
                Some(10),
            )
            .await
            .unwrap();
        assert_eq!(all.items.len(), 2);
        let first = &all.items[0];
        assert_eq!(first.external_id, "abc123");
        assert_eq!(first.provider, "115");
        assert_eq!(first.tmdb_id, 1396);
        assert!(first.requires_unlock);
        assert_eq!(first.unlock_cost, 5);
        assert_eq!(first.size_bytes, (12.5 * (1u64 << 30) as f64) as i64);
        assert_eq!(first.title, "绝命毒师");
        assert_eq!(first.subtitle, "绝命毒师 S01 · 2008");

        let second = &all.items[1];
        assert!(!second.requires_unlock);
        assert_eq!(second.unlock_cost, 0);
        assert!(second.unlocked);

        let only_115 = src
            .search_with_providers(&SearchQuery::default(), &["115".into()], Some(10))
            .await
            .unwrap();
        assert_eq!(only_115.items.len(), 1);
        assert_eq!(only_115.items[0].external_id, "abc123");
    }

    #[tokio::test]
    async fn detail_and_payload_respect_allow_paid_unlock_and_surface_errors() {
        let captured = Arc::new(AsyncMutex::new(Vec::<Value>::new()));
        let app =
            Router::new()
                .route(
                    "/api/openapi/v1/resources/abc123",
                    get(|| async {
                        Json(json!({
                            "success": true,
                            "data": {
                                "slug": "abc123",
                                "media_type": "tv",
                                "media_title": "绝命毒师",
                                "pan_type": "115",
                                "unlock_points": 5,
                                "is_unlocked": false
                            }
                        }))
                    }),
                )
                .route(
                    "/api/openapi/v1/resources/abc123/unlock",
                    post(
                        |State(log): State<Arc<AsyncMutex<Vec<Value>>>>,
                         Json(body): Json<Value>| async move {
                            log.lock().await.push(body);
                            Json(json!({
                                "success": true,
                                "data": {
                                    "url": "https://115cdn.com/s/SWabc\nhttps://115cdn.com/s/SWdef",
                                    "access_code": "u700",
                                    "already_owned": false,
                                    "points_left": 100
                                }
                            }))
                        },
                    ),
                )
                .route(
                    "/api/openapi/v1/resources/too-expensive/unlock",
                    post(|| async {
                        (
                            StatusCode::CONFLICT,
                            Json(json!({
                                "code": "PRICE_EXCEEDS_LIMIT",
                                "message": "价格超出上限"
                            })),
                        )
                    }),
                )
                .with_state(Arc::clone(&captured));

        let base_url = spawn_mock_server(app).await;
        let src = test_source(&base_url, 8);

        let detail = src
            .fetch_detail("", "https://hdhaven.com/resources/abc123")
            .await
            .unwrap();
        assert_eq!(detail.external_id, "abc123");

        let p1 = src.fetch_payload("abc123", false).await.unwrap();
        assert_eq!(p1.kind, "link");
        assert_eq!(p1.url, "https://115cdn.com/s/SWabc");
        assert_eq!(p1.receive_code, "u700");

        let _p2 = src.fetch_payload("abc123", true).await.unwrap();
        let bodies = captured.lock().await;
        assert_eq!(bodies[0]["max_points"], json!(0));
        assert_eq!(bodies[1]["max_points"], json!(8));

        let err = src.fetch_payload("too-expensive", false).await.unwrap_err();
        assert!(err.to_string().contains("PRICE_EXCEEDS_LIMIT"));
    }

    #[test]
    fn config_falls_back_to_borrowed_credentials_unless_disabled() {
        let mut cfg = PluginInstanceConfig {
            password: "hdt_user".into(),
            ..Default::default()
        };
        let src = HdhavenSource::from_plugin_instance("h1", &cfg, None).unwrap();
        assert!(src.using_relay());
        assert_eq!(src.app_key(), None);
        assert_eq!(src.api_base_url(), HDHAVEN_DEFAULT_RELAY_URL);
        assert_eq!(src.client_id(), HDHAVEN_BORROWED_CLIENT_ID);

        // 支持自定义中转地址（仍走中转模式，不携带 app_key）
        cfg.extra
            .insert("relay_url".into(), "https://relay.example.com/".into());
        let custom_relay = HdhavenSource::from_plugin_instance("h1b", &cfg, None).unwrap();
        assert!(custom_relay.using_relay());
        assert_eq!(custom_relay.app_key(), None);
        assert_eq!(custom_relay.api_base_url(), "https://relay.example.com");

        // 填写自有 app_key 时优先直连官方站点并携带自有 app_key
        cfg.token = "hda_own".into();
        let own = HdhavenSource::from_plugin_instance("h2", &cfg, None).unwrap();
        assert!(!own.using_relay());
        assert_eq!(own.app_key(), Some("hda_own"));
        assert_eq!(own.api_base_url(), HDHAVEN_DEFAULT_BASE_URL);

        // 显式禁用借用且未填 app_key 时报错
        let err = HdhavenSource::from_config(HdhavenConfig {
            id: "h3".into(),
            base_url: HDHAVEN_DEFAULT_BASE_URL.into(),
            relay_url: String::new(),
            client_id: String::new(),
            app_key: String::new(),
            use_borrowed_app: false,
            access_token: "hdt_user".into(),
            oauth_account_label: String::new(),
            accounts_raw: String::new(),
            max_unlock_points: 0,
            proxy_url: None,
            insecure_tls: false,
            timeout_sec: 15,
        });
        assert!(err.is_err());
    }

    #[tokio::test]
    async fn oauth_actions_build_authorize_url_and_exchange_code() {
        let auth = build_oauth_authorize_action(&json!({})).unwrap();
        assert!(auth.ok);
        let auth_url = auth.data["authorize_url"].as_str().unwrap();
        assert!(auth_url.starts_with("https://hdhaven.com/oauth/authorize?"));
        assert!(auth_url.contains(HDHAVEN_BORROWED_CLIENT_ID));
        assert!(auth_url.contains("resources%3Aunlock"));

        let seen_app_keys = Arc::new(AsyncMutex::new(Vec::<Option<String>>::new()));
        let app = Router::new()
            .route(
                "/api/openapi/oauth/token",
                post(
                    |State(keys): State<Arc<AsyncMutex<Vec<Option<String>>>>>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        keys.lock().await.push(
                            headers
                                .get("x-hdhaven-app-key")
                                .and_then(|v| v.to_str().ok())
                                .map(|s| s.to_owned()),
                        );
                        assert_eq!(body["grant_type"], "authorization_code");
                        assert_eq!(body["code"], "hdc_abc");
                        assert_eq!(body["redirect_uri"], "http://localhost/hdhaven/callback");
                        Json(json!({
                            "access_token": "hdt_new_token",
                            "token_type": "Bearer",
                            "scope": "account:read checkin:write resources:read resources:unlock",
                            "user_number": 11135
                        }))
                    },
                ),
            )
            .with_state(Arc::clone(&seen_app_keys));
        let mock_url = spawn_mock_server(app).await;

        // 1. 借用中转模式：换令牌发往 relay_url，不携带 X-HDHaven-App-Key
        let res = exchange_oauth_code_action(&json!({
            "base_url": "https://hdhaven.com",
            "relay_url": mock_url,
            "callback_url": "http://localhost/hdhaven/callback?code=hdc_abc&state=xyz",
            "proxy_url": "direct"
        }))
        .await
        .unwrap();
        assert!(res.ok);
        assert_eq!(res.data["access_token"], "hdt_new_token");
        assert_eq!(res.data["user_number"], 11135);
        assert_eq!(res.data["has_unlock_scope"], true);

        // 2. 自有 app_key 模式：直连 base_url 并携带 X-HDHaven-App-Key
        let direct_res = exchange_oauth_code_action(&json!({
            "base_url": mock_url,
            "app_key": "hda_custom_key",
            "callback_url": "http://localhost/hdhaven/callback?code=hdc_abc&state=xyz",
            "proxy_url": "direct"
        }))
        .await
        .unwrap();
        assert!(direct_res.ok);

        let keys = seen_app_keys.lock().await;
        assert_eq!(keys.as_slice(), &[None, Some("hda_custom_key".to_owned())]);
    }

    #[tokio::test]
    async fn ui_actions_search_resources_and_detail_return_rich_metadata() {
        let app = Router::new()
            .route(
                "/api/openapi/v1/resources",
                get(
                    |axum::extract::RawQuery(raw_q): axum::extract::RawQuery| async move {
                        let q = raw_q.unwrap_or_default();
                        assert!(q.contains("pan=guangya"), "unexpected query: {q}");
                        assert!(q.contains("page=2"), "unexpected query: {q}");
                        Json(json!({
                            "success": true,
                            "data": [
                                {
                                    "slug": "dune-4k",
                                    "tmdb_id": "438631",
                                    "media_type": "movie",
                                    "title": "沙丘 2160p REMUX",
                                    "media_title": "沙丘",
                                    "media_year": 2021,
                                    "media_overview": "少年保罗的沙漠命运",
                                    "poster_path": "/dune.jpg",
                                    "pan_type": "guangya",
                                    "share_size": "54.2 GB",
                                    "file_count": 2,
                                    "links_count": 1,
                                    "douban_rating": 7.7,
                                    "video_resolution": ["2160p"],
                                    "source": ["BluRay"],
                                    "subtitle_language": null,
                                    "genres": ["科幻", "冒险"],
                                    "remark": "中字原盘",
                                    "unlock_points": 5,
                                    "original_points": 10,
                                    "is_unlocked": false,
                                    "validate_status": "valid"
                                }
                            ],
                            "meta": {
                                "page": 2,
                                "page_size": 20,
                                "total": 41,
                                "total_pages": 3
                            }
                        }))
                    },
                ),
            )
            .route(
                "/api/openapi/v1/resources/dune-4k",
                get(|| async {
                    Json(json!({
                        "success": true,
                        "data": {
                            "slug": "dune-4k",
                            "tmdb_id": 438631,
                            "media_type": "movie",
                            "title": "沙丘 2160p REMUX",
                            "media_title": "沙丘",
                            "media_year": "2021",
                            "media_overview": "少年保罗的沙漠命运",
                            "poster_path": "/dune.jpg",
                            "pan_type": "guangya",
                            "share_size": "54.2 GB",
                            "douban_rating": "7.7",
                            "unlock_points": 5,
                            "is_unlocked": false
                        }
                    }))
                }),
            );
        let base_url = spawn_mock_server(app).await;
        let src = test_source(&base_url, 0);

        let search_resp = src
            .execute_action(
                "search_resources",
                &json!({ "q": "沙丘", "pan": "guangyapan", "page": 2, "page_size": 20 }),
            )
            .await
            .unwrap();
        assert!(search_resp.ok);
        assert_eq!(search_resp.data["total"], 41);
        assert_eq!(search_resp.data["total_pages"], 3);
        assert_eq!(search_resp.data["page"], 2);
        let items = search_resp.data["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["slug"], "dune-4k");
        assert_eq!(items[0]["provider"], "guangyapan");
        assert_eq!(items[0]["tmdb_id"], 438631);
        assert_eq!(
            items[0]["poster_url"],
            "https://image.tmdb.org/t/p/w342/dune.jpg"
        );
        assert_eq!(items[0]["douban_rating"], 7.7);
        assert_eq!(items[0]["unlock_points"], 5);

        let detail_resp = src
            .execute_action("resource_detail", &json!({ "slug": "dune-4k" }))
            .await
            .unwrap();
        assert!(detail_resp.ok);
        assert_eq!(detail_resp.data["resource"]["slug"], "dune-4k");
        assert_eq!(detail_resp.data["resource"]["media_title"], "沙丘");
        assert_eq!(detail_resp.data["resource"]["douban_rating"], 7.7);
    }

    #[tokio::test]
    async fn oauth_flow_store_supports_auto_callback_polling_and_manual_paste() {
        let app = Router::new()
            .route(
                "/api/openapi/oauth/token",
                post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                    assert!(headers.get("x-hdhaven-app-key").is_none());
                    assert_eq!(body["grant_type"], "authorization_code");
                    let code = body["code"].as_str().unwrap();
                    let redir = body["redirect_uri"].as_str().unwrap();
                    assert!(
                        redir.starts_with(
                            "https://lux.example.com/api/plugins/hdhaven/oauth/callback/hdh_"
                        ),
                        "unexpected redirect_uri: {redir}"
                    );
                    Json(json!({
                        "access_token": format!("hdt_for_{code}"),
                        "token_type": "Bearer",
                        "scope": "account:read checkin:write resources:read resources:unlock",
                        "user_number": 11135
                    }))
                }),
            )
            .route(
                "/api/openapi/v1/me",
                get(|headers: HeaderMap| async move {
                    assert!(headers.get("x-hdhaven-app-key").is_none());
                    assert!(
                        headers
                            .get("authorization")
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .starts_with("Bearer hdt_for_")
                    );
                    Json(json!({
                        "success": true,
                        "data": {
                            "user_number": 11135,
                            "nickname": "pdz",
                            "points": 88,
                            "is_member": false,
                            "checkin_today": true
                        }
                    }))
                }),
            );
        let relay_url = spawn_mock_server(app).await;
        let store = HdhavenOAuthStore::new();

        // 1. Automatic callback flow (authorize stays on hdhaven.com; token + /me go to relay_url)
        let started = store
            .start_flow(
                &json!({
                    "instance_id": "hdhaven-1",
                    "callback_origin": "https://lux.example.com",
                    "base_url": "https://hdhaven.com",
                    "relay_url": relay_url,
                    "proxy_url": "direct"
                }),
                None,
            )
            .unwrap();
        let sid = started["session_id"].as_str().unwrap().to_owned();
        assert!(sid.starts_with("hdh_"));
        assert_eq!(started["status"], "pending");
        let auth_url = started["auth_url"].as_str().unwrap();
        assert!(auth_url.starts_with("https://hdhaven.com/oauth/authorize?"));
        assert!(auth_url.contains(HDHAVEN_BORROWED_CLIENT_ID));
        assert!(auth_url.contains("api%2Fplugins%2Fhdhaven%2Foauth%2Fcallback%2F"));
        assert_eq!(store.poll_flow(&sid)["status"], "pending");

        let cb_res = store
            .complete_callback(
                &json!({
                    "session_id": sid,
                    "code": "hdc_auto",
                    "state": sid,
                    "callback_url": format!("/api/plugins/hdhaven/oauth/callback/{sid}?code=hdc_auto&state={sid}")
                }),
                None,
            )
            .await
            .unwrap();
        assert!(cb_res.ok);
        assert_eq!(cb_res.data["access_token"], "hdt_for_hdc_auto");
        assert_eq!(cb_res.data["oauth_account_label"], "pdz (#11135)");
        assert_eq!(cb_res.data["account"], "pdz (#11135)");
        assert_eq!(cb_res.data["instance_id"], "hdhaven-1");
        assert_eq!(
            cb_res.data["persist_extra"]["access_token"],
            "hdt_for_hdc_auto"
        );
        assert_eq!(
            cb_res.data["persist_extra"]["oauth_account_label"],
            "pdz (#11135)"
        );

        // Polling returns completed result; repeated callback is idempotent.
        let polled = store.poll_flow(&sid);
        assert_eq!(polled["status"], "completed");
        assert_eq!(polled["result"]["access_token"], "hdt_for_hdc_auto");
        let repeated = store
            .complete_callback(&json!({ "session_id": sid, "code": "hdc_auto" }), None)
            .await
            .unwrap();
        assert_eq!(repeated.data["access_token"], "hdt_for_hdc_auto");

        // 2. Manual callback paste flow (only session_id + full callback_url)
        let started2 = store
            .start_flow(
                &json!({
                    "callback_origin": "https://lux.example.com",
                    "base_url": "https://hdhaven.com",
                    "relay_url": relay_url,
                    "proxy_url": "direct"
                }),
                None,
            )
            .unwrap();
        let sid2 = started2["session_id"].as_str().unwrap().to_owned();
        let manual_res = store
            .complete_callback(
                &json!({
                    "session_id": sid2,
                    "callback_url": format!("https://lux.example.com/api/plugins/hdhaven/oauth/callback/{sid2}?code=hdc_manual&state={sid2}")
                }),
                None,
            )
            .await
            .unwrap();
        assert!(manual_res.ok);
        assert_eq!(manual_res.data["access_token"], "hdt_for_hdc_manual");
        assert_eq!(store.poll_flow(&sid2)["status"], "completed");

        // 3. Error callback marks session failed; unknown session is expired.
        let started3 = store
            .start_flow(
                &json!({
                    "callback_origin": "https://lux.example.com",
                    "base_url": "https://hdhaven.com",
                    "relay_url": relay_url,
                    "proxy_url": "direct"
                }),
                None,
            )
            .unwrap();
        let sid3 = started3["session_id"].as_str().unwrap().to_owned();
        let err = store
            .complete_callback(
                &json!({
                    "session_id": sid3,
                    "error": "access_denied",
                    "error_description": "user cancelled"
                }),
                None,
            )
            .await;
        assert!(err.is_err());
        assert_eq!(store.poll_flow(&sid3)["status"], "failed");
        assert_eq!(store.poll_flow("hdh_nonexistent")["status"], "expired");
    }

    #[test]
    fn parse_hdhaven_accounts_supports_multiline_labels_dedup_and_accounts_only() {
        let raw = r#"
            # 注释行应忽略
            // 另一种注释
            hdt_primary_tok
            小号A:hdt_acc_a
            小号B=hdt_acc_b
            小号C|Bearer hdt_acc_c
            pdz(#222):hdt_acc_d
            hdt_acc_e
            重复A:hdt_acc_a
        "#;
        let (entries, extra_count) = parse_hdhaven_accounts("hdt_primary_tok", "主号(#1)", raw);
        assert_eq!(extra_count, 7);
        assert_eq!(entries.len(), 6);
        assert_eq!(entries[0].label, "主号(#1)");
        assert!(entries[0].is_primary);
        assert_eq!(entries[0].access_token, "hdt_primary_tok");
        assert_eq!(entries[1].label, "小号A");
        assert_eq!(entries[1].access_token, "hdt_acc_a");
        assert!(!entries[1].is_primary);
        assert_eq!(entries[2].label, "小号B");
        assert_eq!(entries[2].access_token, "hdt_acc_b");
        assert_eq!(entries[3].label, "小号C");
        assert_eq!(entries[3].access_token, "hdt_acc_c");
        assert_eq!(entries[4].label, "pdz(#222)");
        assert_eq!(entries[4].access_token, "hdt_acc_d");
        assert_eq!(entries[5].label, "账号 #6");
        assert_eq!(entries[5].access_token, "hdt_acc_e");

        // 仅配置 accounts（access_token 留空）也能正常构建 HdhavenSource
        let src = HdhavenSource::from_config(HdhavenConfig {
            id: "pool-only".into(),
            base_url: HDHAVEN_DEFAULT_BASE_URL.into(),
            relay_url: String::new(),
            client_id: String::new(),
            app_key: String::new(),
            use_borrowed_app: true,
            access_token: String::new(),
            oauth_account_label: String::new(),
            accounts_raw: "A:hdt_tok_1\nB:hdt_tok_2".into(),
            max_unlock_points: 5,
            proxy_url: None,
            insecure_tls: false,
            timeout_sec: 10,
        })
        .unwrap();
        assert_eq!(src.account_count(), 2);
    }

    #[tokio::test]
    async fn multi_account_pool_aggregates_info_batch_checkin_and_failovers_search_and_unlock() {
        type TokenLog = Arc<AsyncMutex<Vec<String>>>;
        type PoolLogs = (TokenLog, TokenLog, TokenLog);

        let search_tokens = Arc::new(AsyncMutex::new(Vec::<String>::new()));
        let unlock_tokens = Arc::new(AsyncMutex::new(Vec::<String>::new()));
        let checkin_tokens = Arc::new(AsyncMutex::new(Vec::<String>::new()));

        let app = Router::new()
            .route(
                "/api/openapi/v1/me",
                get(|headers: HeaderMap| async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    match auth {
                        "Bearer hdt_acc1" => (
                            StatusCode::OK,
                            Json(json!({
                                "success": true,
                                "data": {
                                    "user_number": 1001,
                                    "nickname": "大号",
                                    "points": 10,
                                    "is_member": false,
                                    "checkin_today": true,
                                    "level": { "level": 1, "name": "初来乍到", "api_daily_limit": 200 }
                                }
                            })),
                        ),
                        "Bearer hdt_acc2" => (
                            StatusCode::OK,
                            Json(json!({
                                "success": true,
                                "data": {
                                    "user_number": 1002,
                                    "nickname": "小号富豪",
                                    "points": 150,
                                    "is_member": true,
                                    "checkin_today": false,
                                    "level": { "level": 3, "name": "资深影迷", "api_daily_limit": 500 }
                                }
                            })),
                        ),
                        _ => (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({
                                "code": "INVALID_TOKEN",
                                "message": "Token 已失效"
                            })),
                        ),
                    }
                }),
            )
            .route(
                "/api/openapi/v1/checkin",
                post(
                    |State((_, _, ck_log)): State<PoolLogs>, headers: HeaderMap| async move {
                        let auth = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        ck_log.lock().await.push(auth.clone());
                        match auth.as_str() {
                            "Bearer hdt_acc1" => (
                                StatusCode::CONFLICT,
                                Json(json!({
                                    "code": "ALREADY_CHECKED_IN",
                                    "message": "今日已签到"
                                })),
                            ),
                            "Bearer hdt_acc2" => (
                                StatusCode::OK,
                                Json(json!({
                                    "success": true,
                                    "data": { "points_gained": 15, "points_left": 165 }
                                })),
                            ),
                            _ => (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({ "code": "INVALID_TOKEN", "message": "Token 失效" })),
                            ),
                        }
                    },
                ),
            )
            .route(
                "/api/openapi/v1/resources",
                get(
                    |State((s_log, _, _)): State<PoolLogs>, headers: HeaderMap| async move {
                        let auth = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        s_log.lock().await.push(auth.clone());
                        if auth == "Bearer hdt_acc1" {
                            return (
                                StatusCode::TOO_MANY_REQUESTS,
                                Json(json!({
                                    "code": "RATE_LIMITED",
                                    "message": "请求频繁",
                                    "retry_after": 60
                                })),
                            );
                        }
                        if auth == "Bearer hdt_acc3_bad" {
                            return (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({ "code": "INVALID_TOKEN", "message": "Token 失效" })),
                            );
                        }
                        (
                            StatusCode::OK,
                            Json(json!({
                                "success": true,
                                "data": [{
                                    "slug": "pool-movie",
                                    "tmdb_id": 100,
                                    "media_type": "movie",
                                    "media_title": "号池测试片",
                                    "pan_type": "115",
                                    "unlock_points": 20,
                                    "is_unlocked": false
                                }]
                            })),
                        )
                    },
                ),
            )
            .route(
                "/api/openapi/v1/resources/pool-movie/unlock",
                post(
                    |State((_, u_log, _)): State<PoolLogs>, headers: HeaderMap| async move {
                        let auth = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        u_log.lock().await.push(auth.clone());
                        match auth.as_str() {
                            "Bearer hdt_acc1" => (
                                StatusCode::BAD_REQUEST,
                                Json(json!({
                                    "code": "INSUFFICIENT_POINTS",
                                    "message": "积分不足"
                                })),
                            ),
                            "Bearer hdt_acc2" => (
                                StatusCode::OK,
                                Json(json!({
                                    "success": true,
                                    "data": {
                                        "url": "https://115cdn.com/s/SWpoolOK",
                                        "access_code": "p999",
                                        "already_owned": false,
                                        "points_spent": 20,
                                        "points_left": 145
                                    }
                                })),
                            ),
                            _ => (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({ "code": "INVALID_TOKEN", "message": "Token 失效" })),
                            ),
                        }
                    },
                ),
            )
            .with_state((
                Arc::clone(&search_tokens),
                Arc::clone(&unlock_tokens),
                Arc::clone(&checkin_tokens),
            ));

        let base_url = spawn_mock_server(app).await;
        let src = HdhavenSource::from_config(HdhavenConfig {
            id: "hdhaven-pool".into(),
            base_url,
            relay_url: String::new(),
            client_id: "cid".into(),
            app_key: "hda_pool".into(),
            use_borrowed_app: false,
            access_token: "hdt_acc1".into(),
            oauth_account_label: "大号".into(),
            accounts_raw: "小号富豪:hdt_acc2\n失效号:hdt_acc3_bad".into(),
            max_unlock_points: 30,
            proxy_url: Some("direct".into()),
            insecure_tls: false,
            timeout_sec: 10,
        })
        .unwrap()
        .with_min_gap(Duration::ZERO);

        assert_eq!(src.account_count(), 3);

        // 1. 并发查询账号状态：部分账号失效不拖垮整体，正确汇总积分与日额度
        let info = src
            .execute_action("account_info", &json!({}))
            .await
            .unwrap();
        assert!(info.ok);
        assert_eq!(info.data["account_count"], 3);
        assert_eq!(info.data["available_account_count"], 2);
        assert_eq!(info.data["checked_in_count"], 1);
        assert_eq!(info.data["total_points"], 160);
        assert_eq!(info.data["total_daily_limit"], 700);
        assert_eq!(info.data["extra_accounts_count"], 2);
        let accs = info.data["accounts"].as_array().unwrap();
        assert_eq!(accs.len(), 3);
        assert_eq!(accs[0]["ok"], true);
        assert_eq!(accs[1]["ok"], true);
        assert_eq!(accs[2]["ok"], false);

        // 2. 批量签到：已签到算成功(already_checked_in)，新签累计积分，坏号单独记失败
        let ck = src.execute_action("checkin", &json!({})).await.unwrap();
        assert!(ck.ok);
        assert_eq!(ck.data["account_count"], 3);
        assert_eq!(ck.data["newly_checked_count"], 1);
        assert_eq!(ck.data["already_checked_in_count"], 1);
        assert_eq!(ck.data["failed_count"], 1);
        assert_eq!(ck.data["total_points_gained"], 15);
        assert_eq!(checkin_tokens.lock().await.len(), 3);

        // 3. 指定账号解锁：显式指定 acc1 时不会偷偷切换到 acc2（直接暴露 acc1 积分不足）
        let pinned_err = src
            .execute_action(
                "unlock_resource",
                &json!({ "slug": "pool-movie", "max_points": 20, "account_index": 0 }),
            )
            .await
            .unwrap_err();
        assert!(
            pinned_err.to_string().contains("INSUFFICIENT_POINTS"),
            "unexpected pinned err: {pinned_err}"
        );

        // 4. 检索自动故障转移：acc1 遇 429 冷却后自动切到 acc2 成功返回
        let search = src
            .search_with_providers(&SearchQuery::default(), &[], Some(10))
            .await
            .unwrap();
        assert_eq!(search.items.len(), 1);
        assert_eq!(search.items[0].external_id, "pool-movie");
        assert!(
            search_tokens
                .lock()
                .await
                .contains(&"Bearer hdt_acc2".into())
        );

        // 5. 自动解锁：按缓存积分/冷却状态优先选 acc2 解锁成功并返回执行账号
        let unlocked = src
            .execute_action(
                "unlock_resource",
                &json!({ "slug": "pool-movie", "max_points": 20 }),
            )
            .await
            .unwrap();
        assert!(unlocked.ok);
        assert_eq!(unlocked.data["url"], "https://115cdn.com/s/SWpoolOK");
        assert_eq!(unlocked.data["account_index"], 1);
        assert_eq!(unlocked.data["account_label"], "小号富豪");
        assert_eq!(unlocked.data["points_left"], 145);

        // 6. acc1 处于 60s 冷却期时，状态查询与诊断应快速返回而不阻塞等待冷却结束
        let cool_start = Instant::now();
        let info_cool = src
            .execute_action("account_info", &json!({}))
            .await
            .unwrap();
        assert!(cool_start.elapsed() < Duration::from_secs(5));
        assert_eq!(info_cool.data["accounts"][0]["in_cooldown"], true);
        assert!(
            info_cool.data["accounts"][0]["cooldown_remaining_sec"]
                .as_u64()
                .unwrap_or(0)
                > 0
        );
        assert_eq!(info_cool.data["available_account_count"], 1);

        let diag = src.diagnose().await.unwrap();
        assert!(cool_start.elapsed() < Duration::from_secs(5));
        assert!(diag.ok);
        assert_eq!(diag.sample_count, 1);
        assert_eq!(diag.checks.len(), 4);
    }

    #[tokio::test]
    async fn oauth_callback_auto_appends_new_accounts_and_refreshes_existing_in_place() {
        let app = Router::new()
            .route(
                "/api/openapi/oauth/token",
                post(|Json(body): Json<Value>| async move {
                    let code = body["code"].as_str().unwrap_or("");
                    let (tok, user_no) = match code {
                        "code_u2" => ("hdt_u2_v1", 2002),
                        "code_u3" => ("hdt_u3_v1", 3003),
                        "code_u1_refresh" => ("hdt_u1_v2", 1001),
                        "code_u2_refresh" => ("hdt_u2_v2", 2002),
                        _ => ("hdt_other", 9999),
                    };
                    (
                        StatusCode::OK,
                        Json(json!({
                            "access_token": tok,
                            "token_type": "Bearer",
                            "scope": "account:read checkin:write resources:read resources:unlock",
                            "user_number": user_no
                        })),
                    )
                }),
            )
            .route(
                "/api/openapi/v1/me",
                get(|headers: HeaderMap| async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    match auth {
                        "Bearer hdt_u1_v1" | "Bearer hdt_u1_v2" => (
                            StatusCode::OK,
                            Json(json!({
                                "success": true,
                                "data": { "user_number": 1001, "nickname": "大号", "points": 100 }
                            })),
                        ),
                        "Bearer hdt_u2_v1" | "Bearer hdt_u2_v2" => (
                            StatusCode::OK,
                            Json(json!({
                                "success": true,
                                "data": { "user_number": 2002, "nickname": "二号", "points": 80 }
                            })),
                        ),
                        "Bearer hdt_u3_v1" => (
                            StatusCode::OK,
                            Json(json!({
                                "success": true,
                                "data": { "user_number": 3003, "nickname": "三号", "points": 60 }
                            })),
                        ),
                        _ => (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({ "code": "INVALID_TOKEN", "message": "Token 失效" })),
                        ),
                    }
                }),
            );

        let base_url = spawn_mock_server(app).await;
        let store = HdhavenOAuthStore::new();

        // 初始已有 1 个主账号（大号 #1001）
        let src1 = HdhavenSource::from_config(HdhavenConfig {
            id: "inst-1".into(),
            base_url: base_url.clone(),
            relay_url: String::new(),
            client_id: "cid".into(),
            app_key: "hda_test".into(),
            use_borrowed_app: false,
            access_token: "hdt_u1_v1".into(),
            oauth_account_label: "大号 (#1001)".into(),
            accounts_raw: String::new(),
            max_unlock_points: 0,
            proxy_url: Some("direct".into()),
            insecure_tls: false,
            timeout_sec: 10,
        })
        .unwrap()
        .with_min_gap(Duration::ZERO);

        // 1) 无痕窗口授权不同账号（二号 #2002）：保留原主号，自动写入 accounts，且不覆写 access_token
        let s1 = store
            .start_flow(
                &json!({
                    "instance_id": "inst-1",
                    "callback_origin": "http://127.0.0.1:2084",
                    "base_url": base_url,
                    "proxy_url": "direct"
                }),
                Some(&src1),
            )
            .unwrap();
        let sid1 = s1["session_id"].as_str().unwrap().to_owned();
        assert_eq!(
            store.resolve_instance_id(&json!({ "session_id": sid1 })),
            "inst-1"
        );
        let r1 = store
            .complete_callback(
                &json!({ "session_id": sid1, "code": "code_u2", "state": sid1 }),
                Some(&src1),
            )
            .await
            .unwrap();
        assert_eq!(r1.data["merge_action"], "append_extra");
        assert_eq!(r1.data["account_count"], 2);
        assert!(r1.data.get("access_token").is_none());
        assert!(r1.data["persist_extra"].get("access_token").is_none());
        let accounts_after_2 = r1.data["persist_extra"]["accounts"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(accounts_after_2, "二号 (#2002):hdt_u2_v1");
        assert_eq!(
            r1.data["persist_extra"]["oauth_account_label"],
            "大号 (#1001) 等 2 个账号"
        );

        // 2) 热重载为 2 账号实例后，再授权三号 #3003：保留二号并追加三号，标签更新为「等 3 个账号」
        let src2 = HdhavenSource::from_config(HdhavenConfig {
            id: "inst-1".into(),
            base_url: base_url.clone(),
            relay_url: String::new(),
            client_id: "cid".into(),
            app_key: "hda_test".into(),
            use_borrowed_app: false,
            access_token: "hdt_u1_v1".into(),
            oauth_account_label: "大号 (#1001) 等 2 个账号".into(),
            accounts_raw: accounts_after_2,
            max_unlock_points: 0,
            proxy_url: Some("direct".into()),
            insecure_tls: false,
            timeout_sec: 10,
        })
        .unwrap()
        .with_min_gap(Duration::ZERO);
        assert_eq!(src2.account_count(), 2);

        let s2 = store
            .start_flow(
                &json!({
                    "instance_id": "inst-1",
                    "callback_origin": "http://127.0.0.1:2084",
                    "base_url": base_url,
                    "proxy_url": "direct"
                }),
                Some(&src2),
            )
            .unwrap();
        let sid2 = s2["session_id"].as_str().unwrap().to_owned();
        let r2 = store
            .complete_callback(
                &json!({ "session_id": sid2, "code": "code_u3", "state": sid2 }),
                Some(&src2),
            )
            .await
            .unwrap();
        assert_eq!(r2.data["merge_action"], "append_extra");
        assert_eq!(r2.data["account_count"], 3);
        assert!(r2.data["persist_extra"].get("access_token").is_none());
        let accounts_after_3 = r2.data["persist_extra"]["accounts"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            accounts_after_3,
            "二号 (#2002):hdt_u2_v1\n三号 (#3003):hdt_u3_v1"
        );
        assert_eq!(
            r2.data["persist_extra"]["oauth_account_label"],
            "大号 (#1001) 等 3 个账号"
        );

        // 3) 3 账号实例下重新授权同一主号（大号 #1001）：原地刷新主 access_token，不动 accounts
        let src3 = HdhavenSource::from_config(HdhavenConfig {
            id: "inst-1".into(),
            base_url: base_url.clone(),
            relay_url: String::new(),
            client_id: "cid".into(),
            app_key: "hda_test".into(),
            use_borrowed_app: false,
            access_token: "hdt_u1_v1".into(),
            oauth_account_label: "大号 (#1001) 等 3 个账号".into(),
            accounts_raw: accounts_after_3,
            max_unlock_points: 0,
            proxy_url: Some("direct".into()),
            insecure_tls: false,
            timeout_sec: 10,
        })
        .unwrap()
        .with_min_gap(Duration::ZERO);
        assert_eq!(src3.account_count(), 3);

        let s3 = store
            .start_flow(
                &json!({ "instance_id": "inst-1", "base_url": base_url, "proxy_url": "direct" }),
                Some(&src3),
            )
            .unwrap();
        let sid3 = s3["session_id"].as_str().unwrap().to_owned();
        let r3 = store
            .complete_callback(
                &json!({ "session_id": sid3, "code": "code_u1_refresh", "state": sid3 }),
                Some(&src3),
            )
            .await
            .unwrap();
        assert_eq!(r3.data["merge_action"], "refresh_primary");
        assert_eq!(r3.data["persist_extra"]["access_token"], "hdt_u1_v2");
        assert!(r3.data["persist_extra"].get("accounts").is_none());
        assert_eq!(
            r3.data["persist_extra"]["oauth_account_label"],
            "大号 (#1001) 等 3 个账号"
        );

        // 4) 3 账号实例下重新授权已存在的附加号（二号 #2002）：原地替换二号行，不产生重复，不动主号
        let s4 = store
            .start_flow(
                &json!({ "instance_id": "inst-1", "base_url": base_url, "proxy_url": "direct" }),
                Some(&src3),
            )
            .unwrap();
        let sid4 = s4["session_id"].as_str().unwrap().to_owned();
        let r4 = store
            .complete_callback(
                &json!({ "session_id": sid4, "code": "code_u2_refresh", "state": sid4 }),
                Some(&src3),
            )
            .await
            .unwrap();
        assert_eq!(r4.data["merge_action"], "refresh_extra");
        assert_eq!(r4.data["account_count"], 3);
        assert!(r4.data["persist_extra"].get("access_token").is_none());
        assert_eq!(
            r4.data["persist_extra"]["accounts"],
            "二号 (#2002):hdt_u2_v2\n三号 (#3003):hdt_u3_v1"
        );
    }

    #[tokio::test]
    async fn zero_accounts_add_and_remove_account_and_all_failed_account_info() {
        let app = Router::new()
            .route(
                "/api/openapi/oauth/token",
                post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                    assert!(headers.get("x-hdhaven-app-key").is_none());
                    let code = body["code"].as_str().unwrap_or("");
                    let (tok, num) = match code {
                        "hdc_one" => ("hdt_one", 101),
                        "hdc_two" => ("hdt_two", 202),
                        _ => ("hdt_unknown", 0),
                    };
                    Json(json!({
                        "access_token": tok,
                        "token_type": "Bearer",
                        "scope": "account:read checkin:write resources:read resources:unlock",
                        "user_number": num
                    }))
                }),
            )
            .route(
                "/api/openapi/v1/me",
                get(|headers: HeaderMap| async move {
                    assert!(headers.get("x-hdhaven-app-key").is_none());
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    match auth {
                        "Bearer hdt_one" => (
                            StatusCode::OK,
                            Json(json!({
                                "data": {
                                    "user_number": 101,
                                    "nickname": "一号",
                                    "points": 50,
                                    "is_member": false,
                                    "checkin_today": true
                                }
                            })),
                        ),
                        "Bearer hdt_two" => (
                            StatusCode::OK,
                            Json(json!({
                                "data": {
                                    "user_number": 202,
                                    "nickname": "二号",
                                    "points": 88,
                                    "is_member": true,
                                    "checkin_today": false
                                }
                            })),
                        ),
                        "Bearer hdt_bad_app" => (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({ "error": { "code": "INVALID_APP_CREDENTIAL", "message": "应用凭证无效" } })),
                        ),
                        _ => (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({ "error": { "code": "UNAUTHORIZED", "message": "Token 已失效" } })),
                        ),
                    }
                }),
            );
        let relay_url = spawn_mock_server(app).await;

        // 1) 零账号可正常构造，且 account_info 返回 ok=true + 空数组（走借用中转）
        let empty_src = HdhavenSource::from_config(HdhavenConfig {
            id: "hd-empty".into(),
            base_url: HDHAVEN_DEFAULT_BASE_URL.into(),
            relay_url: relay_url.clone(),
            client_id: String::new(),
            app_key: String::new(),
            use_borrowed_app: true,
            access_token: String::new(),
            oauth_account_label: String::new(),
            accounts_raw: String::new(),
            max_unlock_points: 0,
            proxy_url: Some("direct".into()),
            insecure_tls: false,
            timeout_sec: 15,
        })
        .unwrap()
        .with_min_gap(Duration::from_millis(1));
        assert_eq!(empty_src.account_count(), 0);
        let info0 = empty_src
            .execute_action("account_info", &json!({}))
            .await
            .unwrap();
        assert!(info0.ok);
        assert_eq!(info0.data["using_relay"], true);
        assert_eq!(info0.data["using_borrowed_app"], true);
        assert_eq!(info0.data["api_base_url"], relay_url);
        assert_eq!(info0.data["account_count"], 0);
        assert_eq!(info0.data["accounts"].as_array().unwrap().len(), 0);

        // 2) 通过 OAuth 回调链接添加第 1 个号
        let add1 = empty_src
            .execute_action(
                "add_account",
                &json!({ "callback_url": "http://localhost/hdhaven/callback?code=hdc_one" }),
            )
            .await
            .unwrap();
        assert!(add1.ok);
        assert_eq!(add1.data["action_kind"], "set_primary");
        assert_eq!(
            add1.data["config_patch"]["extra"]["access_token"],
            "hdt_one"
        );

        // 3) 已有 1 号时再添加第 2 个号（直填 Token）
        let src1 = HdhavenSource::from_config(HdhavenConfig {
            id: "hd-1".into(),
            base_url: HDHAVEN_DEFAULT_BASE_URL.into(),
            relay_url: relay_url.clone(),
            client_id: String::new(),
            app_key: String::new(),
            use_borrowed_app: true,
            access_token: "hdt_one".into(),
            oauth_account_label: "一号 (#101)".into(),
            accounts_raw: String::new(),
            max_unlock_points: 0,
            proxy_url: Some("direct".into()),
            insecure_tls: false,
            timeout_sec: 15,
        })
        .unwrap()
        .with_min_gap(Duration::from_millis(1));
        let add2 = src1
            .execute_action("add_account", &json!({ "access_token": "hdt_two" }))
            .await
            .unwrap();
        assert!(add2.ok);
        assert_eq!(add2.data["action_kind"], "append_extra");
        assert_eq!(add2.data["total_accounts"], 2);
        assert_eq!(
            add2.data["config_patch"]["extra"]["accounts"],
            "二号 (#202):hdt_two"
        );

        // 4) 2 账号实例移除主号（index=0）：剩余 2 号自动升为主号且清空 accounts
        let src2 = HdhavenSource::from_config(HdhavenConfig {
            id: "hd-2".into(),
            base_url: HDHAVEN_DEFAULT_BASE_URL.into(),
            relay_url: relay_url.clone(),
            client_id: String::new(),
            app_key: String::new(),
            use_borrowed_app: true,
            access_token: "hdt_one".into(),
            oauth_account_label: "一号 (#101) 等 2 个账号".into(),
            accounts_raw: "二号 (#202):hdt_two".into(),
            max_unlock_points: 0,
            proxy_url: Some("direct".into()),
            insecure_tls: false,
            timeout_sec: 15,
        })
        .unwrap()
        .with_min_gap(Duration::from_millis(1));
        let rm1 = src2
            .execute_action("remove_account", &json!({ "account_index": 0 }))
            .await
            .unwrap();
        assert!(rm1.ok);
        assert_eq!(rm1.data["remaining_count"], 1);
        assert_eq!(rm1.data["config_patch"]["extra"]["access_token"], "hdt_two");
        assert_eq!(rm1.data["config_patch"]["extra"]["accounts"], "__CLEAR__");

        // 5) 全号失效时 account_info 依然返回 ok=true 并携带失败卡片，且 INVALID_APP_CREDENTIAL 给出指引
        let dead_src = HdhavenSource::from_config(HdhavenConfig {
            id: "hd-dead".into(),
            base_url: HDHAVEN_DEFAULT_BASE_URL.into(),
            relay_url,
            client_id: String::new(),
            app_key: String::new(),
            use_borrowed_app: true,
            access_token: "hdt_expired".into(),
            oauth_account_label: "失效号".into(),
            accounts_raw: "凭证失效号:hdt_bad_app".into(),
            max_unlock_points: 0,
            proxy_url: Some("direct".into()),
            insecure_tls: false,
            timeout_sec: 15,
        })
        .unwrap()
        .with_min_gap(Duration::from_millis(1));
        let dead_info = dead_src
            .execute_action("account_info", &json!({}))
            .await
            .unwrap();
        assert!(dead_info.ok);
        assert_eq!(dead_info.data["account_count"], 2);
        assert_eq!(dead_info.data["available_account_count"], 0);
        assert_eq!(dead_info.data["accounts"][0]["ok"], false);
        assert_eq!(dead_info.data["accounts"][1]["ok"], false);
        let cred_err = dead_info.data["accounts"][1]["error"]
            .as_str()
            .unwrap_or("");
        assert!(
            cred_err.contains("INVALID_APP_CREDENTIAL") && cred_err.contains("app_key"),
            "unexpected INVALID_APP_CREDENTIAL error: {cred_err}"
        );
    }
}
