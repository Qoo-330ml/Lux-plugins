//! 栖影 HDHaven 官方 OPENAPI 资源源实现。
//!
//! 鉴权方式（双头）：
//! - `Authorization: Bearer hdt_…`（用户 OAuth 授权 Token）
//! - `X-HDHaven-App-Key: hda_…`（应用凭证；留空时默认回落内置第三方借用应用身份）

use std::collections::HashSet;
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
use hexgate_vfs_sdk::{extra_bool, extra_str, extra_u64};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use url::Url;
use uuid::Uuid;

pub const HDHAVEN_PLUGIN_ID: &str = "hdhaven";
pub const HDHAVEN_DEFAULT_BASE_URL: &str = "https://hdhaven.com";
pub const HDHAVEN_DEFAULT_REDIRECT_URI: &str = "http://localhost/hdhaven/callback";
pub const HDHAVEN_DEFAULT_SCOPE: &str =
    "account:read checkin:write resources:read resources:unlock";

/// 内置借用的已过审应用身份（TTD 栖影插件公开 release 中的应用凭证）。
/// 用户填写了自己的 `client_id` / `app_key` 时优先使用用户自己的凭证；
/// 也可通过 `use_borrowed_app = false` 关闭回落。
pub const HDHAVEN_BORROWED_CLIENT_ID: &str = "aeb13342-38f4-447d-aa45-6fad0fc45a21";
pub const HDHAVEN_BORROWED_APP_KEY: &str =
    "hda_c1c8ea3ac047f764321213709e827b75ec74feb12a1af12ed63652557b7f4e21";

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
    pub client_id: String,
    pub app_key: String,
    pub use_borrowed_app: bool,
    pub access_token: String,
    pub max_unlock_points: i32,
    pub proxy_url: Option<String>,
    pub insecure_tls: bool,
    pub timeout_sec: u64,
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

        let use_borrowed_app = extra_bool(cfg, "use_borrowed_app", true);
        let max_unlock_points = extra_u64(cfg, "max_unlock_points", 0).min(i32::MAX as u64) as i32;
        let timeout_sec = extra_u64(cfg, "timeout_sec", DEFAULT_TIMEOUT_SEC).max(5);
        let insecure_tls = cfg.insecure_tls || extra_bool(cfg, "insecure_tls", false);

        Self {
            id: id.to_owned(),
            base_url,
            client_id,
            app_key,
            use_borrowed_app,
            access_token,
            max_unlock_points,
            proxy_url,
            insecure_tls,
            timeout_sec,
        }
    }

    pub fn effective_client_id(&self) -> String {
        resolve_effective_client_id(&self.client_id, self.use_borrowed_app)
    }

    pub fn effective_app_key(&self) -> String {
        resolve_effective_app_key(&self.app_key, self.use_borrowed_app)
    }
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

pub fn resolve_effective_app_key(own: &str, use_borrowed: bool) -> String {
    let trimmed = own.trim();
    if !trimmed.is_empty() {
        trimmed.to_owned()
    } else if use_borrowed {
        HDHAVEN_BORROWED_APP_KEY.to_owned()
    } else {
        String::new()
    }
}

#[derive(Debug, Default)]
struct ThrottleState {
    last_req_at: Option<Instant>,
    cooldown_until: Option<Instant>,
}

pub struct HdhavenClient {
    base_url: String,
    app_key: String,
    access_token: String,
    http: reqwest::Client,
    min_gap: Duration,
    throttle: Mutex<ThrottleState>,
}

impl HdhavenClient {
    pub fn new(
        base_url: &str,
        app_key: &str,
        access_token: &str,
        proxy_url: Option<&str>,
        insecure_tls: bool,
        timeout_sec: u64,
    ) -> Result<Self> {
        let base_url = normalize_base_url(base_url)?;
        let http = build_http_client(timeout_sec, proxy_url, insecure_tls)?;
        Ok(Self {
            base_url,
            app_key: app_key.trim().to_owned(),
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

    async fn throttle(&self) {
        loop {
            let wait = {
                let mut st = self.throttle.lock().await;
                let now = Instant::now();
                let mut need = Duration::ZERO;
                if let Some(until) = st.cooldown_until {
                    if now < until {
                        need = until.saturating_duration_since(now);
                    } else {
                        st.cooldown_until = None;
                    }
                }
                if need.is_zero()
                    && !self.min_gap.is_zero()
                    && let Some(last) = st.last_req_at
                {
                    let elapsed = now.saturating_duration_since(last);
                    if elapsed < self.min_gap {
                        need = self.min_gap - elapsed;
                    }
                }
                if need.is_zero() {
                    st.last_req_at = Some(now);
                    return;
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
        if self.app_key.is_empty() {
            return Err(HexError::InvalidInput(
                "未配置栖影应用凭证 X-HDHaven-App-Key（hda_）".into(),
            ));
        }
        if self.access_token.is_empty() {
            return Err(HexError::Auth(
                "尚未完成栖影 OAuth 授权（缺少 hdt_ Token）".into(),
            ));
        }

        self.throttle().await;

        let mut url = Url::parse(&format!("{}{}{}", self.base_url, API_PATH_PREFIX, path))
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
            .header("X-HDHaven-App-Key", &self.app_key)
            .header("Accept", "application/json");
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
            let api_err = serde_json::from_slice::<HdhavenApiError>(&raw).unwrap_or_default();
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
            let api_err = serde_json::from_slice::<HdhavenApiError>(&raw).unwrap_or_default();
            let detail = if !api_err.code.is_empty() {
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

pub struct HdhavenSource {
    id: String,
    base_url: String,
    client_id: String,
    app_key: String,
    max_unlock_points: i32,
    proxy_url: Option<String>,
    insecure_tls: bool,
    timeout_sec: u64,
    client: HdhavenClient,
}

impl HdhavenSource {
    pub fn from_config(cfg: HdhavenConfig) -> Result<Self> {
        let app_key = cfg.effective_app_key();
        if app_key.is_empty() {
            return Err(HexError::InvalidInput(
                "缺少栖影应用凭证（app_key / hda_），且已关闭内置借用应用回落".into(),
            ));
        }
        if cfg.access_token.trim().is_empty() {
            return Err(HexError::InvalidInput(
                "缺少栖影用户授权 Token（hdt_），请先通过 oauth_authorize_url / oauth_exchange_code 动作完成 OAuth 授权".into(),
            ));
        }

        let base_url = normalize_base_url(&cfg.base_url)?;
        let client_id = cfg.effective_client_id();
        let client = HdhavenClient::new(
            &base_url,
            &app_key,
            &cfg.access_token,
            cfg.proxy_url.as_deref(),
            cfg.insecure_tls,
            cfg.timeout_sec,
        )?;

        Ok(Self {
            id: cfg.id,
            base_url,
            client_id,
            app_key,
            max_unlock_points: cfg.max_unlock_points.max(0),
            proxy_url: cfg.proxy_url,
            insecure_tls: cfg.insecure_tls,
            timeout_sec: cfg.timeout_sec,
            client,
        })
    }

    pub fn from_plugin_instance(
        id: &str,
        cfg: &PluginInstanceConfig,
        proxy_url: Option<String>,
    ) -> Result<Self> {
        Self::from_config(HdhavenConfig::from_plugin_instance(id, cfg, proxy_url))
    }

    pub fn app_key(&self) -> &str {
        &self.app_key
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    #[cfg(test)]
    fn with_min_gap(mut self, gap: Duration) -> Self {
        self.client = self.client.with_min_gap(gap);
        self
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

        let data: Vec<HdhavenResource> = self
            .client
            .do_json(reqwest::Method::GET, "/resources", &params, None)
            .await?;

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
        let res: HdhavenResource = self
            .client
            .do_json(reqwest::Method::GET, &path, &[], None)
            .await?;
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
        self.unlock_with_max_points(external_id, max_points)
            .await
            .map(|(payload, _, _)| payload)
    }

    async fn unlock_with_max_points(
        &self,
        external_id: &str,
        max_points: i32,
    ) -> Result<(SourcePayload, Option<i64>, Vec<String>)> {
        let slug = resolve_slug(external_id, "")?;
        let path = build_resource_path(&slug, Some("unlock"))?;
        let body = json!({ "max_points": max_points.max(0) });
        let unlock: HdhavenUnlockResponse = self
            .client
            .do_json(reqwest::Method::POST, &path, &[], Some(&body))
            .await?;

        let lines = split_non_empty_lines(&unlock.url);
        let first = lines.first().cloned().unwrap_or_default();
        if first.is_empty() {
            return Err(HexError::Upstream {
                code: 502,
                message: "栖影解锁成功但未返回分享地址".into(),
            });
        }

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
        Ok((payload, unlock.points_left, lines))
    }

    pub async fn execute_action(
        &self,
        action: &str,
        params: &Value,
    ) -> Result<SourceActionResponse> {
        match action.trim().to_ascii_lowercase().as_str() {
            "account_info" | "account_status" => {
                let me: HdhavenMe = self
                    .client
                    .do_json(reqwest::Method::GET, "/me", &[], None)
                    .await?;
                let using_borrowed_app = self.app_key == HDHAVEN_BORROWED_APP_KEY;
                Ok(SourceActionResponse {
                    ok: true,
                    message: format!(
                        "用户 #{} {}，积分 {}，今日签到：{}",
                        me.user_number,
                        me.nickname,
                        me.points,
                        if me.checkin_today {
                            "已签到"
                        } else {
                            "未签到"
                        }
                    ),
                    data: json!({
                        "user_number": me.user_number,
                        "nickname": me.nickname,
                        "points": me.points,
                        "is_member": me.is_member,
                        "checkin_today": me.checkin_today,
                        "daily_quota": me.daily_quota,
                        "level": me.level,
                        "level_name": me.level_name,
                        "member_type": me.member_type,
                        "member_expires_at": me.member_expires_at,
                        "max_unlock_points": self.max_unlock_points,
                        "using_borrowed_app": using_borrowed_app,
                        "base_url": self.base_url,
                    }),
                })
            }
            "checkin" | "daily_signin" => {
                let data: Value = self
                    .client
                    .do_json(reqwest::Method::POST, "/checkin", &[], Some(&json!({})))
                    .await?;
                Ok(SourceActionResponse {
                    ok: true,
                    message: "栖影每日签到完成".into(),
                    data,
                })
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
                    .client
                    .do_json_with_meta(reqwest::Method::GET, "/resources", &query_params, None)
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
                let res: HdhavenResource = self
                    .client
                    .do_json(reqwest::Method::GET, &path, &[], None)
                    .await?;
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
                let (payload, points_left, urls) =
                    self.unlock_with_max_points(slug, max_points).await?;
                Ok(SourceActionResponse {
                    ok: true,
                    message: if payload.already_unlocked {
                        "资源已解锁，返回已有分享链接".into()
                    } else {
                        "资源解锁成功".into()
                    },
                    data: json!({
                        "slug": slug,
                        "url": payload.url,
                        "urls": urls,
                        "receive_code": payload.receive_code,
                        "kind": payload.kind,
                        "already_unlocked": payload.already_unlocked,
                        "cost_points": payload.cost_points,
                        "points_left": points_left,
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
                    obj.entry("app_key".to_owned())
                        .or_insert_with(|| json!(self.app_key));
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
        let mut checks = Vec::new();
        match self
            .client
            .do_json::<HdhavenMe>(reqwest::Method::GET, "/me", &[], None)
            .await
        {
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
                    message: format!("is_member={}，今日签到={}", me.is_member, me.checkin_today),
                });
                Ok(SourceDiagnoseResult {
                    ok: true,
                    latency_ms: start.elapsed().as_millis() as i64,
                    message: "栖影连接正常".into(),
                    sample_count: 1,
                    checks,
                })
            }
            Err(err) => {
                checks.push(DiagnoseCheck {
                    name: "授权校验 GET /me".into(),
                    ok: false,
                    message: err.to_string(),
                });
                Ok(SourceDiagnoseResult {
                    ok: false,
                    latency_ms: start.elapsed().as_millis() as i64,
                    message: format!("栖影授权校验失败: {err}"),
                    sample_count: 0,
                    checks,
                })
            }
        }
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
    let app_key = resolve_effective_app_key(
        params.get("app_key").and_then(Value::as_str).unwrap_or(""),
        use_borrowed,
    );
    if app_key.is_empty() {
        return Err(HexError::InvalidInput(
            "缺少应用凭证 app_key（hda_），无法换取 Token".into(),
        ));
    }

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
        &base_url,
        &app_key,
        &code,
        &redirect_uri,
        code_verifier,
        proxy_url,
        insecure_tls,
        timeout_sec,
    )
    .await?;

    let has_unlock = tok
        .scope
        .split_whitespace()
        .any(|s| s == "resources:unlock");
    let message = if has_unlock {
        format!(
            "栖影授权成功（用户 #{}），请将 access_token 填入实例配置并保存。",
            tok.user_number
        )
    } else {
        format!(
            "栖影授权成功（用户 #{}），但当前权限不含 resources:unlock（无法解锁分享链接），建议重新授权并在授权页手动勾选「解锁资源」。",
            tok.user_number
        )
    };

    Ok(SourceActionResponse {
        ok: true,
        message,
        data: json!({
            "access_token": tok.access_token,
            "token_type": tok.token_type,
            "scope": tok.scope,
            "user_number": tok.user_number,
            "has_unlock_scope": has_unlock,
        }),
    })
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
    base_url: String,
    app_key: String,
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
            .unwrap_or(true);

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
            .or_else(|| {
                fallback
                    .map(|s| s.app_key.as_str())
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or("");
        let app_key = resolve_effective_app_key(own_app_key, use_borrowed);
        if app_key.is_empty() {
            return Err(HexError::InvalidInput(
                "缺少应用凭证 app_key（hda_），无法发起 OAuth 授权".into(),
            ));
        }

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
                base_url,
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

    pub async fn complete_callback(&self, params: &Value) -> Result<SourceActionResponse> {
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

        let base_url = if let Some(ref sess) = existing_session {
            sess.base_url.clone()
        } else {
            normalize_base_url(
                params
                    .get("base_url")
                    .and_then(Value::as_str)
                    .unwrap_or(HDHAVEN_DEFAULT_BASE_URL),
            )?
        };

        let use_borrowed = params
            .get("use_borrowed_app")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let app_key = if let Some(ref sess) = existing_session {
            sess.app_key.clone()
        } else {
            resolve_effective_app_key(
                params.get("app_key").and_then(Value::as_str).unwrap_or(""),
                use_borrowed,
            )
        };
        if app_key.is_empty() {
            return Err(HexError::InvalidInput(
                "缺少应用凭证 app_key（hda_），无法换取 Token".into(),
            ));
        }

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
            &base_url,
            &app_key,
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
            &base_url,
            &app_key,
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
        let message = if has_unlock {
            format!("栖影授权成功（{account_label}），凭据已自动填入。")
        } else {
            format!(
                "栖影授权成功（{account_label}），但未包含「解锁资源」权限（resources:unlock），无法解锁分享链接；建议重新授权并在栖影网页手动勾选「解锁资源」。"
            )
        };

        let data = json!({
            "access_token": tok.access_token,
            "oauth_account_label": account_label,
            "account": account_label,
            "nickname": nickname,
            "user_number": user_number,
            "token_type": tok.token_type,
            "scope": tok.scope,
            "has_unlock_scope": has_unlock,
            "instance_id": instance_id,
            "persist_extra": {
                "access_token": tok.access_token,
                "oauth_account_label": account_label,
            }
        });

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
    base_url: &str,
    app_key: &str,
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

    let url = format!("{base_url}{OAUTH_TOKEN_EXCHANGE_PATH}");
    let resp = http
        .post(&url)
        .header("Accept", "application/json")
        .header("X-HDHaven-App-Key", app_key)
        .json(&payload)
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
        .user_agent(format!(
            "Hexgate-hdhaven-source/{}",
            env!("CARGO_PKG_VERSION")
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
            client_id: "cid_test".into(),
            app_key: "hda_test".into(),
            use_borrowed_app: true,
            access_token: "hdt_test".into(),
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
        let mut cfg = PluginInstanceConfig::default();
        cfg.password = "hdt_user".into();
        let src = HdhavenSource::from_plugin_instance("h1", &cfg, None).unwrap();
        assert_eq!(src.app_key(), HDHAVEN_BORROWED_APP_KEY);
        assert_eq!(src.client_id(), HDHAVEN_BORROWED_CLIENT_ID);

        // 填写自有 app_key 时优先用自己的
        cfg.token = "hda_own".into();
        let own = HdhavenSource::from_plugin_instance("h2", &cfg, None).unwrap();
        assert_eq!(own.app_key(), "hda_own");

        // 显式禁用借用且未填 app_key 时报错
        let err = HdhavenSource::from_config(HdhavenConfig {
            id: "h3".into(),
            base_url: HDHAVEN_DEFAULT_BASE_URL.into(),
            client_id: String::new(),
            app_key: String::new(),
            use_borrowed_app: false,
            access_token: "hdt_user".into(),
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
        assert!(auth_url.contains(HDHAVEN_BORROWED_CLIENT_ID));
        assert!(auth_url.contains("resources%3Aunlock"));

        let app = Router::new().route(
            "/api/openapi/oauth/token",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(
                    headers.get("x-hdhaven-app-key").unwrap(),
                    HDHAVEN_BORROWED_APP_KEY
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
            }),
        );
        let base_url = spawn_mock_server(app).await;
        let res = exchange_oauth_code_action(&json!({
            "base_url": base_url,
            "callback_url": "http://localhost/hdhaven/callback?code=hdc_abc&state=xyz",
            "proxy_url": "direct"
        }))
        .await
        .unwrap();
        assert!(res.ok);
        assert_eq!(res.data["access_token"], "hdt_new_token");
        assert_eq!(res.data["user_number"], 11135);
        assert_eq!(res.data["has_unlock_scope"], true);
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
                    assert_eq!(
                        headers.get("x-hdhaven-app-key").unwrap(),
                        HDHAVEN_BORROWED_APP_KEY
                    );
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
        let base_url = spawn_mock_server(app).await;
        let store = HdhavenOAuthStore::new();

        // 1. Automatic callback flow (relative callback_url from Lux server)
        let started = store
            .start_flow(
                &json!({
                    "instance_id": "hdhaven-1",
                    "callback_origin": "https://lux.example.com",
                    "base_url": base_url,
                    "proxy_url": "direct"
                }),
                None,
            )
            .unwrap();
        let sid = started["session_id"].as_str().unwrap().to_owned();
        assert!(sid.starts_with("hdh_"));
        assert_eq!(started["status"], "pending");
        let auth_url = started["auth_url"].as_str().unwrap();
        assert!(auth_url.contains(HDHAVEN_BORROWED_CLIENT_ID));
        assert!(auth_url.contains("api%2Fplugins%2Fhdhaven%2Foauth%2Fcallback%2F"));
        assert_eq!(store.poll_flow(&sid)["status"], "pending");

        let cb_res = store
            .complete_callback(&json!({
                "session_id": sid,
                "code": "hdc_auto",
                "state": sid,
                "callback_url": format!("/api/plugins/hdhaven/oauth/callback/{sid}?code=hdc_auto&state={sid}")
            }))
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
            .complete_callback(&json!({ "session_id": sid, "code": "hdc_auto" }))
            .await
            .unwrap();
        assert_eq!(repeated.data["access_token"], "hdt_for_hdc_auto");

        // 2. Manual callback paste flow (only session_id + full callback_url)
        let started2 = store
            .start_flow(
                &json!({
                    "callback_origin": "https://lux.example.com",
                    "base_url": base_url,
                    "proxy_url": "direct"
                }),
                None,
            )
            .unwrap();
        let sid2 = started2["session_id"].as_str().unwrap().to_owned();
        let manual_res = store
            .complete_callback(&json!({
                "session_id": sid2,
                "callback_url": format!("https://lux.example.com/api/plugins/hdhaven/oauth/callback/{sid2}?code=hdc_manual&state={sid2}")
            }))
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
                    "base_url": base_url,
                    "proxy_url": "direct"
                }),
                None,
            )
            .unwrap();
        let sid3 = started3["session_id"].as_str().unwrap().to_owned();
        let err = store
            .complete_callback(&json!({
                "session_id": sid3,
                "error": "access_denied",
                "error_description": "user cancelled"
            }))
            .await;
        assert!(err.is_err());
        assert_eq!(store.poll_flow(&sid3)["status"], "failed");
        assert_eq!(store.poll_flow("hdh_nonexistent")["status"], "expired");
    }
}
