//! 栖影 HDHaven 官方 OPENAPI 资源源实现。
//!
//! 鉴权方式（双头）：
//! - `Authorization: Bearer hdt_…`（用户 OAuth 授权 Token）
//! - `X-HDHaven-App-Key: hda_…`（应用凭证；留空时默认回落内置第三方借用应用身份）

use std::collections::HashSet;
use std::time::{Duration, Instant};

use async_trait::async_trait;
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
        serde_json::from_value::<T>(data_val).map_err(|e| HexError::Upstream {
            code: 502,
            message: format!("解析栖影 data 失败: {e}"),
        })
    }
}

#[derive(Debug, Default, Deserialize)]
struct HdhavenApiError {
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    retry_after: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct ApiEnvelope {
    #[serde(default)]
    #[allow(dead_code)]
    success: bool,
    #[serde(default)]
    data: Option<Value>,
}

#[derive(Debug, Default, Deserialize)]
struct HdhavenResource {
    #[serde(default)]
    slug: String,
    #[serde(default)]
    tmdb_id: Value,
    #[serde(default)]
    media_type: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    media_title: String,
    #[serde(default)]
    media_year: Value,
    #[serde(default)]
    pan_type: String,
    #[serde(default)]
    share_size: String,
    #[serde(default)]
    episode_range: String,
    #[serde(default)]
    version_tags: Vec<String>,
    #[serde(default)]
    video_resolution: Vec<String>,
    #[serde(default)]
    source: Vec<String>,
    #[serde(default)]
    subtitle_language: Vec<String>,
    #[serde(default)]
    unlock_points: i32,
    #[serde(default)]
    is_unlocked: bool,
}

#[derive(Debug, Default, Deserialize)]
struct HdhavenMe {
    #[serde(default)]
    user_number: i64,
    #[serde(default)]
    nickname: String,
    #[serde(default)]
    points: i64,
    #[serde(default)]
    is_member: bool,
    #[serde(default)]
    checkin_today: bool,
    #[serde(default)]
    daily_quota: Option<Value>,
}

#[derive(Debug, Default, Deserialize)]
struct HdhavenUnlockResponse {
    #[serde(default)]
    url: String,
    #[serde(default)]
    access_code: String,
    #[serde(default)]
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
            .map(|(payload, _)| payload)
    }

    async fn unlock_with_max_points(
        &self,
        external_id: &str,
        max_points: i32,
    ) -> Result<(SourcePayload, Option<i64>)> {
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
        Ok((payload, unlock.points_left))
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
                let (payload, points_left) = self.unlock_with_max_points(slug, max_points).await?;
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
}
