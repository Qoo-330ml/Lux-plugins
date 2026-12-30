//! Managed wrapper around `hexgate_sources::dian115::Dian115Source` that adds:
//! - Zero-account initialization (so users can create an instance without permanent
//!   email/password boxes in the settings drawer, then add accounts via popup login).
//! - Popup-driven `add_account` (verifies credentials or `portal_token` live against
//!   Dian115, merges/refreshes in-place, and emits a `config_patch` storing all accounts
//!   in `extra.accounts` while clearing legacy top-level `username`/`password`/`token`).
//! - `remove_account` (removes by `account_index` or `account_key`, clears cached auth
//!   token, and emits a `config_patch`).
//! - Resilient `entitlements` (always returns `ok: true` with per-card `index`,
//!   `last_checkin_date`, and `checked_in_today` so failed/expired accounts stay visible
//!   as cards with Re-login & Remove buttons).

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use hexgate_core::config::PluginInstanceConfig;
use hexgate_core::{HexError, Result};
use hexgate_sources::dian115::{
    DEFAULT_DIAN115_BASE_URL, Dian115AccountSpec, Dian115Client, Dian115Config, Dian115Source,
    Dian115StateStore, TurnstileSolverClient, extract_portal_token, parse_extra_account_lines,
};
use hexgate_sources::{
    DiagnoseCheck, ResourceSource, SearchQuery, SourceActionResponse, SourceDiagnoseResult,
    SourceItemsResponse, SourcePayload,
};
use hexgate_subscription::CandidateInput;
use serde_json::{Value, json};

const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

/// Deduplication key matching `hexgate_sources::dian115::account_dedup_key`.
fn account_dedup_key(email: &str, token: &str) -> String {
    let e = email.trim().to_ascii_lowercase();
    if !e.is_empty() {
        return format!("email:{e}");
    }
    format!("token:{}", extract_portal_token(token))
}

/// Extract ordered, deduplicated account specs from `Dian115Config`
/// (matching `Dian115Source::from_config` ordering).
fn collect_account_specs(cfg: &Dian115Config) -> Result<Vec<Dian115AccountSpec>> {
    let mut specs = Vec::new();
    let mut seen = HashSet::new();
    if !cfg.token.trim().is_empty()
        || (!cfg.email.trim().is_empty() && !cfg.password.trim().is_empty())
    {
        let cleaned_tok = extract_portal_token(&cfg.token);
        let dedup = account_dedup_key(&cfg.email, &cleaned_tok);
        seen.insert(dedup);
        specs.push(Dian115AccountSpec {
            email: cfg.email.trim().to_owned(),
            password: cfg.password.clone(),
            token: cleaned_tok,
        });
    }
    for s in &cfg.accounts {
        let cleaned_tok = extract_portal_token(&s.token);
        let dedup = account_dedup_key(&s.email, &cleaned_tok);
        if seen.insert(dedup) {
            specs.push(Dian115AccountSpec {
                email: s.email.trim().to_owned(),
                password: s.password.clone(),
                token: cleaned_tok,
            });
        }
    }
    if !cfg.accounts_text.trim().is_empty() {
        for s in parse_extra_account_lines(&cfg.accounts_text)? {
            let cleaned_tok = extract_portal_token(&s.token);
            let dedup = account_dedup_key(&s.email, &cleaned_tok);
            if seen.insert(dedup) {
                specs.push(Dian115AccountSpec {
                    email: s.email.trim().to_owned(),
                    password: s.password.clone(),
                    token: cleaned_tok,
                });
            }
        }
    }
    Ok(specs)
}

fn sanitize_line_part(raw: &str) -> String {
    raw.replace(['\r', '\n', '|', '｜'], "").trim().to_owned()
}

/// Format a single `Dian115AccountSpec` into a line compatible with `parse_extra_account_lines`.
fn format_account_line(spec: &Dian115AccountSpec) -> String {
    let email = sanitize_line_part(&spec.email);
    let password = sanitize_line_part(&spec.password);
    let token = sanitize_line_part(&extract_portal_token(&spec.token));
    if !token.is_empty() {
        format!("{email}|{password}|{token}")
    } else {
        format!("{email}|{password}")
    }
}

/// Build a host `save_config` patch storing ALL accounts in `extra.accounts` (which is a
/// protected secret key preserved across settings drawer saves) and clearing legacy
/// top-level `username`/`password`/`token` + `extra.email`/`extra.password`/`extra.token`/
/// `extra.accounts_text`.
fn build_accounts_config_patch(specs: &[Dian115AccountSpec]) -> Value {
    let accounts_val = if specs.is_empty() {
        "__CLEAR__".to_owned()
    } else {
        specs
            .iter()
            .map(format_account_line)
            .collect::<Vec<_>>()
            .join("\n")
    };
    json!({
        "username": "",
        "password": "__CLEAR__",
        "token": "__CLEAR__",
        "extra": {
            "email": Value::Null,
            "password": "__CLEAR__",
            "token": "__CLEAR__",
            "accounts": accounts_val,
            "accounts_text": "__CLEAR__",
        }
    })
}

fn compute_account_key(spec: &Dian115AccountSpec, idx: usize) -> String {
    if !spec.email.trim().is_empty() {
        spec.email.trim().to_ascii_lowercase()
    } else if idx == 0 {
        "primary".into()
    } else {
        format!("account-{}", idx + 1)
    }
}

fn compute_account_label(spec: &Dian115AccountSpec, idx: usize) -> String {
    if !spec.email.trim().is_empty() {
        spec.email.trim().to_owned()
    } else if idx == 0 {
        "主账号".into()
    } else {
        format!("账号 {}", idx + 1)
    }
}

fn shanghai_date_key() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
        + 8 * 3600;
    // Howard Hinnant's civil-from-days algorithm (UTC+8, zero external crates).
    let z = secs.div_euclid(86_400) + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    format!("{year:04}-{m:02}-{d:02}")
}

fn param_str(params: &Value, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(v) = params.get(*k) {
            if let Some(s) = v.as_str() {
                let t = s.trim();
                if !t.is_empty() {
                    return Some(t.to_owned());
                }
            }
        }
    }
    None
}

fn param_usize(params: &Value, keys: &[&str]) -> Option<usize> {
    for k in keys {
        if let Some(v) = params.get(*k) {
            if let Some(n) = v.as_u64() {
                return Some(n as usize);
            }
            if let Some(s) = v.as_str()
                && let Ok(n) = s.trim().parse::<usize>()
            {
                return Some(n);
            }
        }
    }
    None
}

fn build_probe_http(
    proxy_url: &str,
    insecure_tls: bool,
    timeout_sec: u64,
) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_sec.clamp(5, 60)))
        .user_agent(DEFAULT_USER_AGENT)
        .danger_accept_invalid_certs(insecure_tls);
    let trimmed_proxy = proxy_url.trim();
    if !trimmed_proxy.is_empty() {
        let proxy = reqwest::Proxy::all(trimmed_proxy)
            .map_err(|e| HexError::InvalidInput(format!("颠影代理地址无效: {e}")))?;
        builder = builder.proxy(proxy);
    }
    builder
        .build()
        .map_err(|e| HexError::Network(format!("构建颠影 HTTP 客户端失败: {e}")))
}

pub struct ManagedDian115Source {
    id: String,
    cfg: Dian115Config,
    account_specs: Vec<Dian115AccountSpec>,
    store: Arc<Dian115StateStore>,
    inner: Option<Arc<Dian115Source>>,
}

impl ManagedDian115Source {
    pub fn from_plugin_instance(
        inst: &PluginInstanceConfig,
        system_proxy: Option<&str>,
        state_dir: Option<PathBuf>,
    ) -> Result<Self> {
        let mut cfg = Dian115Config::from_plugin_instance(inst, system_proxy, state_dir)?;
        if cfg.base_url.trim().is_empty() {
            cfg.base_url = DEFAULT_DIAN115_BASE_URL.to_owned();
        } else {
            cfg.base_url = cfg.base_url.trim().trim_end_matches('/').to_owned();
        }
        reqwest::Url::parse(&cfg.base_url)
            .map_err(|e| HexError::InvalidInput(format!("颠影站点地址无效: {e}")))?;

        let account_specs = collect_account_specs(&cfg)?;
        let store = Arc::new(Dian115StateStore::open(cfg.state_dir.as_deref(), &cfg.id));
        let inner = if account_specs.is_empty() {
            None
        } else {
            Some(Arc::new(Dian115Source::from_config(cfg.clone())?))
        };

        Ok(Self {
            id: cfg.id.clone(),
            cfg,
            account_specs,
            store,
            inner,
        })
    }

    pub fn account_count(&self) -> usize {
        self.account_specs.len()
    }

    fn require_inner(&self) -> Result<&Arc<Dian115Source>> {
        self.inner.as_ref().ok_or_else(|| {
            HexError::Auth(
                "尚未登录任何颠影账号，请在「颠影资源与权益」面板点击「+ 添加账号」登录".into(),
            )
        })
    }

    pub async fn fetch_payload(
        &self,
        external_id: &str,
        allow_paid_unlock: bool,
    ) -> Result<SourcePayload> {
        self.require_inner()?
            .fetch_payload(external_id, allow_paid_unlock)
            .await
    }

    fn empty_entitlements_response(&self) -> SourceActionResponse {
        SourceActionResponse {
            ok: true,
            message: "尚未登录任何颠影账号，请点击「+ 添加账号」登录".into(),
            data: json!({
                "account_count": 0,
                "available_account_count": 0,
                "total_points": 0,
                "total_unlock_remaining": 0,
                "total_unlock_limit": 0,
                "total_unlock_used": 0,
                "has_unlimited_unlock": false,
                "total_big_package_remaining": 0,
                "total_big_package_limit": 0,
                "total_big_package_used": 0,
                "has_unlimited_big_package": false,
                "daily_unlock_reserve": self.cfg.daily_unlock_reserve,
                "today_spent_points": self.store.today_spent(),
                "daily_point_budget": self.cfg.daily_point_budget,
                "cached_unlocked_count": self.store.unlocked_count(),
                "accounts": [],
            }),
        }
    }

    async fn handle_add_account(&self, params: &Value) -> Result<SourceActionResponse> {
        let raw_email = param_str(params, &["email", "username"]).unwrap_or_default();
        let raw_password = params
            .get("password")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let raw_token = param_str(params, &["token", "portal_token", "cookie"])
            .map(|t| extract_portal_token(&t))
            .unwrap_or_default();

        if raw_token.is_empty() && (raw_email.is_empty() || raw_password.is_empty()) {
            return Err(HexError::InvalidInput(
                "请填写颠影登录邮箱与密码（或在下方填入 portal_token Cookie 兜底）".into(),
            ));
        }

        let http = build_probe_http(&self.cfg.proxy_url, self.cfg.insecure_tls, 25)?;
        let solver = (!self.cfg.turnstile_solver_url.trim().is_empty()).then(|| {
            TurnstileSolverClient::new(
                &self.cfg.turnstile_solver_url,
                &self.cfg.turnstile_solver_key,
            )
        });
        let probe_store = Arc::new(Dian115StateStore::open(
            self.cfg.state_dir.as_deref(),
            &self.id,
        ));
        let probe_client = Dian115Client::new(
            self.cfg.base_url.clone(),
            raw_token.clone(),
            raw_email.clone(),
            raw_password.clone(),
            http,
            probe_store.clone(),
            solver,
            Duration::from_secs(self.cfg.turnstile_timeout_sec.clamp(15, 120)),
            Duration::ZERO,
            self.cfg.max_unlocks_per_min.max(1),
        );

        // Perform live verification before persisting.
        if raw_token.is_empty() {
            probe_client.relogin().await?;
        }
        let me = probe_client.get_me().await?;
        let ent_json = probe_client
            .get_entitlements(true)
            .await
            .ok()
            .map(|e| e.to_flat_json());

        let effective_email = if !raw_email.is_empty() {
            raw_email
        } else {
            me.user.email.trim().to_owned()
        };

        let new_spec = Dian115AccountSpec {
            email: effective_email.clone(),
            password: raw_password,
            token: raw_token,
        };
        let new_key = account_dedup_key(&new_spec.email, &new_spec.token);

        let mut merged = self.account_specs.clone();
        let existing_pos = merged.iter().position(|sp| {
            let dk = account_dedup_key(&sp.email, &sp.token);
            dk == new_key
                || (!effective_email.is_empty()
                    && !sp.email.trim().is_empty()
                    && sp.email.trim().eq_ignore_ascii_case(&effective_email))
        });

        let action_kind = if let Some(pos) = existing_pos {
            merged[pos] = new_spec;
            "refresh"
        } else if merged.is_empty() {
            merged.push(new_spec);
            "set_primary"
        } else {
            merged.push(new_spec);
            "append"
        };

        let config_patch = build_accounts_config_patch(&merged);
        let display_name = if !me.user.nickname.trim().is_empty() {
            me.user.nickname.trim().to_owned()
        } else if !effective_email.is_empty() {
            effective_email.clone()
        } else if !me.user.username.trim().is_empty() {
            me.user.username.trim().to_owned()
        } else {
            "颠影账号".to_owned()
        };

        let msg = match action_kind {
            "refresh" => format!(
                "已刷新颠影账号「{}」的登录凭证（当前共 {} 个账号）",
                display_name,
                merged.len()
            ),
            "append" => format!(
                "已添加颠影账号「{}」（当前共 {} 个账号）",
                display_name,
                merged.len()
            ),
            _ => format!("已登录颠影账号「{}」", display_name),
        };

        Ok(SourceActionResponse {
            ok: true,
            message: msg,
            data: json!({
                "config_patch": config_patch,
                "action_kind": action_kind,
                "total_accounts": merged.len(),
                "account": {
                    "email": effective_email,
                    "username": me.user.username,
                    "nickname": me.user.nickname,
                    "points": me.user.points,
                    "vip": me.user.vip,
                    "vip_until": me.user.vip_until,
                    "entitlements": ent_json,
                },
            }),
        })
    }

    fn handle_remove_account(&self, params: &Value) -> Result<SourceActionResponse> {
        let remove_idx = if let Some(idx) = param_usize(params, &["account_index", "index"]) {
            if idx >= self.account_specs.len() {
                return Err(HexError::InvalidInput(format!(
                    "指定的账号序号 #{idx} 超出范围（当前共 {} 个账号）",
                    self.account_specs.len()
                )));
            }
            idx
        } else if let Some(key) = param_str(params, &["account_key", "account", "email"]) {
            self.account_specs
                .iter()
                .enumerate()
                .position(|(idx, sp)| {
                    compute_account_key(sp, idx).eq_ignore_ascii_case(&key)
                        || (!sp.email.trim().is_empty()
                            && sp.email.trim().eq_ignore_ascii_case(&key))
                        || compute_account_label(sp, idx).eq_ignore_ascii_case(&key)
                })
                .ok_or_else(|| HexError::InvalidInput(format!("未找到要移除的颠影账号: {key}")))?
        } else {
            return Err(HexError::InvalidInput(
                "请提供要移除的账号序号 account_index 或标识 account_key".into(),
            ));
        };

        let removed_spec = &self.account_specs[remove_idx];
        let removed_label = compute_account_label(removed_spec, remove_idx);
        if !removed_spec.email.trim().is_empty() {
            self.store.clear_auth_token(&removed_spec.email);
        }

        let remaining: Vec<Dian115AccountSpec> = self
            .account_specs
            .iter()
            .enumerate()
            .filter_map(|(i, sp)| (i != remove_idx).then(|| sp.clone()))
            .collect();
        let remaining_count = remaining.len();
        let config_patch = build_accounts_config_patch(&remaining);

        let msg = if remaining_count == 0 {
            format!("已移除颠影账号「{removed_label}」，当前账号列表已清空")
        } else {
            format!("已移除颠影账号「{removed_label}」（剩余 {remaining_count} 个账号）")
        };

        Ok(SourceActionResponse {
            ok: true,
            message: msg,
            data: json!({
                "config_patch": config_patch,
                "removed_index": remove_idx,
                "removed_label": removed_label,
                "remaining_count": remaining_count,
            }),
        })
    }

    pub async fn execute_action(
        &self,
        action: &str,
        params: &Value,
    ) -> Result<SourceActionResponse> {
        let act = action.trim().to_ascii_lowercase();
        match act.as_str() {
            "add_account" => self.handle_add_account(params).await,
            "remove_account" => self.handle_remove_account(params),
            "clear_unlock_cache" => {
                if let Some(inner) = &self.inner {
                    inner.execute_action("clear_unlock_cache", params).await
                } else {
                    let cleared = self.store.clear_unlocked();
                    Ok(SourceActionResponse {
                        ok: true,
                        message: format!("已清理 {cleared} 条本地解锁缓存"),
                        data: json!({ "cleared": cleared }),
                    })
                }
            }
            "entitlements" => {
                let Some(inner) = &self.inner else {
                    return Ok(self.empty_entitlements_response());
                };
                let mut resp = inner.execute_action("entitlements", params).await?;
                let today = shanghai_date_key();
                if let Some(arr) = resp
                    .data
                    .as_object_mut()
                    .and_then(|o| o.get_mut("accounts"))
                    .and_then(Value::as_array_mut)
                {
                    for (idx, item) in arr.iter_mut().enumerate() {
                        if let Some(obj) = item.as_object_mut() {
                            obj.entry("index".to_owned()).or_insert_with(|| json!(idx));
                            let key = obj
                                .get("account_key")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let (last_date, last_msg) = self.store.get_checkin_state(&key);
                            obj.insert("last_checkin_date".into(), json!(last_date));
                            obj.insert("last_checkin_result".into(), json!(last_msg));
                            obj.insert("checked_in_today".into(), json!(last_date == today));
                        }
                    }
                    // Always return ok=true when we have account cards so failed/expired
                    // cards remain visible in the UI with Re-login & Remove buttons.
                    resp.ok = true;
                }
                Ok(resp)
            }
            "account_info" | "account_status" => {
                let Some(inner) = &self.inner else {
                    return Ok(self.empty_entitlements_response());
                };
                inner.execute_action("account_info", params).await
            }
            other => {
                let inner = self.require_inner()?;
                inner.execute_action(other, params).await
            }
        }
    }
}

#[async_trait]
impl ResourceSource for ManagedDian115Source {
    fn id(&self) -> &str {
        &self.id
    }

    fn kind(&self) -> &str {
        "dian115"
    }

    async fn search(&self, query: &SearchQuery) -> Result<Vec<CandidateInput>> {
        self.require_inner()?.search(query).await
    }

    async fn search_rich(&self, query: &SearchQuery) -> Result<SourceItemsResponse> {
        self.require_inner()?.search_rich(query).await
    }

    async fn diagnose(&self) -> Result<SourceDiagnoseResult> {
        if let Some(inner) = &self.inner {
            return inner.diagnose().await;
        }
        let start = Instant::now();
        Ok(SourceDiagnoseResult {
            ok: false,
            latency_ms: start.elapsed().as_millis() as i64,
            message: "尚未登录任何颠影账号".into(),
            sample_count: 0,
            checks: vec![DiagnoseCheck {
                name: "账号登录状态".into(),
                ok: false,
                message: "尚未登录任何颠影账号，请打开「颠影资源与权益」面板点击「+ 添加账号」登录"
                    .into(),
            }],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::{get, post};
    use axum::{Json, Router};

    struct TestTempDir(PathBuf);

    impl TestTempDir {
        fn new() -> Self {
            let dir =
                std::env::temp_dir().join(format!("hexgate-dian115-test-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for TestTempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn make_instance(base_url: &str, accounts_raw: Option<&str>) -> PluginInstanceConfig {
        let extra = match accounts_raw {
            Some(acc) => json!({ "accounts": acc }),
            None => json!({}),
        };
        serde_json::from_value(json!({
            "id": "dian115-test",
            "name": "颠影测试",
            "category": "source",
            "plugin_type": "dian115",
            "enabled": true,
            "base_url": base_url,
            "extra": extra,
        }))
        .unwrap()
    }

    async fn spawn_mock_dian115() -> String {
        let app = Router::new()
            .route(
                "/api/portal/auth/browser-challenge",
                get(|| async {
                    Json(json!({
                        "proof": "mock-proof-1",
                        "ttl": 3600
                    }))
                }),
            )
            .route(
                "/api/portal/auth/browser-session",
                post(|| async {
                    let mut headers = axum::http::HeaderMap::new();
                    headers.insert(
                        axum::http::header::SET_COOKIE,
                        axum::http::HeaderValue::from_static(
                            "__Host-portal_browser=mock-browser-cookie; Path=/",
                        ),
                    );
                    (
                        headers,
                        Json(json!({
                            "code": "ok",
                            "session_id": "bs-1",
                            "ttl": 3600
                        })),
                    )
                }),
            )
            .route(
                "/api/portal/auth/policy",
                get(|| async {
                    Json(json!({
                        "turnstile_enabled": false,
                        "turnstile_site_key": ""
                    }))
                }),
            )
            .route(
                "/api/portal/auth/login",
                post(|Json(body): Json<Value>| async move {
                    let email = body
                        .get("email")
                        .and_then(Value::as_str)
                        .unwrap_or("a@example.com");
                    let pw = body.get("password").and_then(Value::as_str).unwrap_or("");
                    if pw != "secret123" {
                        return (
                            axum::http::StatusCode::UNAUTHORIZED,
                            Json(json!({ "code": "AUTH_FAILED", "msg": "邮箱或密码错误" })),
                        );
                    }
                    (
                        axum::http::StatusCode::OK,
                        Json(json!({
                            "code": "ok",
                            "token": format!("ptok_{email}")
                        })),
                    )
                }),
            )
            .route(
                "/api/portal/me",
                get(|headers: axum::http::HeaderMap| async move {
                    let cookie = headers
                        .get(axum::http::header::COOKIE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let email = if cookie.contains("b@example.com") {
                        "b@example.com"
                    } else if cookie.contains("tok_only") {
                        "tok@example.com"
                    } else {
                        "a@example.com"
                    };
                    Json(json!({
                        "code": "ok",
                        "user": {
                            "id": 1001,
                            "username": email,
                            "nickname": format!("用户-{email}"),
                            "email": email,
                            "points": 256,
                            "vip": true,
                            "consecutive_signin": 5
                        },
                        "unlock_count": 12
                    }))
                }),
            )
            .route(
                "/api/portal/entitlements",
                get(|| async {
                    Json(json!({
                        "code": "ok",
                        "data": {
                            "membership": "vip",
                            "growth": { "level": 3, "name": "影迷" },
                            "benefits": { "unlock_daily": 20, "big_package_daily": 2 },
                            "usage": { "unlocks": 3, "big_package_unlocks": 0 },
                            "remaining": { "unlock_daily": 17, "big_package_daily": 2 }
                        }
                    }))
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn zero_account_init_entitlements_and_diagnose() {
        let dir = TestTempDir::new();
        let inst = make_instance("https://m.dian115.com", None);
        let src =
            ManagedDian115Source::from_plugin_instance(&inst, None, Some(dir.path().to_path_buf()))
                .expect("zero-account init must succeed");
        assert_eq!(src.account_count(), 0);

        let ent = src
            .execute_action("entitlements", &json!({}))
            .await
            .unwrap();
        assert!(ent.ok);
        assert_eq!(ent.data["account_count"], json!(0));
        assert_eq!(ent.data["accounts"], json!([]));

        let diag = src.diagnose().await.unwrap();
        assert!(!diag.ok);
        assert!(diag.message.contains("尚未登录"));
    }

    #[tokio::test]
    async fn add_refresh_and_remove_accounts_persist_via_extra_accounts() {
        let base_url = spawn_mock_dian115().await;
        let dir = TestTempDir::new();

        // 1. Start with 0 accounts, add first account via email+password
        let inst0 = make_instance(&base_url, None);
        let src0 = ManagedDian115Source::from_plugin_instance(
            &inst0,
            None,
            Some(dir.path().to_path_buf()),
        )
        .unwrap();

        // Wrong password must fail live verification
        let bad = src0
            .execute_action(
                "add_account",
                &json!({ "email": "a@example.com", "password": "wrong" }),
            )
            .await;
        assert!(bad.is_err());

        // Correct password succeeds and returns config_patch storing in extra.accounts
        let r1 = src0
            .execute_action(
                "add_account",
                &json!({ "email": "a@example.com", "password": "secret123" }),
            )
            .await
            .unwrap();
        assert!(r1.ok);
        assert_eq!(r1.data["action_kind"], json!("set_primary"));
        assert_eq!(r1.data["total_accounts"], json!(1));
        assert_eq!(r1.data["config_patch"]["username"], json!(""));
        assert_eq!(r1.data["config_patch"]["password"], json!("__CLEAR__"));
        assert_eq!(r1.data["config_patch"]["token"], json!("__CLEAR__"));
        assert_eq!(
            r1.data["config_patch"]["extra"]["accounts"],
            json!("a@example.com|secret123")
        );

        // 2. Reload with 1 account, append 2nd account
        let acc1 = r1.data["config_patch"]["extra"]["accounts"]
            .as_str()
            .unwrap();
        let inst1 = make_instance(&base_url, Some(acc1));
        let src1 = ManagedDian115Source::from_plugin_instance(
            &inst1,
            None,
            Some(dir.path().to_path_buf()),
        )
        .unwrap();
        assert_eq!(src1.account_count(), 1);

        let r2 = src1
            .execute_action(
                "add_account",
                &json!({ "email": "b@example.com", "password": "secret123" }),
            )
            .await
            .unwrap();
        assert_eq!(r2.data["action_kind"], json!("append"));
        assert_eq!(r2.data["total_accounts"], json!(2));
        let acc2 = r2.data["config_patch"]["extra"]["accounts"]
            .as_str()
            .unwrap();
        assert_eq!(acc2, "a@example.com|secret123\nb@example.com|secret123");

        // 3. Reload with 2 accounts, refresh first account in-place, then remove index 0
        let inst2 = make_instance(&base_url, Some(acc2));
        let src2 = ManagedDian115Source::from_plugin_instance(
            &inst2,
            None,
            Some(dir.path().to_path_buf()),
        )
        .unwrap();
        assert_eq!(src2.account_count(), 2);

        let r_ref = src2
            .execute_action(
                "add_account",
                &json!({ "email": "A@example.com", "password": "secret123" }),
            )
            .await
            .unwrap();
        assert_eq!(r_ref.data["action_kind"], json!("refresh"));
        assert_eq!(r_ref.data["total_accounts"], json!(2));

        let rem1 = src2
            .execute_action("remove_account", &json!({ "account_index": 0 }))
            .await
            .unwrap();
        assert_eq!(rem1.data["remaining_count"], json!(1));
        assert_eq!(
            rem1.data["config_patch"]["extra"]["accounts"],
            json!("b@example.com|secret123")
        );

        // 4. Remove last remaining account -> clears extra.accounts
        let inst3 = make_instance(
            &base_url,
            rem1.data["config_patch"]["extra"]["accounts"].as_str(),
        );
        let src3 = ManagedDian115Source::from_plugin_instance(
            &inst3,
            None,
            Some(dir.path().to_path_buf()),
        )
        .unwrap();
        let rem2 = src3
            .execute_action("remove_account", &json!({ "account_key": "b@example.com" }))
            .await
            .unwrap();
        assert_eq!(rem2.data["remaining_count"], json!(0));
        assert_eq!(
            rem2.data["config_patch"]["extra"]["accounts"],
            json!("__CLEAR__")
        );
    }
}
