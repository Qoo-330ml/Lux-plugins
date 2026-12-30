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

struct ManagedAccountSlot {
    index: usize,
    key: String,
    label: String,
    is_primary: bool,
    spec: Dian115AccountSpec,
    client: Arc<Dian115Client>,
}

#[derive(Debug, Clone)]
struct ManagedSigninOutcome {
    already_signed: bool,
    points_delta: i32,
    points_balance: i32,
    consecutive_signin: i32,
    lucky_tier: String,
    multiplier: Option<f64>,
    message: String,
}

fn format_signed_points(delta: i32) -> String {
    if delta > 0 {
        format!("+{delta}")
    } else {
        delta.to_string()
    }
}

fn lucky_tier_label(tier: &str) -> &'static str {
    match tier.trim().to_ascii_lowercase().as_str() {
        "jackpot" => "大奖",
        "normal" => "平手",
        "blank" => "空签",
        "penalty" => "倒霉",
        _ => "",
    }
}

fn json_flex_i32(v: Option<&Value>) -> Option<i32> {
    let v = v?;
    if let Some(n) = v.as_i64() {
        return Some(n as i32);
    }
    if let Some(n) = v.as_f64() {
        return Some(n.round() as i32);
    }
    if let Some(s) = v.as_str()
        && let Ok(n) = s.trim().parse::<i32>()
    {
        return Some(n);
    }
    None
}

fn json_flex_f64(v: Option<&Value>) -> Option<f64> {
    let v = v?;
    if let Some(n) = v.as_f64() {
        return Some(n);
    }
    if let Some(s) = v.as_str()
        && let Ok(n) = s.trim().parse::<f64>()
    {
        return Some(n);
    }
    None
}

fn json_flex_bool(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        Some(Value::String(s)) => matches!(
            s.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        _ => false,
    }
}

fn json_str(v: Option<&Value>) -> String {
    v.and_then(Value::as_str).unwrap_or("").trim().to_owned()
}

/// Parse live `POST /api/portal/signin` responses (both the current `award`/`new_balance`/
/// `lucky_tier`/`multiplier` schema and legacy `points_delta`/`reward`/`points_balance` keys).
fn parse_portal_signin_response(
    status: u16,
    body: &[u8],
    mode_norm: &str,
    fallback_points: Option<i32>,
) -> Result<ManagedSigninOutcome> {
    let val: Value = serde_json::from_slice(body).map_err(|e| {
        let preview = String::from_utf8_lossy(body);
        let snippet: String = preview.chars().take(160).collect();
        HexError::Parse(format!(
            "解析颠影签到响应失败 (HTTP {status}): {e} ({snippet})"
        ))
    })?;

    let code = json_str(val.get("code")).to_ascii_lowercase();
    let msg = {
        let m = json_str(val.get("msg"));
        if !m.is_empty() {
            m
        } else {
            json_str(val.get("message"))
        }
    };
    let err_str = json_str(val.get("error"));

    let already_signed = code == "already_signed"
        || json_flex_bool(val.get("already_signed"))
        || msg.contains("已签到")
        || msg.contains("签过");

    let balance = json_flex_i32(val.get("new_balance"))
        .or_else(|| json_flex_i32(val.get("points_balance")))
        .or_else(|| json_flex_i32(val.get("balance")))
        .or_else(|| json_flex_i32(val.pointer("/user/points")))
        .or(fallback_points)
        .unwrap_or(0);

    let streak = json_flex_i32(val.get("consecutive_signin"))
        .or_else(|| json_flex_i32(val.get("streak")))
        .or_else(|| json_flex_i32(val.pointer("/user/consecutive_signin")))
        .unwrap_or(0);

    if already_signed {
        return Ok(ManagedSigninOutcome {
            already_signed: true,
            points_delta: 0,
            points_balance: balance,
            consecutive_signin: streak,
            lucky_tier: String::new(),
            multiplier: None,
            message: if msg.is_empty() {
                "今日已签到".into()
            } else {
                msg
            },
        });
    }

    if !(200..300).contains(&status) || (!code.is_empty() && code != "ok") {
        let detail = if !msg.is_empty() {
            msg
        } else if !err_str.is_empty() {
            err_str
        } else if !code.is_empty() {
            code
        } else {
            String::from_utf8_lossy(body)
                .chars()
                .take(160)
                .collect::<String>()
        };
        return Err(HexError::upstream(format!(
            "颠影签到失败 (HTTP {status}): {detail}"
        )));
    }

    let delta = json_flex_i32(val.get("award"))
        .or_else(|| json_flex_i32(val.get("points_delta")))
        .or_else(|| json_flex_i32(val.get("reward")))
        .or_else(|| json_flex_i32(val.get("points")))
        .unwrap_or(0);

    let resp_mode = {
        let m = json_str(val.get("mode")).to_ascii_lowercase();
        if m.is_empty() {
            mode_norm.to_owned()
        } else {
            m
        }
    };
    let lucky_tier = json_str(val.get("lucky_tier")).to_ascii_lowercase();
    let multiplier = json_flex_f64(val.get("multiplier"));

    let tier_cn = lucky_tier_label(&lucky_tier);
    let mut extra_parts = Vec::new();
    if resp_mode == "lucky"
        && let Some(mult) = multiplier
        && mult > 0.0
    {
        extra_parts.push(format!("倍率 {mult:.1}×"));
    }
    if balance > 0 {
        extra_parts.push(format!("余额 {balance}"));
    }
    let extra_suffix = if extra_parts.is_empty() {
        String::new()
    } else {
        format!("（{}）", extra_parts.join("，"))
    };

    let message = if resp_mode == "lucky" && !tier_cn.is_empty() {
        format!(
            "运气签到·{tier_cn} {} 积分{extra_suffix}",
            format_signed_points(delta)
        )
    } else if delta > 0 {
        format!("签到成功 +{delta} 积分{extra_suffix}")
    } else if delta == 0 {
        if !msg.is_empty() {
            format!("{msg}{extra_suffix}")
        } else {
            format!("签到完成（本次空签）{extra_suffix}")
        }
    } else {
        format!("签到完成 {delta} 积分{extra_suffix}")
    };

    Ok(ManagedSigninOutcome {
        already_signed: false,
        points_delta: delta,
        points_balance: balance,
        consecutive_signin: streak,
        lucky_tier,
        multiplier,
        message,
    })
}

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
    accounts: Vec<ManagedAccountSlot>,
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
        // Use a dedicated state file (`<id>-managed.json`) so ManagedDian115Source's
        // auth tokens and checkin records never collide with or get clobbered by
        // `inner` (`Dian115Source`), which writes unlock cache / spent points to `<id>.json`.
        let managed_store_id = format!("{}-managed", cfg.id);
        let store = Arc::new(Dian115StateStore::open(
            cfg.state_dir.as_deref(),
            &managed_store_id,
        ));

        // One-time compatibility read from legacy `<id>.json` so upgrading does not
        // lose today's checkin badge already saved before the dedicated store split.
        if !account_specs.is_empty() {
            let legacy_store = Dian115StateStore::open(cfg.state_dir.as_deref(), &cfg.id);
            let today = shanghai_date_key();
            for (idx, sp) in account_specs.iter().enumerate() {
                let key = compute_account_key(sp, idx);
                let (cur_date, _) = store.get_checkin_state(&key);
                if cur_date != today {
                    let (leg_date, leg_msg) = legacy_store.get_checkin_state(&key);
                    if leg_date == today {
                        store.save_checkin_result(&key, &leg_date, &leg_msg);
                    }
                }
            }
        }

        let http = build_probe_http(&cfg.proxy_url, cfg.insecure_tls, 25)?;
        let solver = (!cfg.turnstile_solver_url.trim().is_empty()).then(|| {
            TurnstileSolverClient::new(&cfg.turnstile_solver_url, &cfg.turnstile_solver_key)
        });
        let turnstile_timeout = Duration::from_secs(cfg.turnstile_timeout_sec.clamp(15, 120));
        let min_interval = Duration::from_secs_f64(cfg.min_interval_sec.clamp(0.0, 5.0));
        let max_unlocks = cfg.max_unlocks_per_min.max(1);

        let mut accounts = Vec::with_capacity(account_specs.len());
        for (idx, sp) in account_specs.iter().enumerate() {
            let key = compute_account_key(sp, idx);
            let label = compute_account_label(sp, idx);
            let client = Arc::new(Dian115Client::new(
                cfg.base_url.clone(),
                sp.token.clone(),
                sp.email.clone(),
                sp.password.clone(),
                http.clone(),
                Arc::clone(&store),
                solver.clone(),
                turnstile_timeout,
                min_interval,
                max_unlocks,
            ));
            accounts.push(ManagedAccountSlot {
                index: idx,
                key,
                label,
                is_primary: idx == 0,
                spec: sp.clone(),
                client,
            });
        }

        let inner = if account_specs.is_empty() {
            None
        } else {
            Some(Arc::new(Dian115Source::from_config(cfg.clone())?))
        };

        Ok(Self {
            id: cfg.id.clone(),
            cfg,
            account_specs,
            accounts,
            store,
            inner,
        })
    }

    fn select_managed_accounts(&self, params: &Value) -> Result<Vec<&ManagedAccountSlot>> {
        if self.accounts.is_empty() {
            return Err(HexError::Auth(
                "尚未登录任何颠影账号，请在「颠影资源与权益」面板点击「+ 添加账号」登录".into(),
            ));
        }
        if let Some(idx) = param_usize(params, &["account_index", "index"]) {
            let slot = self.accounts.get(idx).ok_or_else(|| {
                HexError::InvalidInput(format!(
                    "指定的账号序号 #{idx} 超出范围（当前共 {} 个账号）",
                    self.accounts.len()
                ))
            })?;
            return Ok(vec![slot]);
        }
        if let Some(target) = param_str(params, &["account", "account_key", "email"]) {
            let matched: Vec<&ManagedAccountSlot> = self
                .accounts
                .iter()
                .filter(|slot| {
                    slot.key.eq_ignore_ascii_case(&target)
                        || slot.label.eq_ignore_ascii_case(&target)
                        || (!slot.spec.email.trim().is_empty()
                            && slot.spec.email.trim().eq_ignore_ascii_case(&target))
                })
                .collect();
            if matched.is_empty() {
                return Err(HexError::InvalidInput(format!(
                    "未找到指定的颠影账号: {target}"
                )));
            }
            return Ok(matched);
        }
        Ok(self.accounts.iter().collect())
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

    fn read_inner_store_stats(&self) -> (i32, usize) {
        let inner_store = Dian115StateStore::open(self.cfg.state_dir.as_deref(), &self.cfg.id);
        (inner_store.today_spent(), inner_store.unlocked_count())
    }

    fn empty_entitlements_response(&self) -> SourceActionResponse {
        let (today_spent, unlocked_count) = self.read_inner_store_stats();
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
                "today_spent_points": today_spent,
                "daily_point_budget": self.cfg.daily_point_budget,
                "cached_unlocked_count": unlocked_count,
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
        let probe_client = Dian115Client::new(
            self.cfg.base_url.clone(),
            raw_token.clone(),
            raw_email.clone(),
            raw_password.clone(),
            http,
            Arc::clone(&self.store),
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

    async fn fetch_raw_me(&self, client: &Dian115Client) -> Result<Value> {
        let (status, body, _) = client
            .signed_request_raw("GET", "/api/portal/me", "/me", None, true)
            .await?;
        let val: Value =
            serde_json::from_slice(&body).map_err(|e| HexError::Parse(e.to_string()))?;
        let code = json_str(val.get("code")).to_ascii_lowercase();
        if !(200..300).contains(&status) || (!code.is_empty() && code != "ok") {
            let msg = json_str(val.get("msg"));
            return Err(HexError::upstream(format!(
                "获取颠影用户信息失败 (HTTP {status}): {msg}"
            )));
        }
        Ok(val)
    }

    async fn handle_checkin(&self, params: &Value) -> Result<SourceActionResponse> {
        let slots = self.select_managed_accounts(params)?;
        let mode_raw = param_str(params, &["mode"]).unwrap_or_else(|| self.cfg.signin_mode.clone());
        let mode_norm = if mode_raw.eq_ignore_ascii_case("lucky") {
            "lucky"
        } else {
            "normal"
        };
        let skip_if_done_today = json_flex_bool(params.get("skip_if_done_today"));
        let today = shanghai_date_key();

        let mut results = Vec::with_capacity(slots.len());
        let mut total_delta: i32 = 0;
        let mut newly_signed_count: usize = 0;
        let mut already_signed_count: usize = 0;
        let mut failed_count: usize = 0;
        let mut first_error = String::new();
        let mut single_ok_message = String::new();

        for slot in &slots {
            if skip_if_done_today {
                let (last_date, last_msg) = self.store.get_checkin_state(&slot.key);
                if last_date == today {
                    already_signed_count += 1;
                    let msg = if last_msg.is_empty() {
                        "今日已签到（已跳过）".to_owned()
                    } else {
                        last_msg
                    };
                    if slots.len() == 1 {
                        single_ok_message = msg.clone();
                    }
                    results.push(json!({
                        "index": slot.index,
                        "account_key": slot.key,
                        "account_label": slot.label,
                        "ok": true,
                        "skipped": true,
                        "already_signed": true,
                        "points_delta": 0,
                        "award": 0,
                        "message": msg,
                    }));
                    continue;
                }
            }

            let req_res = slot
                .client
                .signed_request_raw(
                    "POST",
                    "/api/portal/signin",
                    "/me/signin",
                    Some(&json!({ "mode": mode_norm })),
                    true,
                )
                .await;

            match req_res.and_then(|(status, body, _)| {
                parse_portal_signin_response(
                    status,
                    &body,
                    mode_norm,
                    slot.client.last_known_points(),
                )
            }) {
                Ok(outcome) => {
                    if outcome.already_signed {
                        already_signed_count += 1;
                    } else {
                        newly_signed_count += 1;
                        total_delta += outcome.points_delta;
                    }
                    self.store
                        .save_checkin_result(&slot.key, &today, &outcome.message);
                    if slots.len() == 1 {
                        single_ok_message = outcome.message.clone();
                    }
                    results.push(json!({
                        "index": slot.index,
                        "account_key": slot.key,
                        "account_label": slot.label,
                        "ok": true,
                        "already_signed": outcome.already_signed,
                        "award": outcome.points_delta,
                        "points_delta": outcome.points_delta,
                        "new_balance": outcome.points_balance,
                        "points_balance": outcome.points_balance,
                        "consecutive_signin": outcome.consecutive_signin,
                        "lucky_tier": outcome.lucky_tier,
                        "multiplier": outcome.multiplier,
                        "message": outcome.message,
                    }));
                }
                Err(e) => {
                    failed_count += 1;
                    let err_text = e.to_string();
                    if first_error.is_empty() {
                        first_error = err_text.clone();
                    }
                    results.push(json!({
                        "index": slot.index,
                        "account_key": slot.key,
                        "account_label": slot.label,
                        "ok": false,
                        "error": err_text,
                    }));
                }
            }
        }

        let success_count = newly_signed_count + already_signed_count;
        let ok = success_count > 0;
        let message = if !ok {
            if first_error.is_empty() {
                "颠影签到失败".to_owned()
            } else {
                format!("颠影签到失败：{first_error}")
            }
        } else if slots.len() == 1 && !single_ok_message.is_empty() {
            format!("{}：{}", slots[0].label, single_ok_message)
        } else if newly_signed_count == 0 && failed_count == 0 {
            format!("颠影 {already_signed_count} 个账号今日均已签到")
        } else {
            let mut parts = Vec::new();
            if newly_signed_count > 0 {
                parts.push(format!(
                    "新签 {newly_signed_count} 个（累计 {} 积分）",
                    format_signed_points(total_delta)
                ));
            }
            if already_signed_count > 0 {
                parts.push(format!("已签 {already_signed_count} 个"));
            }
            if failed_count > 0 {
                parts.push(format!("失败 {failed_count} 个"));
            }
            format!("颠影签到完成：{}", parts.join("，"))
        };

        Ok(SourceActionResponse {
            ok,
            message,
            data: json!({
                "date": today,
                "mode": mode_norm,
                "points_delta": total_delta,
                "success_count": success_count,
                "newly_signed_count": newly_signed_count,
                "already_signed_count": already_signed_count,
                "failed_count": failed_count,
                "accounts": results,
            }),
        })
    }

    async fn handle_entitlements(&self, params: &Value) -> Result<SourceActionResponse> {
        if self.accounts.is_empty() {
            return Ok(self.empty_entitlements_response());
        }
        let slots = self.select_managed_accounts(params)?;
        let force = json_flex_bool(params.get("force"));
        let today = shanghai_date_key();

        let mut total_points = 0i64;
        let mut total_unlock_rem = 0i64;
        let mut total_unlock_limit = 0i64;
        let mut total_unlock_used = 0i64;
        let mut has_unlimited_unlock = false;
        let mut total_bp_rem = 0i64;
        let mut total_bp_limit = 0i64;
        let mut total_bp_used = 0i64;
        let mut has_unlimited_bp = false;
        let mut ok_count = 0usize;
        let mut entries = Vec::with_capacity(slots.len());

        for slot in &slots {
            let in_cooldown = slot.client.in_risk_cooldown();
            let today_unlocks = self.store.account_today_unlocks(&slot.key);
            let (mut last_date, mut last_msg) = self.store.get_checkin_state(&slot.key);
            let mut item = json!({
                "index": slot.index,
                "account_key": slot.key,
                "account_label": slot.label,
                "email": slot.spec.email,
                "is_primary": slot.is_primary,
                "auth_mode": slot.client.auth_mode_label(),
                "in_risk_cooldown": in_cooldown,
                "in_cooldown": in_cooldown,
                "today_unlocks": today_unlocks,
            });
            if let Some(pts) = slot.client.last_known_points()
                && let Some(obj) = item.as_object_mut()
            {
                obj.insert("points".into(), json!(pts));
            }

            let mut me_ok = false;
            let mut me_err = String::new();
            match self.fetch_raw_me(&slot.client).await {
                Ok(raw_me) => {
                    me_ok = true;
                    let user = raw_me.get("user").unwrap_or(&Value::Null);
                    let pts = json_flex_i32(user.get("points")).unwrap_or(0);
                    total_points += i64::from(pts);
                    let nickname = json_str(user.get("nickname"));
                    let username = json_str(user.get("username"));
                    let display_nick = if !nickname.is_empty() {
                        nickname
                    } else {
                        username.clone()
                    };
                    let vip = json_flex_bool(user.get("vip"));
                    let vip_until = json_str(user.get("vip_until"));
                    let consecutive_signin =
                        json_flex_i32(user.get("consecutive_signin")).unwrap_or(0);
                    let unlock_count = json_flex_i32(raw_me.get("unlock_count")).unwrap_or(0);
                    let server_signin_date = json_str(user.get("last_signin_date"));
                    let server_signed_today = (server_signin_date.len() >= 10
                        && server_signin_date[..10] == today)
                        || json_flex_bool(user.get("signed_in_today"))
                        || json_flex_bool(user.get("checked_in_today"))
                        || json_flex_bool(user.get("signed_today"))
                        || json_flex_bool(raw_me.get("signed_in_today"))
                        || json_flex_bool(raw_me.get("checked_in_today"));
                    if server_signed_today && last_date != today {
                        last_date = today.clone();
                        if last_msg.is_empty() {
                            last_msg = "今日已签到".into();
                        }
                        self.store.save_checkin_result(&slot.key, &today, &last_msg);
                    }
                    if let Some(obj) = item.as_object_mut() {
                        obj.insert("points".into(), json!(pts));
                        obj.insert("vip".into(), json!(vip));
                        obj.insert("vip_until".into(), json!(vip_until));
                        obj.insert("username".into(), json!(username));
                        obj.insert("nickname".into(), json!(display_nick));
                        obj.insert("consecutive_signin".into(), json!(consecutive_signin));
                        obj.insert("unlock_count".into(), json!(unlock_count));
                        if !server_signin_date.is_empty() {
                            obj.insert("last_signin_date".into(), json!(server_signin_date));
                        }
                    }
                }
                Err(e) => {
                    me_err = e.to_string();
                    if let Some(pts) = slot.client.last_known_points() {
                        total_points += i64::from(pts);
                    }
                }
            }

            match slot.client.get_entitlements(force).await {
                Ok(ent) => {
                    ok_count += 1;
                    let unlimited_unlock = ent.benefits.unlock_daily < 0;
                    if unlimited_unlock {
                        has_unlimited_unlock = true;
                    } else {
                        total_unlock_limit += i64::from(ent.benefits.unlock_daily);
                        if ent.remaining.unlock_daily > 0 {
                            total_unlock_rem += i64::from(ent.remaining.unlock_daily);
                        }
                    }
                    total_unlock_used += i64::from(ent.usage.unlocks);

                    let unlimited_bp = ent.benefits.big_package_daily < 0;
                    if unlimited_bp {
                        has_unlimited_bp = true;
                    } else {
                        total_bp_limit += i64::from(ent.benefits.big_package_daily);
                        if ent.remaining.big_package_daily > 0 {
                            total_bp_rem += i64::from(ent.remaining.big_package_daily);
                        }
                    }
                    total_bp_used += i64::from(ent.usage.big_package_unlocks);

                    if let Some(obj) = item.as_object_mut() {
                        obj.insert("ok".into(), json!(true));
                        obj.insert("entitlements".into(), ent.to_flat_json());
                        obj.insert("unlimited_unlock".into(), json!(unlimited_unlock));
                        obj.insert("unlock_remaining".into(), json!(ent.remaining.unlock_daily));
                        obj.insert("unlock_limit".into(), json!(ent.benefits.unlock_daily));
                        obj.insert("unlimited_big_package".into(), json!(unlimited_bp));
                        obj.insert(
                            "big_package_remaining".into(),
                            json!(ent.remaining.big_package_daily),
                        );
                        obj.insert(
                            "big_package_limit".into(),
                            json!(ent.benefits.big_package_daily),
                        );
                    }
                }
                Err(e) => {
                    let err_s = e.to_string();
                    if let Some(obj) = item.as_object_mut() {
                        obj.insert("entitlements_error".into(), json!(err_s));
                        if me_ok {
                            ok_count += 1;
                            obj.insert("ok".into(), json!(true));
                        } else {
                            obj.insert("ok".into(), json!(false));
                            obj.insert(
                                "error".into(),
                                json!(if !me_err.is_empty() { me_err } else { err_s }),
                            );
                        }
                    }
                }
            }

            let checked_in_today = last_date == today;
            if let Some(obj) = item.as_object_mut() {
                obj.insert("last_checkin_date".into(), json!(last_date));
                obj.insert("last_checkin_result".into(), json!(last_msg));
                obj.insert("checked_in_today".into(), json!(checked_in_today));
                obj.insert("checkin_today".into(), json!(checked_in_today));
            }
            entries.push(item);
        }

        let unlock_summary = if has_unlimited_unlock {
            "不限".to_owned()
        } else {
            format!("{total_unlock_rem}/{total_unlock_limit}")
        };
        let bp_summary = if has_unlimited_bp {
            "不限".to_owned()
        } else {
            format!("{total_bp_rem}/{total_bp_limit}")
        };
        let checked_in_count = entries
            .iter()
            .filter(|a| a.get("checked_in_today").and_then(Value::as_bool) == Some(true))
            .count();

        let (today_spent, unlocked_count) = self.read_inner_store_stats();

        // Always return ok=true when we have account cards so failed/expired
        // cards remain visible in the UI with Re-login & Remove buttons.
        Ok(SourceActionResponse {
            ok: true,
            message: format!(
                "{ok_count}/{} 个账号可用 · 总积分 {total_points} · 普通解锁余 {unlock_summary} · 大包余 {bp_summary}",
                entries.len()
            ),
            data: json!({
                "account_count": entries.len(),
                "available_account_count": ok_count,
                "checked_in_count": checked_in_count,
                "total_points": total_points,
                "points": total_points,
                "total_unlock_remaining": total_unlock_rem,
                "total_unlock_limit": total_unlock_limit,
                "total_unlock_used": total_unlock_used,
                "has_unlimited_unlock": has_unlimited_unlock,
                "total_big_package_remaining": total_bp_rem,
                "total_big_package_limit": total_bp_limit,
                "total_big_package_used": total_bp_used,
                "has_unlimited_big_package": has_unlimited_bp,
                "daily_unlock_reserve": self.cfg.daily_unlock_reserve,
                "today_spent_points": today_spent,
                "daily_point_budget": self.cfg.daily_point_budget,
                "auto_unlock_paid": self.cfg.auto_unlock_paid,
                "cached_unlocked_count": unlocked_count,
                "accounts": entries,
            }),
        })
    }

    async fn handle_relogin(&self, params: &Value) -> Result<SourceActionResponse> {
        let slots = self.select_managed_accounts(params)?;
        let mut ok_count = 0usize;
        let mut fail_count = 0usize;
        let mut first_err = String::new();
        let mut results = Vec::with_capacity(slots.len());

        for slot in &slots {
            match slot.client.relogin().await {
                Ok(_) => {
                    ok_count += 1;
                    results.push(json!({
                        "index": slot.index,
                        "account_key": slot.key,
                        "account_label": slot.label,
                        "ok": true,
                    }));
                }
                Err(e) => {
                    fail_count += 1;
                    let es = e.to_string();
                    if first_err.is_empty() {
                        first_err = es.clone();
                    }
                    results.push(json!({
                        "index": slot.index,
                        "account_key": slot.key,
                        "account_label": slot.label,
                        "ok": false,
                        "error": es,
                    }));
                }
            }
        }
        // Best-effort refresh inner pool clients as well so search/unlock picks up new tokens.
        if let Some(inner) = &self.inner {
            let _ = inner.execute_action("relogin", params).await;
        }
        let ok = ok_count > 0;
        let message = if ok && fail_count == 0 {
            format!("已刷新 {ok_count} 个颠影账号登录态")
        } else if ok {
            format!("刷新登录态完成：成功 {ok_count} 个，失败 {fail_count} 个")
        } else {
            format!("刷新颠影登录态失败：{first_err}")
        };
        Ok(SourceActionResponse {
            ok,
            message,
            data: json!({
                "ok_count": ok_count,
                "failed_count": fail_count,
                "accounts": results,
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
            "checkin" | "signin" | "daily_signin" => self.handle_checkin(params).await,
            "relogin" => self.handle_relogin(params).await,
            "clear_unlock_cache" => {
                let mut cleared = self.store.clear_unlocked();
                if let Some(inner) = &self.inner
                    && let Ok(resp) = inner.execute_action("clear_unlock_cache", params).await
                {
                    let inner_cleared = resp
                        .data
                        .get("cleared")
                        .and_then(Value::as_u64)
                        .unwrap_or(0) as usize;
                    cleared = cleared.max(inner_cleared);
                }
                Ok(SourceActionResponse {
                    ok: true,
                    message: format!("已清理 {cleared} 条本地解锁缓存"),
                    data: json!({ "cleared": cleared }),
                })
            }
            "entitlements" | "account_info" | "account_status" => {
                self.handle_entitlements(params).await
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
            )
            .route(
                "/api/portal/signin",
                post(
                    |headers: axum::http::HeaderMap, Json(body): Json<Value>| async move {
                        let cookie = headers
                            .get(axum::http::header::COOKIE)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        let mode = body.get("mode").and_then(Value::as_str).unwrap_or("normal");
                        if cookie.contains("b@example.com") {
                            return (
                                axum::http::StatusCode::OK,
                                Json(json!({
                                    "code": "already_signed",
                                    "msg": "今日已签到",
                                    "new_balance": 256,
                                    "consecutive_signin": 5
                                })),
                            );
                        }
                        if mode == "lucky" {
                            return (
                                axum::http::StatusCode::OK,
                                Json(json!({
                                    "code": "ok",
                                    "mode": "lucky",
                                    "award": 15,
                                    "new_balance": 271,
                                    "lucky_tier": "jackpot",
                                    "multiplier": 3.0,
                                    "consecutive_signin": 6
                                })),
                            );
                        }
                        (
                            axum::http::StatusCode::OK,
                            Json(json!({
                                "code": "ok",
                                "mode": "normal",
                                "award": 5,
                                "new_balance": 261,
                                "consecutive_signin": 6
                            })),
                        )
                    },
                ),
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

    #[test]
    fn parse_portal_signin_response_handles_live_lucky_penalty_and_errors() {
        let jackpot = parse_portal_signin_response(
            200,
            br#"{"code":"ok","mode":"lucky","award":18,"new_balance":318,"lucky_tier":"jackpot","multiplier":3.0,"consecutive_signin":7}"#,
            "lucky",
            Some(300),
        )
        .unwrap();
        assert!(!jackpot.already_signed);
        assert_eq!(jackpot.points_delta, 18);
        assert_eq!(jackpot.points_balance, 318);
        assert_eq!(jackpot.lucky_tier, "jackpot");
        assert!(jackpot.message.contains("大奖"));
        assert!(jackpot.message.contains("+18"));
        assert!(jackpot.message.contains("3.0"));

        let penalty = parse_portal_signin_response(
            200,
            br#"{"code":"ok","mode":"lucky","award":-4,"new_balance":296,"lucky_tier":"penalty","multiplier":-0.5}"#,
            "lucky",
            Some(300),
        )
        .unwrap();
        assert_eq!(penalty.points_delta, -4);
        assert_eq!(penalty.points_balance, 296);
        assert!(penalty.message.contains("倒霉"));
        assert!(penalty.message.contains("-4"));

        let blank = parse_portal_signin_response(
            200,
            br#"{"code":"ok","mode":"lucky","award":0,"new_balance":300,"lucky_tier":"blank","multiplier":0}"#,
            "lucky",
            Some(300),
        )
        .unwrap();
        assert_eq!(blank.points_delta, 0);
        assert!(blank.message.contains("空签"));

        let already = parse_portal_signin_response(
            200,
            r#"{"code":"already_signed","msg":"今日已签到","new_balance":300}"#.as_bytes(),
            "normal",
            Some(300),
        )
        .unwrap();
        assert!(already.already_signed);
        assert_eq!(already.points_delta, 0);

        let app_err = parse_portal_signin_response(
            200,
            r#"{"code":"rate_limited","msg":"操作过于频繁"}"#.as_bytes(),
            "normal",
            None,
        );
        assert!(app_err.is_err());
    }

    #[tokio::test]
    async fn checkin_persists_without_split_brain_and_reflects_in_entitlements() {
        let base_url = spawn_mock_dian115().await;
        let dir = TestTempDir::new();
        let inst = make_instance(
            &base_url,
            Some(
                "a@example.com|secret123|ptok_a@example.com\nb@example.com|secret123|ptok_b@example.com",
            ),
        );

        let src =
            ManagedDian115Source::from_plugin_instance(&inst, None, Some(dir.path().to_path_buf()))
                .unwrap();

        // 1. Before checkin, both accounts are unchecked today
        let before = src
            .execute_action("entitlements", &json!({}))
            .await
            .unwrap();
        assert_eq!(before.data["checked_in_count"], json!(0));
        assert_eq!(before.data["accounts"][0]["checked_in_today"], json!(false));

        // 2. Run lucky checkin across both accounts: a gets +15 jackpot, b is already_signed
        let ck = src
            .execute_action("checkin", &json!({ "mode": "lucky" }))
            .await
            .unwrap();
        assert!(ck.ok);
        assert_eq!(ck.data["newly_signed_count"], json!(1));
        assert_eq!(ck.data["already_signed_count"], json!(1));
        assert_eq!(ck.data["points_delta"], json!(15));
        assert_eq!(ck.data["accounts"][0]["lucky_tier"], json!("jackpot"));

        // 3. Simulate inner store writing to `<id>.json` (previously clobbered checkin state!)
        let _ = src
            .execute_action("clear_unlock_cache", &json!({}))
            .await
            .unwrap();
        let inner_store = Dian115StateStore::open(Some(dir.path()), "dian115-test");
        inner_store.clear_unlocked();

        // 4. Immediately query entitlements -> both accounts MUST show checked_in_today=true
        let after = src
            .execute_action("entitlements", &json!({}))
            .await
            .unwrap();
        assert_eq!(after.data["checked_in_count"], json!(2));
        assert_eq!(after.data["accounts"][0]["checked_in_today"], json!(true));
        assert_eq!(after.data["accounts"][1]["checked_in_today"], json!(true));
        assert!(
            after.data["accounts"][0]["last_checkin_result"]
                .as_str()
                .unwrap_or("")
                .contains("+15")
        );

        // 5. Fresh reload from disk retains checkin state AND skip_if_done_today skips cleanly
        let src_reloaded =
            ManagedDian115Source::from_plugin_instance(&inst, None, Some(dir.path().to_path_buf()))
                .unwrap();
        let skip_res = src_reloaded
            .execute_action("daily_signin", &json!({ "skip_if_done_today": true }))
            .await
            .unwrap();
        assert!(skip_res.ok);
        assert_eq!(skip_res.data["newly_signed_count"], json!(0));
        assert_eq!(skip_res.data["already_signed_count"], json!(2));
        assert_eq!(skip_res.data["accounts"][0]["skipped"], json!(true));
    }
}
