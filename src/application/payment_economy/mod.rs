//! `org.lux.payment-economy` (`apiVersion: 3`, `lux-uds.v1`) official plugin.
//!
//! Decouples Payment (XorPay / EPay, orders, reconciliation, refunds, public checkout) and
//! Economy (wallets, check-in, points shop, coupons/red packets, grace-period expiry, and
//! `quota.charge_hook`) out of Lux core into an isolated, optional plugin process (ADR-059).

pub mod config;
pub mod economy;
pub mod gateways;
pub mod host_client;
pub mod legacy_import;
pub mod payment;
pub mod store;
pub mod ui;
pub mod webhook;

use std::{
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::Duration,
};

use serde_json::{Value, json};

use crate::application::plugin_protocol::{PluginRequest, PluginResponse, PluginRpcError};

use self::{
    config::{
        KEEP_SECRET_SENTINEL, PLUGIN_ID, PLUGIN_NAME, PLUGIN_VERSION, PaymentGatewaySettings,
        UpdatePaymentGatewaySettingsRequest, resolve_provisioning_key,
    },
    economy::{
        EconomyEngine, QuotaBalanceRequest, QuotaCommitRequest, QuotaRefundRequest,
        QuotaReserveRequest,
    },
    gateways::SlidingWindowLimiter,
    host_client::HostGateway,
    payment::PaymentEngine,
    store::PaymentEconomyStore,
};

pub struct PaymentEconomyService {
    store: PaymentEconomyStore,
    host: Arc<dyn HostGateway>,
    economy: EconomyEngine,
    payment: PaymentEngine,
    settings: Arc<RwLock<PaymentGatewaySettings>>,
    provisioning_key: Arc<RwLock<[u8; 32]>>,
    limiter: SlidingWindowLimiter,
}

impl PaymentEconomyService {
    pub async fn new(state_dir: PathBuf, host: Arc<dyn HostGateway>) -> Result<Self, String> {
        let store = PaymentEconomyStore::open(state_dir.clone()).await?;
        let settings = store.load_provider_settings();
        let key = resolve_provisioning_key(&state_dir, &settings.provisioning_secret)?;
        let settings_lock = Arc::new(RwLock::new(settings));
        let key_lock = Arc::new(RwLock::new(key));
        let economy = EconomyEngine::new(store.clone(), Arc::clone(&host));
        let payment = PaymentEngine::new(
            store.clone(),
            Arc::clone(&host),
            economy.clone(),
            Arc::clone(&settings_lock),
            Arc::clone(&key_lock),
        );
        Ok(Self {
            store,
            host,
            economy,
            payment,
            settings: settings_lock,
            provisioning_key: key_lock,
            limiter: SlidingWindowLimiter::new(Duration::from_secs(60)),
        })
    }

    pub fn store(&self) -> &PaymentEconomyStore {
        &self.store
    }

    pub fn host(&self) -> &Arc<dyn HostGateway> {
        &self.host
    }

    pub fn economy(&self) -> &EconomyEngine {
        &self.economy
    }

    pub fn payment(&self) -> &PaymentEngine {
        &self.payment
    }

    pub fn limiter(&self) -> &SlidingWindowLimiter {
        &self.limiter
    }

    pub fn current_settings(&self) -> PaymentGatewaySettings {
        self.settings
            .read()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }

    /// Merges secrets/settings from Lux's `LUX_PLUGIN_CONFIG_PATH` JSON file if present.
    pub fn sync_from_host_config_file(&self, path: Option<&Path>) {
        let Some(path) = path else {
            return;
        };
        let Ok(raw) = std::fs::read_to_string(path) else {
            return;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            return;
        };
        self.apply_host_config_value(&val);
    }

    pub fn apply_host_config_value(&self, val: &Value) {
        let mut guard = self.settings.write().unwrap_or_else(|err| err.into_inner());
        guard.merge_from_host_config_value(val);
        if let Ok(key) =
            resolve_provisioning_key(self.store.state_dir(), &guard.provisioning_secret)
        {
            *self
                .provisioning_key
                .write()
                .unwrap_or_else(|err| err.into_inner()) = key;
        }
        let _ = self.store.save_provider_settings(&guard);
    }

    pub fn update_provider_settings(
        &self,
        req: UpdatePaymentGatewaySettingsRequest,
    ) -> Result<PaymentGatewaySettings, String> {
        let mut guard = self.settings.write().unwrap_or_else(|err| err.into_inner());
        if let Some(v) = req.provider {
            let p = v.trim().to_ascii_lowercase();
            if !matches!(p.as_str(), "xorpay" | "epay" | "disabled") {
                return Err("支付渠道仅支持 xorpay、epay 或 disabled".to_owned());
            }
            guard.provider = p;
        }
        if let Some(v) = req.xorpay_aid {
            guard.xorpay_aid = v.trim().to_owned();
        }
        if let Some(v) = req.xorpay_app_secret {
            let t = v.trim();
            if t != KEEP_SECRET_SENTINEL && !t.is_empty() {
                guard.xorpay_app_secret = t.to_owned();
            }
        }
        if let Some(v) = req.xorpay_api_base {
            guard.xorpay_api_base = v.trim().to_owned();
        }
        if let Some(v) = req.xorpay_pay_type {
            guard.xorpay_pay_type = v.trim().to_ascii_lowercase();
        }
        if let Some(v) = req.epay_gateway_url {
            guard.epay_gateway_url = v.trim().to_owned();
        }
        if let Some(v) = req.epay_pid {
            guard.epay_pid = v.trim().to_owned();
        }
        if let Some(v) = req.epay_key {
            let t = v.trim();
            if t != KEEP_SECRET_SENTINEL && !t.is_empty() {
                guard.epay_key = t.to_owned();
            }
        }
        if let Some(v) = req.epay_pay_type {
            guard.epay_pay_type = v.trim().to_ascii_lowercase();
        }
        if let Some(v) = req.notify_base_url {
            guard.notify_base_url = v.trim().to_owned();
        }
        if let Some(v) = req.default_expire_seconds {
            guard.default_expire_seconds = v.clamp(300, 7200);
        }
        if let Some(v) = req.reconcile_interval_seconds {
            guard.reconcile_interval_seconds = v.clamp(15, 3600);
        }
        if let Some(v) = req.order_pending_limit {
            guard.order_pending_limit = v.clamp(1, 50);
        }
        if let Some(v) = req.rate_limit_per_ip_per_min {
            guard.rate_limit_per_ip_per_min = v.clamp(5, 300);
        }
        if let Some(v) = req.min_amount_cents {
            guard.min_amount_cents = v.max(1);
        }
        if let Some(v) = req.max_amount_cents {
            guard.max_amount_cents = v.max(guard.min_amount_cents);
        }
        if let Some(v) = req.refund_enabled {
            guard.refund_enabled = v;
        }
        if let Some(v) = req.provisioning_secret {
            let t = v.trim();
            if t != KEEP_SECRET_SENTINEL && !t.is_empty() {
                guard.provisioning_secret = t.to_owned();
                if let Ok(key) =
                    resolve_provisioning_key(self.store.state_dir(), &guard.provisioning_secret)
                {
                    *self
                        .provisioning_key
                        .write()
                        .unwrap_or_else(|err| err.into_inner()) = key;
                }
            }
        }
        self.store.save_provider_settings(&guard)?;
        Ok(guard.clone())
    }

    pub async fn run_maintenance_tick(&self) {
        let _ = self.payment.run_reconcile_pass().await;
        let _ = self.economy.run_grace_pass().await;
    }

    pub async fn handle_rpc(&self, req: PluginRequest) -> PluginResponse {
        match req.method.as_str() {
            "plugin.hello" => PluginResponse::ok(
                req.id,
                json!({
                    "id": PLUGIN_ID,
                    "name": PLUGIN_NAME,
                    "version": PLUGIN_VERSION,
                    "apiVersion": 3,
                    "capabilities": ["ui.panel", "http.public_webhook", "quota.charge_hook"],
                }),
            ),
            "plugin.health" => {
                let settings = self.current_settings();
                PluginResponse::ok(
                    req.id,
                    json!({
                        "status": "ok",
                        "provider": settings.effective_provider(),
                        "providerConfigured": settings.is_provider_configured(),
                    }),
                )
            }
            "plugin.config_changed" => {
                if let Some(cfg) = req.params.get("config") {
                    self.apply_host_config_value(cfg);
                } else {
                    self.apply_host_config_value(&req.params);
                }
                PluginResponse::ok(req.id, json!({ "reloaded": true }))
            }
            "plugin.shutdown" => PluginResponse::ok(req.id, json!({ "acknowledged": true })),
            "quota.reserve" => match serde_json::from_value::<QuotaReserveRequest>(req.params) {
                Ok(parsed) => match self.economy.quota_reserve(parsed).await {
                    Ok(res) => {
                        PluginResponse::ok(req.id, serde_json::to_value(res).unwrap_or(Value::Null))
                    }
                    Err(err) => rpc_err(req.id, "QUOTA_ERROR", err),
                },
                Err(err) => rpc_err(
                    req.id,
                    "INVALID_PARAMS",
                    format!("解析 quota.reserve 参数失败: {err}"),
                ),
            },
            "quota.commit" => match serde_json::from_value::<QuotaCommitRequest>(req.params) {
                Ok(parsed) => match self.economy.quota_commit(parsed).await {
                    Ok(res) => {
                        PluginResponse::ok(req.id, serde_json::to_value(res).unwrap_or(Value::Null))
                    }
                    Err(err) => rpc_err(req.id, "QUOTA_ERROR", err),
                },
                Err(err) => rpc_err(
                    req.id,
                    "INVALID_PARAMS",
                    format!("解析 quota.commit 参数失败: {err}"),
                ),
            },
            "quota.refund" => match serde_json::from_value::<QuotaRefundRequest>(req.params) {
                Ok(parsed) => match self.economy.quota_refund(parsed).await {
                    Ok(res) => {
                        PluginResponse::ok(req.id, serde_json::to_value(res).unwrap_or(Value::Null))
                    }
                    Err(err) => rpc_err(req.id, "QUOTA_ERROR", err),
                },
                Err(err) => rpc_err(
                    req.id,
                    "INVALID_PARAMS",
                    format!("解析 quota.refund 参数失败: {err}"),
                ),
            },
            "quota.balance" => match serde_json::from_value::<QuotaBalanceRequest>(req.params) {
                Ok(parsed) => match self.economy.quota_balance(parsed).await {
                    Ok(res) => {
                        PluginResponse::ok(req.id, serde_json::to_value(res).unwrap_or(Value::Null))
                    }
                    Err(err) => rpc_err(req.id, "QUOTA_ERROR", err),
                },
                Err(err) => rpc_err(
                    req.id,
                    "INVALID_PARAMS",
                    format!("解析 quota.balance 参数失败: {err}"),
                ),
            },
            other => rpc_err(req.id, "METHOD_NOT_FOUND", format!("不支持的方法: {other}")),
        }
    }
}

fn rpc_err(id: String, code: &str, message: impl Into<String>) -> PluginResponse {
    PluginResponse {
        id,
        result: None,
        error: Some(PluginRpcError {
            code: code.to_owned(),
            message: message.into(),
        }),
    }
}
