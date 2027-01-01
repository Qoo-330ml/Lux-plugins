//! Payment products, order lifecycle, webhook verification, entitlement fulfillment, refunds,
//! reconciliation, stock repair, and CSV export for `org.lux.payment-economy`.

use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

use chrono::{Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{FromRow, SqlitePool};

use super::{
    config::{EconomySettings, PLUGIN_ID, PaymentGatewaySettings},
    economy::{
        BAN_REASON_EXPIRED_GRACE, EconomyEngine, PointsDiscountQuote, calculate_points_discount,
        extend_expiry_timestamp,
    },
    gateways::{
        CreatePayRequest, ProvisioningPayload, REMOTE_STATUS_EXPIRED, REMOTE_STATUS_PAID,
        XorPayClient, build_epay_pay_url, cents_to_yuan, constant_time_eq_ascii_ignore_case,
        csv_safe_cell, decrypt_provisioning_payload, encrypt_provisioning_payload,
        generate_order_id, generate_random_hex, generate_refund_id, hash_query_token,
        inspect_notify_url, is_valid_plan_new_username, normalize_public_base_url,
        verify_epay_notify_params, verify_xorpay_notify_params,
    },
    host_client::{
        HostGateway, HostNotificationsSendRequest, HostUsersCreateRequest,
        HostUsersSetBanStateRequest, HostUsersSetExpirationRequest, HostUsersSetGroupRequest,
    },
    store::PaymentEconomyStore,
};

#[derive(Clone, Debug, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct PaymentProductRow {
    pub id: String,
    pub name: String,
    pub description: String,
    pub product_type: String,
    pub price_cents: i64,
    pub currency: String,
    pub duration_days: i64,
    pub group_id: String,
    pub library_scope: String,
    pub allowed_library_ids_json: String,
    pub badge: String,
    pub features_json: String,
    pub enabled: i64,
    pub sort_order: i64,
    pub stock: i64,
    pub reserved: i64,
    pub sold: i64,
    pub per_user_limit: i64,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavePaymentProductRequest {
    #[serde(default)]
    pub id: Option<String>,
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub product_type: String,
    pub price_cents: i64,
    #[serde(default = "default_currency")]
    pub currency: String,
    #[serde(default)]
    pub duration_days: i64,
    #[serde(default)]
    pub group_id: String,
    #[serde(default = "default_library_scope")]
    pub library_scope: String,
    #[serde(default)]
    pub allowed_library_ids: Vec<String>,
    #[serde(default)]
    pub badge: String,
    #[serde(default)]
    pub features: Vec<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub sort_order: i64,
    #[serde(default)]
    pub stock: i64,
    #[serde(default)]
    pub per_user_limit: i64,
}

fn default_currency() -> String {
    "CNY".to_owned()
}
fn default_library_scope() -> String {
    "all".to_owned()
}
fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct PaymentOrderRow {
    pub order_id: String,
    pub product_id: String,
    pub product_name: String,
    pub product_type: String,
    pub entitlement_snapshot_json: String,
    pub emby_user_id: String,
    pub emby_user_name: String,
    pub original_amount_cents: i64,
    pub points_used: i64,
    pub points_discount_cents: i64,
    pub amount_cents: i64,
    pub cashback_granules: i64,
    pub points_held: i64,
    pub refunded_cents: i64,
    pub currency: String,
    pub provider: String,
    pub pay_type: String,
    pub provider_order_id: String,
    pub pay_url: String,
    pub qr_code: String,
    pub pay_status: String,
    pub grant_status: String,
    pub grant_attempts: i64,
    pub grant_result_json: String,
    pub last_error: String,
    pub client_ip: String,
    pub verify_source: String,
    pub late_payment: i64,
    pub stock_reserved: i64,
    pub expires_at: String,
    pub paid_at: Option<String>,
    pub granted_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct PaymentEventRow {
    pub id: i64,
    pub order_id: String,
    pub event_type: String,
    pub actor: String,
    pub message: String,
    pub payload_json: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct PaymentRefundRow {
    pub id: String,
    pub order_id: String,
    pub provider: String,
    pub provider_order_id: String,
    pub amount_cents: i64,
    pub status: String,
    pub revoke_entitlement: i64,
    pub revoke_result_json: String,
    pub reason: String,
    pub operator: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateOrderInput {
    pub product_id: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub display_name: String,
    #[serde(default)]
    pub pay_type: String,
    #[serde(default)]
    pub use_points: i64,
}

/// Why a public (query-token) or portal (actor-scoped) order lookup failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderAccessError {
    NotFound,
    Forbidden,
    Internal(String),
}

impl OrderAccessError {
    pub fn message(&self) -> String {
        match self {
            Self::NotFound => "订单不存在".to_owned(),
            Self::Forbidden => "订单查询凭证无效".to_owned(),
            Self::Internal(message) => message.clone(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderCreatedResponse {
    pub order: PaymentOrderRow,
    pub query_token: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RefundOrderInput {
    #[serde(default)]
    pub reason: String,
    #[serde(default = "default_true")]
    pub revoke_entitlement: bool,
    #[serde(default)]
    pub manual_only: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReconcileSummary {
    pub expired_orders: usize,
    pub synced_paid: usize,
    pub synced_expired: usize,
    pub queried_remote: usize,
    pub errors: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaymentStats {
    pub total_orders: i64,
    pub paid_orders: i64,
    pub unpaid_orders: i64,
    pub refunded_orders: i64,
    pub failed_grant_orders: i64,
    pub total_revenue_cents: i64,
    pub total_refunded_cents: i64,
    pub today_revenue_cents: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadinessCheck {
    pub ready: bool,
    pub provider: String,
    pub provider_configured: bool,
    pub notify_base_url: String,
    pub notify_status: String,
    pub notify_message: String,
    pub xorpay_webhook_url: String,
    pub epay_webhook_url: String,
    pub public_pay_url: String,
    pub active_products: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StockRepairItem {
    pub product_id: String,
    pub product_name: String,
    pub old_reserved: i64,
    pub new_reserved: i64,
    pub old_sold: i64,
    pub new_sold: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EntitlementSnapshot {
    duration_days: i64,
    group_id: String,
    granules: i64,
}

macro_rules! select_orders_sql {
    ($tail:expr) => {
        concat!(
            "SELECT order_id, product_id, product_name, product_type, entitlement_snapshot_json,
                emby_user_id, emby_user_name, original_amount_cents, points_used, points_discount_cents,
                amount_cents, cashback_granules, points_held, refunded_cents, currency, provider, pay_type,
                provider_order_id, pay_url, qr_code, pay_status, grant_status, grant_attempts, grant_result_json,
                last_error, client_ip, verify_source, late_payment, stock_reserved, expires_at, paid_at,
                granted_at, created_at, updated_at
             FROM payment_orders ",
            $tail
        )
    };
}

#[derive(Clone)]
pub struct PaymentEngine {
    store: PaymentEconomyStore,
    host: Arc<dyn HostGateway>,
    economy: EconomyEngine,
    settings: Arc<RwLock<PaymentGatewaySettings>>,
    provisioning_key: Arc<RwLock<[u8; 32]>>,
}

impl PaymentEngine {
    pub fn new(
        store: PaymentEconomyStore,
        host: Arc<dyn HostGateway>,
        economy: EconomyEngine,
        settings: Arc<RwLock<PaymentGatewaySettings>>,
        provisioning_key: Arc<RwLock<[u8; 32]>>,
    ) -> Self {
        Self {
            store,
            host,
            economy,
            settings,
            provisioning_key,
        }
    }

    pub fn pool(&self) -> &SqlitePool {
        self.store.pool()
    }

    pub fn current_settings(&self) -> PaymentGatewaySettings {
        self.settings
            .read()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }

    fn current_provisioning_key(&self) -> [u8; 32] {
        *self
            .provisioning_key
            .read()
            .unwrap_or_else(|err| err.into_inner())
    }

    async fn resolve_public_base(&self, settings: &PaymentGatewaySettings) -> String {
        let configured = normalize_public_base_url(&settings.notify_base_url);
        if !configured.is_empty() {
            return configured;
        }
        if let Ok(Some(host_base)) = self.host.get_public_base_url().await {
            let normalized = normalize_public_base_url(&host_base);
            if !normalized.is_empty() {
                return normalized;
            }
        }
        String::new()
    }

    pub async fn record_event(
        &self,
        order_id: &str,
        event_type: &str,
        actor: &str,
        message: &str,
        payload: Value,
    ) {
        let _ = sqlx::query(
            "INSERT INTO payment_events (order_id, event_type, actor, message, payload_json)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(order_id)
        .bind(event_type)
        .bind(actor)
        .bind(message)
        .bind(payload.to_string())
        .execute(self.pool())
        .await;
    }

    pub async fn list_products(
        &self,
        only_enabled: bool,
    ) -> Result<Vec<PaymentProductRow>, String> {
        let sql = if only_enabled {
            "SELECT id, name, description, product_type, price_cents, currency, duration_days,
                    group_id, library_scope, allowed_library_ids_json, badge, features_json,
                    enabled, sort_order, stock, reserved, sold, per_user_limit, created_at, updated_at
             FROM payment_products
             WHERE deleted_at IS NULL AND enabled = 1
             ORDER BY sort_order ASC, created_at ASC"
        } else {
            "SELECT id, name, description, product_type, price_cents, currency, duration_days,
                    group_id, library_scope, allowed_library_ids_json, badge, features_json,
                    enabled, sort_order, stock, reserved, sold, per_user_limit, created_at, updated_at
             FROM payment_products
             WHERE deleted_at IS NULL
             ORDER BY sort_order ASC, created_at ASC"
        };
        sqlx::query_as::<_, PaymentProductRow>(sql)
            .fetch_all(self.pool())
            .await
            .map_err(|err| format!("查询商品列表失败: {err}"))
    }

    pub async fn get_product(&self, id: &str) -> Result<Option<PaymentProductRow>, String> {
        sqlx::query_as::<_, PaymentProductRow>(
            "SELECT id, name, description, product_type, price_cents, currency, duration_days,
                    group_id, library_scope, allowed_library_ids_json, badge, features_json,
                    enabled, sort_order, stock, reserved, sold, per_user_limit, created_at, updated_at
             FROM payment_products WHERE id = ? AND deleted_at IS NULL",
        )
        .bind(id.trim())
        .fetch_optional(self.pool())
        .await
        .map_err(|err| format!("查询商品失败: {err}"))
    }

    pub async fn save_product(
        &self,
        req: SavePaymentProductRequest,
    ) -> Result<PaymentProductRow, String> {
        if req.name.trim().is_empty() {
            return Err("商品名称不能为空".to_owned());
        }
        if req.price_cents <= 0 {
            return Err("商品价格必须大于 0（单位：分）".to_owned());
        }
        let product_type = req.product_type.trim();
        if !matches!(
            product_type,
            "plan_new" | "plan_renew" | "points_topup" | "group_upgrade"
        ) {
            return Err(format!("不支持的商品类型: {product_type}"));
        }
        let id = req
            .id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("prod-{}", generate_random_hex(6)));
        let allowed_json =
            serde_json::to_string(&req.allowed_library_ids).unwrap_or_else(|_| "[]".to_owned());
        let features_json =
            serde_json::to_string(&req.features).unwrap_or_else(|_| "[]".to_owned());
        sqlx::query(
            "INSERT INTO payment_products (
                id, name, description, product_type, price_cents, currency, duration_days,
                group_id, library_scope, allowed_library_ids_json, badge, features_json,
                enabled, sort_order, stock, per_user_limit
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                description = excluded.description,
                product_type = excluded.product_type,
                price_cents = excluded.price_cents,
                currency = excluded.currency,
                duration_days = excluded.duration_days,
                group_id = excluded.group_id,
                library_scope = excluded.library_scope,
                allowed_library_ids_json = excluded.allowed_library_ids_json,
                badge = excluded.badge,
                features_json = excluded.features_json,
                enabled = excluded.enabled,
                sort_order = excluded.sort_order,
                stock = excluded.stock,
                per_user_limit = excluded.per_user_limit,
                deleted_at = NULL,
                updated_at = CURRENT_TIMESTAMP",
        )
        .bind(&id)
        .bind(req.name.trim())
        .bind(req.description.trim())
        .bind(product_type)
        .bind(req.price_cents)
        .bind(if req.currency.trim().is_empty() {
            "CNY"
        } else {
            req.currency.trim()
        })
        .bind(req.duration_days)
        .bind(req.group_id.trim())
        .bind(if req.library_scope.trim().is_empty() {
            "all"
        } else {
            req.library_scope.trim()
        })
        .bind(allowed_json)
        .bind(req.badge.trim())
        .bind(features_json)
        .bind(if req.enabled { 1 } else { 0 })
        .bind(req.sort_order)
        .bind(req.stock.max(0))
        .bind(req.per_user_limit.max(0))
        .execute(self.pool())
        .await
        .map_err(|err| format!("保存商品失败: {err}"))?;

        self.get_product(&id)
            .await?
            .ok_or_else(|| "读取保存后的商品失败".to_owned())
    }

    pub async fn delete_product(&self, product_id: &str) -> Result<(), String> {
        sqlx::query(
            "UPDATE payment_products SET deleted_at = CURRENT_TIMESTAMP, enabled = 0 WHERE id = ?",
        )
        .bind(product_id.trim())
        .execute(self.pool())
        .await
        .map_err(|err| format!("删除商品失败: {err}"))?;
        Ok(())
    }

    pub async fn seed_default_products(&self) -> Result<usize, String> {
        let existing = self.list_products(false).await?;
        if !existing.is_empty() {
            return Ok(0);
        }
        let defaults = [
            SavePaymentProductRequest {
                id: Some("plan-new-30d".to_owned()),
                name: "月卡新开账号（30天）".to_owned(),
                description: "支付完成后自动创建 Lux 账号并授予 30 天有效期".to_owned(),
                product_type: "plan_new".to_owned(),
                price_cents: 1500,
                currency: "CNY".to_owned(),
                duration_days: 30,
                group_id: String::new(),
                library_scope: "all".to_owned(),
                allowed_library_ids: vec![],
                badge: "推荐".to_owned(),
                features: vec!["支付成功即时开号".to_owned(), "支持全部媒体库".to_owned()],
                enabled: true,
                sort_order: 10,
                stock: 0,
                per_user_limit: 0,
            },
            SavePaymentProductRequest {
                id: Some("plan-renew-30d".to_owned()),
                name: "月卡续费（+30天）".to_owned(),
                description: "为已有账号延长 30 天有效期，宽限期封禁账号自动解封".to_owned(),
                product_type: "plan_renew".to_owned(),
                price_cents: 1500,
                currency: "CNY".to_owned(),
                duration_days: 30,
                group_id: String::new(),
                library_scope: "all".to_owned(),
                allowed_library_ids: vec![],
                badge: "续费".to_owned(),
                features: vec!["叠加现有到期时间".to_owned(), "自动解除到期封禁".to_owned()],
                enabled: true,
                sort_order: 20,
                stock: 0,
                per_user_limit: 0,
            },
            SavePaymentProductRequest {
                id: Some("points-topup-1000".to_owned()),
                name: "积分充值包（1000 积分）".to_owned(),
                description: "充值 1000 积分，可用于求片、商城兑换与抵扣".to_owned(),
                product_type: "points_topup".to_owned(),
                price_cents: 1000,
                currency: "CNY".to_owned(),
                duration_days: 1000,
                group_id: String::new(),
                library_scope: "all".to_owned(),
                allowed_library_ids: vec![],
                badge: "积分".to_owned(),
                features: vec!["支付后立即到账 1000 积分".to_owned()],
                enabled: true,
                sort_order: 30,
                stock: 0,
                per_user_limit: 0,
            },
        ];
        let mut count = 0;
        for item in defaults {
            self.save_product(item).await?;
            count += 1;
        }
        Ok(count)
    }

    pub async fn preview_discount(
        &self,
        product_id: &str,
        actor_user_id: Option<&str>,
        requested_points: i64,
    ) -> Result<PointsDiscountQuote, String> {
        let product = self
            .get_product(product_id)
            .await?
            .filter(|p| p.enabled != 0)
            .ok_or_else(|| "商品不存在或已下架".to_owned())?;
        let economy_settings = self.economy.settings().await;
        let available = match actor_user_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(uid) => {
                self.economy
                    .get_or_init_wallet(uid, "")
                    .await?
                    .balance_granules
            }
            None => 0,
        };
        Ok(calculate_points_discount(
            &economy_settings,
            product.price_cents,
            available,
            requested_points,
        ))
    }

    async fn reserve_stock(&self, product_id: &str) -> Result<bool, String> {
        let res = sqlx::query(
            "UPDATE payment_products
             SET reserved = reserved + 1, updated_at = CURRENT_TIMESTAMP
             WHERE id = ? AND stock > 0 AND (sold + reserved) < stock",
        )
        .bind(product_id)
        .execute(self.pool())
        .await
        .map_err(|err| format!("锁定商品库存失败: {err}"))?;
        Ok(res.rows_affected() > 0)
    }

    async fn release_stock(&self, product_id: &str) {
        let _ = sqlx::query(
            "UPDATE payment_products
             SET reserved = CASE WHEN reserved > 0 THEN reserved - 1 ELSE 0 END,
                 updated_at = CURRENT_TIMESTAMP
             WHERE id = ?",
        )
        .bind(product_id)
        .execute(self.pool())
        .await;
    }

    async fn convert_reserved_to_sold(&self, product_id: &str, was_reserved: bool) {
        if was_reserved {
            let _ = sqlx::query(
                "UPDATE payment_products
                 SET reserved = CASE WHEN reserved > 0 THEN reserved - 1 ELSE 0 END,
                     sold = sold + 1,
                     updated_at = CURRENT_TIMESTAMP
                 WHERE id = ?",
            )
            .bind(product_id)
            .execute(self.pool())
            .await;
        } else {
            let _ = sqlx::query(
                "UPDATE payment_products
                 SET sold = sold + 1, updated_at = CURRENT_TIMESTAMP
                 WHERE id = ?",
            )
            .bind(product_id)
            .execute(self.pool())
            .await;
        }
    }

    pub async fn create_order(
        &self,
        input: CreateOrderInput,
        actor_user_id: Option<&str>,
        actor_username: Option<&str>,
        client_ip: &str,
    ) -> Result<OrderCreatedResponse, String> {
        let settings = self.current_settings();
        let provider = settings.effective_provider();
        if provider == "disabled" {
            return Err("支付系统当前已关闭".to_owned());
        }
        let product = self
            .get_product(&input.product_id)
            .await?
            .filter(|p| p.enabled != 0)
            .ok_or_else(|| "商品不存在或已下架".to_owned())?;

        // Pending order limit check by actor or client IP.
        let pending_limit = settings.order_pending_limit.clamp(1, 50) as i64;
        if let Some(uid) = actor_user_id.map(str::trim).filter(|s| !s.is_empty()) {
            let (pending,): (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM payment_orders WHERE emby_user_id = ? AND pay_status = 'unpaid'",
            )
            .bind(uid)
            .fetch_one(self.pool())
            .await
            .unwrap_or((0,));
            if pending >= pending_limit {
                return Err(format!(
                    "您有 {pending} 笔未支付订单，请先完成或等待超时后再下单"
                ));
            }
        } else if !client_ip.trim().is_empty() {
            let (pending,): (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM payment_orders WHERE client_ip = ? AND pay_status = 'unpaid'",
            )
            .bind(client_ip.trim())
            .fetch_one(self.pool())
            .await
            .unwrap_or((0,));
            if pending >= pending_limit {
                return Err("当前 IP 未支付订单过多，请稍后再试".to_owned());
            }
        }

        // Resolve target user & provisioning payload by product_type.
        let mut target_user_id = String::new();
        let target_username;
        let mut provisioning_enc = String::new();

        match product.product_type.as_str() {
            "plan_new" => {
                let uname = input.username.trim();
                if !is_valid_plan_new_username(uname) {
                    return Err(
                        "用户名需为 3-32 位字母/数字/下划线/连字符，且不能使用保留名".to_owned(),
                    );
                }
                if input.password.len() < 6 || input.password.len() > 128 {
                    return Err("密码长度需在 6-128 个字符之间".to_owned());
                }
                if self.host.resolve_user_by_username(uname).await?.is_some() {
                    return Err(format!("用户名 `{uname}` 已被占用，请更换"));
                }
                let payload = ProvisioningPayload {
                    username: uname.to_owned(),
                    password: input.password.clone(),
                    display_name: if input.display_name.trim().is_empty() {
                        uname.to_owned()
                    } else {
                        input.display_name.trim().to_owned()
                    },
                };
                let key = self.current_provisioning_key();
                provisioning_enc = encrypt_provisioning_payload(&key, &payload)?;
                target_username = uname.to_owned();
            }
            "plan_renew" | "points_topup" | "group_upgrade" => {
                let resolved =
                    if let Some(uid) = actor_user_id.map(str::trim).filter(|s| !s.is_empty()) {
                        self.host.get_user(uid).await?
                    } else if !input.username.trim().is_empty() {
                        self.host
                            .resolve_user_by_username(input.username.trim())
                            .await?
                    } else {
                        return Err("请先登录或填写要充值的用户名".to_owned());
                    };
                let Some(user) = resolved else {
                    return Err("未找到目标用户，请核对用户名".to_owned());
                };
                if user.is_admin && product.product_type == "plan_renew" {
                    return Err("管理员账号无需续费".to_owned());
                }
                target_user_id = user.id;
                target_username = user.username;
            }
            other => return Err(format!("不支持的商品类型: {other}")),
        }

        // Per-user purchase limit check.
        if product.per_user_limit > 0 && !target_user_id.is_empty() {
            let (bought,): (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM payment_orders
                 WHERE product_id = ? AND emby_user_id = ? AND pay_status IN ('paid', 'unpaid')",
            )
            .bind(&product.id)
            .bind(&target_user_id)
            .fetch_one(self.pool())
            .await
            .unwrap_or((0,));
            if bought >= product.per_user_limit {
                return Err(format!("该商品每人限购 {} 次", product.per_user_limit));
            }
        }

        // Points discount (only for logged-in user buying for themselves, and not for points_topup).
        let economy_settings: EconomySettings = self.economy.settings().await;
        let can_use_points = input.use_points > 0
            && product.product_type != "points_topup"
            && actor_user_id.map(str::trim).is_some_and(|uid| {
                !uid.is_empty() && (target_user_id.is_empty() || uid == target_user_id)
            });

        let quote = if can_use_points {
            let uid = actor_user_id.unwrap_or("");
            let bal = self
                .economy
                .get_or_init_wallet(uid, actor_username.unwrap_or(&target_username))
                .await?
                .balance_granules;
            calculate_points_discount(
                &economy_settings,
                product.price_cents,
                bal,
                input.use_points,
            )
        } else {
            PointsDiscountQuote {
                requested_points: 0,
                applied_points: 0,
                discount_cents: 0,
                final_amount_cents: product.price_cents,
                available_balance: 0,
            }
        };

        let final_amount = quote.final_amount_cents;
        if final_amount > 0 {
            if !settings.is_provider_configured() {
                return Err(format!("支付渠道 `{provider}` 尚未配置密钥"));
            }
            let min_c = settings.min_amount_cents.max(1);
            let max_c = settings.max_amount_cents.max(min_c);
            if final_amount < min_c || final_amount > max_c {
                return Err(format!(
                    "实付金额 {} 元超出允许范围（{} - {} 元）",
                    cents_to_yuan(final_amount),
                    cents_to_yuan(min_c),
                    cents_to_yuan(max_c)
                ));
            }
        }

        // Reserve stock if finite.
        let stock_reserved = if product.stock > 0 {
            if !self.reserve_stock(&product.id).await? {
                return Err("商品库存不足".to_owned());
            }
            true
        } else {
            false
        };

        let order_id = generate_order_id();
        let query_token = generate_random_hex(24);
        let query_token_hash = hash_query_token(&query_token);

        // Hold points if applied.
        let mut points_held = false;
        if quote.applied_points > 0
            && let Some(uid) = actor_user_id.map(str::trim).filter(|s| !s.is_empty())
        {
            if let Err(err) = self
                .economy
                .apply_wallet_delta(
                    uid,
                    actor_username.unwrap_or(&target_username),
                    -quote.applied_points,
                    "order_points_hold",
                    "payment_order",
                    &order_id,
                    &order_id,
                    &format!("order-hold:{order_id}"),
                    &format!("订单抵扣冻结：{}", product.name),
                    actor_username.unwrap_or("user"),
                    false,
                )
                .await
            {
                if stock_reserved {
                    self.release_stock(&product.id).await;
                }
                return Err(err);
            }
            points_held = true;
        }

        let pay_type = if !input.pay_type.trim().is_empty() {
            input.pay_type.trim().to_ascii_lowercase()
        } else if provider == "epay" {
            settings.epay_pay_type.clone()
        } else {
            settings.xorpay_pay_type.clone()
        };
        let expire_seconds = settings.effective_expire_seconds();
        let expires_at = (Utc::now() + ChronoDuration::seconds(expire_seconds as i64)).to_rfc3339();
        let cashback_granules = if final_amount > 0 && product.product_type != "points_topup" {
            (final_amount * economy_settings.cashback_granules_per_yuan.max(0)) / 100
        } else {
            0
        };
        let entitlement_snapshot = EntitlementSnapshot {
            duration_days: product.duration_days,
            group_id: product.group_id.clone(),
            granules: if product.product_type == "points_topup" {
                if product.duration_days > 0 {
                    product.duration_days
                } else {
                    product.price_cents
                }
            } else {
                0
            },
        };
        let entitlement_json =
            serde_json::to_string(&entitlement_snapshot).unwrap_or_else(|_| "{}".to_owned());

        let mut provider_order_id = String::new();
        let mut qr_code = String::new();
        let mut pay_url = String::new();
        let public_base = self.resolve_public_base(&settings).await;

        if final_amount > 0 {
            let notify_url = if !public_base.is_empty() {
                format!("{public_base}/api/v1/public/plugins/{PLUGIN_ID}/webhook/{provider}")
            } else {
                String::new()
            };
            let return_url = if !public_base.is_empty() {
                format!("{public_base}/p/{PLUGIN_ID}/pay?orderId={order_id}&token={query_token}")
            } else {
                String::new()
            };
            let pay_req = CreatePayRequest {
                order_id: order_id.clone(),
                name: product.name.clone(),
                pay_type: pay_type.clone(),
                amount_cents: final_amount,
                notify_url,
                return_url,
                order_uid: target_user_id.clone(),
                more: product.id.clone(),
                expire_seconds,
            };

            let gateway_res: Result<(), String> = match provider.as_str() {
                "xorpay" => {
                    let client = XorPayClient::from_settings(&settings);
                    match client.create_order(&pay_req).await {
                        Ok(resp) => {
                            provider_order_id = resp.provider_order_id;
                            qr_code = resp.qr_code;
                            pay_url = resp.pay_url;
                            Ok(())
                        }
                        Err(err) => Err(err),
                    }
                }
                "epay" => {
                    match build_epay_pay_url(
                        &settings.epay_gateway_url,
                        &settings.epay_pid,
                        &settings.epay_key,
                        &pay_req,
                    ) {
                        Ok(url) => {
                            pay_url = url;
                            Ok(())
                        }
                        Err(err) => Err(err),
                    }
                }
                other => Err(format!("不支持的支付渠道: {other}")),
            };

            if let Err(err) = gateway_res {
                if stock_reserved {
                    self.release_stock(&product.id).await;
                }
                if points_held
                    && let Some(uid) = actor_user_id.map(str::trim).filter(|s| !s.is_empty())
                {
                    let _ = self
                        .economy
                        .apply_wallet_delta(
                            uid,
                            actor_username.unwrap_or(&target_username),
                            quote.applied_points,
                            "order_points_release",
                            "payment_order",
                            &order_id,
                            &order_id,
                            &format!("order-release-create-fail:{order_id}"),
                            "下单失败退回抵扣积分",
                            "system",
                            true,
                        )
                        .await;
                }
                return Err(err);
            }
        }

        let insert_res = sqlx::query(
            "INSERT INTO payment_orders (
                order_id, product_id, product_name, product_type, entitlement_snapshot_json,
                emby_user_id, emby_user_name, original_amount_cents, points_used,
                points_discount_cents, amount_cents, cashback_granules, points_held,
                currency, provider, pay_type, provider_order_id, pay_url, qr_code,
                pay_status, grant_status, query_token_hash, provisioning_payload_enc,
                client_ip, stock_reserved, expires_at
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'unpaid', 'none', ?, ?, ?, ?, ?)",
        )
        .bind(&order_id)
        .bind(&product.id)
        .bind(&product.name)
        .bind(&product.product_type)
        .bind(&entitlement_json)
        .bind(&target_user_id)
        .bind(&target_username)
        .bind(product.price_cents)
        .bind(quote.applied_points)
        .bind(quote.discount_cents)
        .bind(final_amount)
        .bind(cashback_granules)
        .bind(if points_held { 1 } else { 0 })
        .bind(&product.currency)
        .bind(if final_amount == 0 { "points" } else { &provider })
        .bind(if final_amount == 0 { "points" } else { &pay_type })
        .bind(&provider_order_id)
        .bind(&pay_url)
        .bind(&qr_code)
        .bind(&query_token_hash)
        .bind(&provisioning_enc)
        .bind(client_ip)
        .bind(if stock_reserved { 1 } else { 0 })
        .bind(&expires_at)
        .execute(self.pool())
        .await;

        if let Err(err) = insert_res {
            if stock_reserved {
                self.release_stock(&product.id).await;
            }
            if points_held && let Some(uid) = actor_user_id.map(str::trim).filter(|s| !s.is_empty())
            {
                let _ = self
                    .economy
                    .apply_wallet_delta(
                        uid,
                        actor_username.unwrap_or(&target_username),
                        quote.applied_points,
                        "order_points_release",
                        "payment_order",
                        &order_id,
                        &order_id,
                        &format!("order-release-db-fail:{order_id}"),
                        "订单落库失败退回积分",
                        "system",
                        true,
                    )
                    .await;
            }
            return Err(format!("创建订单失败: {err}"));
        }

        self.record_event(
            &order_id,
            "order_created",
            actor_username.unwrap_or("public"),
            &format!(
                "创建订单：{}，实付 {} 元",
                product.name,
                cents_to_yuan(final_amount)
            ),
            json!({
                "provider": provider,
                "amountCents": final_amount,
                "pointsUsed": quote.applied_points,
            }),
        )
        .await;

        if final_amount == 0 {
            self.mark_paid_and_fulfill(&order_id, "", "points_full", "system")
                .await?;
        }

        let order = self
            .get_order(&order_id)
            .await?
            .ok_or_else(|| "读取新建订单失败".to_owned())?;
        Ok(OrderCreatedResponse { order, query_token })
    }

    pub async fn get_order(&self, order_id: &str) -> Result<Option<PaymentOrderRow>, String> {
        sqlx::query_as::<_, PaymentOrderRow>(select_orders_sql!("WHERE order_id = ?"))
            .bind(order_id.trim())
            .fetch_optional(self.pool())
            .await
            .map_err(|err| format!("查询订单失败: {err}"))
    }

    pub async fn verify_public_order(
        &self,
        order_id: &str,
        query_token: &str,
    ) -> Result<PaymentOrderRow, String> {
        self.lookup_public_order(order_id, query_token)
            .await
            .map_err(|err| err.message())
    }

    /// Query-token gated order lookup used by the public checkout, keeping the
    /// "not found" and "bad token" outcomes distinguishable for HTTP mapping.
    pub async fn lookup_public_order(
        &self,
        order_id: &str,
        query_token: &str,
    ) -> Result<PaymentOrderRow, OrderAccessError> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT query_token_hash FROM payment_orders WHERE order_id = ?")
                .bind(order_id.trim())
                .fetch_optional(self.pool())
                .await
                .map_err(|err| OrderAccessError::Internal(format!("查询订单失败: {err}")))?;
        let Some((stored_hash,)) = row else {
            return Err(OrderAccessError::NotFound);
        };
        let provided_hash = hash_query_token(query_token);
        if !constant_time_eq_ascii_ignore_case(&stored_hash, &provided_hash) {
            return Err(OrderAccessError::Forbidden);
        }
        self.get_order(order_id)
            .await
            .map_err(OrderAccessError::Internal)?
            .ok_or(OrderAccessError::NotFound)
    }

    /// Actor-scoped order lookup for the user portal. Orders owned by other users
    /// are reported as not found so their existence is never revealed.
    pub async fn lookup_user_order(
        &self,
        order_id: &str,
        user_id: &str,
    ) -> Result<PaymentOrderRow, OrderAccessError> {
        let uid = user_id.trim();
        if uid.is_empty() {
            return Err(OrderAccessError::NotFound);
        }
        match self
            .get_order(order_id)
            .await
            .map_err(OrderAccessError::Internal)?
        {
            Some(order) if order.emby_user_id == uid => Ok(order),
            _ => Err(OrderAccessError::NotFound),
        }
    }

    /// Portal counterpart of [`Self::refresh_public_order`]: actively re-queries
    /// XorPay for the actor's own unpaid order, then returns the latest row.
    pub async fn refresh_user_order(
        &self,
        order_id: &str,
        user_id: &str,
    ) -> Result<PaymentOrderRow, OrderAccessError> {
        let order = self.lookup_user_order(order_id, user_id).await?;
        if order.pay_status == "unpaid" && order.provider == "xorpay" {
            let _ = self.resync_order(&order.order_id, "portal_poll").await;
        }
        self.get_order(&order.order_id)
            .await
            .map_err(OrderAccessError::Internal)?
            .ok_or(OrderAccessError::NotFound)
    }

    pub async fn refresh_public_order(
        &self,
        order_id: &str,
        query_token: &str,
    ) -> Result<PaymentOrderRow, String> {
        let order = self.verify_public_order(order_id, query_token).await?;
        if order.pay_status == "unpaid" && order.provider == "xorpay" {
            let _ = self.resync_order(&order.order_id, "public_poll").await;
        }
        self.get_order(&order.order_id)
            .await?
            .ok_or_else(|| "订单不存在".to_owned())
    }

    pub async fn handle_xorpay_notify(
        &self,
        params: &BTreeMap<String, String>,
    ) -> Result<String, String> {
        let settings = self.current_settings();
        let verified = verify_xorpay_notify_params(params, &settings.xorpay_app_secret)?;
        let order = self
            .get_order(&verified.order_id)
            .await?
            .ok_or_else(|| format!("订单不存在: {}", verified.order_id))?;
        if order.provider != "xorpay" {
            return Err("订单支付渠道不匹配".to_owned());
        }
        if verified.pay_price_cents != order.amount_cents {
            self.record_event(
                &order.order_id,
                "webhook_amount_mismatch",
                "xorpay_webhook",
                "回调金额与订单应付金额不一致，已拒绝",
                json!({
                    "expectedCents": order.amount_cents,
                    "receivedCents": verified.pay_price_cents,
                }),
            )
            .await;
            return Err("回调金额校验失败".to_owned());
        }
        if order.pay_status == "paid" || order.pay_status == "refunded" {
            return Ok("already_processed".to_owned());
        }
        self.mark_paid_and_fulfill(
            &order.order_id,
            &verified.provider_order_id,
            "xorpay_webhook",
            "xorpay_webhook",
        )
        .await?;
        Ok("ok".to_owned())
    }

    pub async fn handle_epay_notify(
        &self,
        params: &BTreeMap<String, String>,
    ) -> Result<String, String> {
        let settings = self.current_settings();
        let verified = verify_epay_notify_params(params, &settings.epay_key)?;
        if !verified.trade_status.eq_ignore_ascii_case("TRADE_SUCCESS") {
            return Ok("ignored_status".to_owned());
        }
        let order = self
            .get_order(&verified.out_trade_no)
            .await?
            .ok_or_else(|| format!("订单不存在: {}", verified.out_trade_no))?;
        if order.provider != "epay" {
            return Err("订单支付渠道不匹配".to_owned());
        }
        if verified.money_cents != order.amount_cents {
            self.record_event(
                &order.order_id,
                "webhook_amount_mismatch",
                "epay_webhook",
                "EPay 回调金额与订单应付金额不一致，已拒绝",
                json!({
                    "expectedCents": order.amount_cents,
                    "receivedCents": verified.money_cents,
                }),
            )
            .await;
            return Err("回调金额校验失败".to_owned());
        }
        if order.pay_status == "paid" || order.pay_status == "refunded" {
            return Ok("already_processed".to_owned());
        }
        self.mark_paid_and_fulfill(
            &order.order_id,
            &verified.trade_no,
            "epay_webhook",
            "epay_webhook",
        )
        .await?;
        Ok("success".to_owned())
    }

    pub async fn mark_paid_and_fulfill(
        &self,
        order_id: &str,
        provider_order_id: &str,
        verify_source: &str,
        actor: &str,
    ) -> Result<PaymentOrderRow, String> {
        let order = self
            .get_order(order_id)
            .await?
            .ok_or_else(|| "订单不存在".to_owned())?;
        if order.pay_status == "paid" {
            if order.grant_status != "granted" {
                let _ = self.fulfill_order(order_id, actor).await;
            }
            return self
                .get_order(order_id)
                .await?
                .ok_or_else(|| "订单不存在".to_owned());
        }

        let is_late = order.pay_status == "expired" || order.pay_status == "closed";
        let updated = sqlx::query(
            "UPDATE payment_orders
             SET pay_status = 'paid',
                 provider_order_id = CASE WHEN ? != '' THEN ? ELSE provider_order_id END,
                 verify_source = ?,
                 late_payment = CASE WHEN ? THEN 1 ELSE late_payment END,
                 paid_at = CURRENT_TIMESTAMP,
                 updated_at = CURRENT_TIMESTAMP
             WHERE order_id = ? AND pay_status IN ('unpaid', 'expired', 'closed')",
        )
        .bind(provider_order_id.trim())
        .bind(provider_order_id.trim())
        .bind(verify_source)
        .bind(is_late)
        .bind(order_id)
        .execute(self.pool())
        .await
        .map_err(|err| format!("更新订单支付状态失败: {err}"))?;

        if updated.rows_affected() > 0 {
            self.record_event(
                order_id,
                if is_late {
                    "late_payment_confirmed"
                } else {
                    "payment_confirmed"
                },
                actor,
                &format!("支付已确认（来源：{verify_source}）"),
                json!({ "providerOrderId": provider_order_id, "latePayment": is_late }),
            )
            .await;

            if is_late {
                let _ = self
                    .host
                    .send_notification(HostNotificationsSendRequest {
                        event_type: Some("PAYMENT_ANOMALY".to_owned()),
                        title: format!("检测到超时迟付订单 {order_id}"),
                        content: format!(
                            "订单 {order_id}（{}，{} 元）在过期后收到支付确认，已自动执行履约。",
                            order.product_name,
                            cents_to_yuan(order.amount_cents)
                        ),
                        image_url: None,
                        detail_url: None,
                        dedupe_key: Some(format!("late-payment:{order_id}")),
                    })
                    .await;
            }
        }

        let _ = self.fulfill_order(order_id, actor).await;
        self.get_order(order_id)
            .await?
            .ok_or_else(|| "订单不存在".to_owned())
    }

    pub async fn fulfill_order(
        &self,
        order_id: &str,
        actor: &str,
    ) -> Result<PaymentOrderRow, String> {
        let claimed = sqlx::query(
            "UPDATE payment_orders
             SET grant_status = 'granting',
                 grant_attempts = grant_attempts + 1,
                 updated_at = CURRENT_TIMESTAMP
             WHERE order_id = ? AND pay_status = 'paid' AND grant_status IN ('none', 'failed')",
        )
        .bind(order_id)
        .execute(self.pool())
        .await
        .map_err(|err| format!("锁定订单履约状态失败: {err}"))?;

        if claimed.rows_affected() == 0 {
            return self
                .get_order(order_id)
                .await?
                .ok_or_else(|| "订单不存在".to_owned());
        }

        let order = self
            .get_order(order_id)
            .await?
            .ok_or_else(|| "订单不存在".to_owned())?;
        let snapshot: EntitlementSnapshot = serde_json::from_str(&order.entitlement_snapshot_json)
            .unwrap_or(EntitlementSnapshot {
                duration_days: 0,
                group_id: String::new(),
                granules: 0,
            });

        let fulfill_res: Result<(String, String, Value), String> = match order.product_type.as_str()
        {
            "plan_new" => {
                let (enc,): (String,) = sqlx::query_as(
                    "SELECT provisioning_payload_enc FROM payment_orders WHERE order_id = ?",
                )
                .bind(order_id)
                .fetch_one(self.pool())
                .await
                .map_err(|err| format!("读取开号凭据失败: {err}"))?;
                if enc.trim().is_empty() {
                    Err("缺少加密开号凭据，无法自动创建账号".to_owned())
                } else {
                    let key = self.current_provisioning_key();
                    let payload = decrypt_provisioning_payload(&key, &enc)?;
                    let expires_at = if snapshot.duration_days > 0 {
                        Some(extend_expiry_timestamp(None, snapshot.duration_days))
                    } else {
                        None
                    };
                    let created = self
                        .host
                        .create_user(HostUsersCreateRequest {
                            username: payload.username.clone(),
                            password: payload.password,
                            display_name: Some(payload.display_name),
                            expires_at,
                            group_id: if snapshot.group_id.trim().is_empty() {
                                None
                            } else {
                                Some(snapshot.group_id.clone())
                            },
                        })
                        .await?;
                    Ok((
                        created.id.clone(),
                        created.username.clone(),
                        json!({
                            "action": "create_user",
                            "userId": created.id,
                            "username": created.username,
                            "expiresAt": created.expires_at,
                        }),
                    ))
                }
            }
            "plan_renew" => {
                let user = self
                    .host
                    .get_user(&order.emby_user_id)
                    .await?
                    .ok_or_else(|| "目标用户不存在".to_owned())?;
                let next_exp =
                    extend_expiry_timestamp(user.expires_at, snapshot.duration_days.max(1));
                let updated = self
                    .host
                    .set_expiration(HostUsersSetExpirationRequest {
                        user_id: user.id.clone(),
                        expires_at: Some(next_exp),
                    })
                    .await?;
                if updated.is_disabled
                    && updated.disabled_reason.as_deref() == Some(BAN_REASON_EXPIRED_GRACE)
                {
                    let _ = self
                        .host
                        .set_ban_state(HostUsersSetBanStateRequest {
                            user_id: user.id.clone(),
                            disabled: false,
                            reason: None,
                            message: None,
                        })
                        .await;
                }
                let _ = sqlx::query(
                    "UPDATE user_wallets SET grace_started_at = NULL, updated_at = CURRENT_TIMESTAMP WHERE user_id = ?",
                )
                .bind(&user.id)
                .execute(self.pool())
                .await;
                Ok((
                    updated.id.clone(),
                    updated.username.clone(),
                    json!({
                        "action": "renew_expiration",
                        "userId": updated.id,
                        "expiresAt": updated.expires_at,
                        "addedDays": snapshot.duration_days.max(1),
                    }),
                ))
            }
            "points_topup" => {
                let granules = snapshot.granules.max(1);
                let (bal, _) = self
                    .economy
                    .apply_wallet_delta(
                        &order.emby_user_id,
                        &order.emby_user_name,
                        granules,
                        "points_topup",
                        "payment_order",
                        &order.order_id,
                        &order.order_id,
                        &format!("order-topup:{}", order.order_id),
                        &format!("购买积分包：{}", order.product_name),
                        actor,
                        false,
                    )
                    .await?;
                Ok((
                    order.emby_user_id.clone(),
                    order.emby_user_name.clone(),
                    json!({
                        "action": "points_topup",
                        "granulesAdded": granules,
                        "balanceAfter": bal,
                    }),
                ))
            }
            "group_upgrade" => {
                let uid = order.emby_user_id.clone();
                let updated = self
                    .host
                    .set_group(HostUsersSetGroupRequest {
                        user_id: uid.clone(),
                        group_id: if snapshot.group_id.trim().is_empty() {
                            None
                        } else {
                            Some(snapshot.group_id.clone())
                        },
                    })
                    .await?;
                if snapshot.duration_days > 0 {
                    let next_exp =
                        extend_expiry_timestamp(updated.expires_at, snapshot.duration_days);
                    let _ = self
                        .host
                        .set_expiration(HostUsersSetExpirationRequest {
                            user_id: uid.clone(),
                            expires_at: Some(next_exp),
                        })
                        .await;
                }
                let _ = self
                    .economy
                    .set_membership_tier(&uid, &snapshot.group_id)
                    .await;
                Ok((
                    updated.id.clone(),
                    updated.username.clone(),
                    json!({
                        "action": "group_upgrade",
                        "groupId": snapshot.group_id,
                    }),
                ))
            }
            other => Err(format!("未知商品类型: {other}")),
        };

        match fulfill_res {
            Ok((user_id, username, result_val)) => {
                // Cashback granules if configured.
                if order.cashback_granules > 0 && !user_id.trim().is_empty() {
                    let _ = self
                        .economy
                        .apply_wallet_delta(
                            &user_id,
                            &username,
                            order.cashback_granules,
                            "order_cashback",
                            "payment_order",
                            &order.order_id,
                            &order.order_id,
                            &format!("order-cashback:{}", order.order_id),
                            &format!("订单返现积分：{}", order.product_name),
                            "system",
                            false,
                        )
                        .await;
                }

                self.convert_reserved_to_sold(&order.product_id, order.stock_reserved != 0)
                    .await;

                // Wipe provisioning_payload_enc after successful account creation.
                let _ = sqlx::query(
                    "UPDATE payment_orders
                     SET emby_user_id = CASE WHEN ? != '' THEN ? ELSE emby_user_id END,
                         emby_user_name = CASE WHEN ? != '' THEN ? ELSE emby_user_name END,
                         grant_status = 'granted',
                         grant_result_json = ?,
                         last_error = '',
                         provisioning_payload_enc = '',
                         stock_reserved = 0,
                         points_held = 0,
                         granted_at = CURRENT_TIMESTAMP,
                         updated_at = CURRENT_TIMESTAMP
                     WHERE order_id = ?",
                )
                .bind(&user_id)
                .bind(&user_id)
                .bind(&username)
                .bind(&username)
                .bind(result_val.to_string())
                .bind(order_id)
                .execute(self.pool())
                .await;

                self.record_event(
                    order_id,
                    "grant_succeeded",
                    actor,
                    "权益发放成功",
                    result_val,
                )
                .await;
            }
            Err(err) => {
                let _ = sqlx::query(
                    "UPDATE payment_orders
                     SET grant_status = 'failed',
                         last_error = ?,
                         updated_at = CURRENT_TIMESTAMP
                     WHERE order_id = ?",
                )
                .bind(&err)
                .bind(order_id)
                .execute(self.pool())
                .await;

                self.record_event(
                    order_id,
                    "grant_failed",
                    actor,
                    &err,
                    json!({ "error": err }),
                )
                .await;

                let _ = self
                    .host
                    .send_notification(HostNotificationsSendRequest {
                        event_type: Some("PAYMENT_GRANT_FAILED".to_owned()),
                        title: format!("订单履约失败：{order_id}"),
                        content: format!(
                            "已支付订单 {order_id}（{}）发放权益失败：{err}，请到支付控制台重试发放。",
                            order.product_name
                        ),
                        image_url: None,
                        detail_url: None,
                        dedupe_key: Some(format!("grant-fail:{order_id}:{}", order.grant_attempts + 1)),
                    })
                    .await;
                return Err(err);
            }
        }

        self.get_order(order_id)
            .await?
            .ok_or_else(|| "订单不存在".to_owned())
    }

    pub async fn list_orders(
        &self,
        user_id: Option<&str>,
        pay_status: Option<&str>,
        grant_status: Option<&str>,
        search: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<PaymentOrderRow>, i64), String> {
        let limit = limit.clamp(1, 200);
        let offset = offset.max(0);
        let uid = user_id.map(str::trim).unwrap_or("");
        let ps = pay_status.map(str::trim).unwrap_or("");
        let gs = grant_status.map(str::trim).unwrap_or("");
        let q = search.map(str::trim).unwrap_or("");
        let like = format!("%{q}%");

        let (total,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM payment_orders
             WHERE (? = '' OR emby_user_id = ?)
               AND (? = '' OR pay_status = ?)
               AND (? = '' OR grant_status = ?)
               AND (? = '' OR order_id LIKE ? OR emby_user_name LIKE ? OR product_name LIKE ?)",
        )
        .bind(uid)
        .bind(uid)
        .bind(ps)
        .bind(ps)
        .bind(gs)
        .bind(gs)
        .bind(q)
        .bind(&like)
        .bind(&like)
        .bind(&like)
        .fetch_one(self.pool())
        .await
        .map_err(|err| format!("统计订单总数失败: {err}"))?;

        let rows = sqlx::query_as::<_, PaymentOrderRow>(select_orders_sql!(
            "WHERE (? = '' OR emby_user_id = ?)
               AND (? = '' OR pay_status = ?)
               AND (? = '' OR grant_status = ?)
               AND (? = '' OR order_id LIKE ? OR emby_user_name LIKE ? OR product_name LIKE ?)
             ORDER BY created_at DESC LIMIT ? OFFSET ?"
        ))
        .bind(uid)
        .bind(uid)
        .bind(ps)
        .bind(ps)
        .bind(gs)
        .bind(gs)
        .bind(q)
        .bind(&like)
        .bind(&like)
        .bind(&like)
        .bind(limit)
        .bind(offset)
        .fetch_all(self.pool())
        .await
        .map_err(|err| format!("查询订单列表失败: {err}"))?;
        Ok((rows, total))
    }

    pub async fn list_order_events(&self, order_id: &str) -> Result<Vec<PaymentEventRow>, String> {
        sqlx::query_as::<_, PaymentEventRow>(
            "SELECT id, order_id, event_type, actor, message, payload_json, created_at
             FROM payment_events WHERE order_id = ? ORDER BY id DESC LIMIT 100",
        )
        .bind(order_id.trim())
        .fetch_all(self.pool())
        .await
        .map_err(|err| format!("查询订单事件失败: {err}"))
    }

    pub async fn resync_order(
        &self,
        order_id: &str,
        operator: &str,
    ) -> Result<PaymentOrderRow, String> {
        let order = self
            .get_order(order_id)
            .await?
            .ok_or_else(|| "订单不存在".to_owned())?;
        if order.provider != "xorpay" {
            return Err("仅 XorPay 渠道支持主动查单同步".to_owned());
        }
        let settings = self.current_settings();
        let client = XorPayClient::from_settings(&settings);
        let remote = client.query_order(&order.order_id).await?;
        self.record_event(
            &order.order_id,
            "remote_resync",
            operator,
            &format!("查单结果：{}", remote.status),
            json!({ "status": remote.status, "rawStatus": remote.raw_status }),
        )
        .await;
        match remote.status.as_str() {
            REMOTE_STATUS_PAID => {
                self.mark_paid_and_fulfill(
                    &order.order_id,
                    &remote.provider_order_id,
                    "xorpay_query",
                    operator,
                )
                .await
            }
            REMOTE_STATUS_EXPIRED if order.pay_status == "unpaid" => {
                self.expire_unpaid_order(&order, "remote_expired").await?;
                self.get_order(&order.order_id)
                    .await?
                    .ok_or_else(|| "订单不存在".to_owned())
            }
            _ => Ok(order),
        }
    }

    pub async fn close_order(
        &self,
        order_id: &str,
        operator: &str,
        reason: &str,
    ) -> Result<PaymentOrderRow, String> {
        let order = self
            .get_order(order_id)
            .await?
            .ok_or_else(|| "订单不存在".to_owned())?;
        if order.pay_status != "unpaid" {
            return Err("仅未支付订单可以关闭".to_owned());
        }
        self.release_order_holds(&order, "closed", operator, reason)
            .await?;
        self.get_order(order_id)
            .await?
            .ok_or_else(|| "订单不存在".to_owned())
    }

    async fn expire_unpaid_order(
        &self,
        order: &PaymentOrderRow,
        reason: &str,
    ) -> Result<(), String> {
        self.release_order_holds(order, "expired", "system", reason)
            .await
    }

    async fn release_order_holds(
        &self,
        order: &PaymentOrderRow,
        new_status: &str,
        actor: &str,
        reason: &str,
    ) -> Result<(), String> {
        let updated = sqlx::query(
            "UPDATE payment_orders
             SET pay_status = ?,
                 stock_reserved = 0,
                 points_held = 0,
                 provisioning_payload_enc = '',
                 updated_at = CURRENT_TIMESTAMP
             WHERE order_id = ? AND pay_status = 'unpaid'",
        )
        .bind(new_status)
        .bind(&order.order_id)
        .execute(self.pool())
        .await
        .map_err(|err| format!("更新订单状态失败: {err}"))?;
        if updated.rows_affected() == 0 {
            return Ok(());
        }
        if order.stock_reserved != 0 {
            self.release_stock(&order.product_id).await;
        }
        if order.points_held != 0 && order.points_used > 0 && !order.emby_user_id.trim().is_empty()
        {
            let _ = self
                .economy
                .apply_wallet_delta(
                    &order.emby_user_id,
                    &order.emby_user_name,
                    order.points_used,
                    "order_points_release",
                    "payment_order",
                    &order.order_id,
                    &order.order_id,
                    &format!("order-release:{}:{}", new_status, order.order_id),
                    &format!("订单{new_status}退回冻结积分"),
                    actor,
                    true,
                )
                .await;
        }
        self.record_event(
            &order.order_id,
            &format!("order_{new_status}"),
            actor,
            if reason.trim().is_empty() {
                new_status
            } else {
                reason
            },
            json!({}),
        )
        .await;
        Ok(())
    }

    pub async fn refund_order(
        &self,
        order_id: &str,
        operator: &str,
        input: RefundOrderInput,
    ) -> Result<PaymentRefundRow, String> {
        let settings = self.current_settings();
        let order = self
            .get_order(order_id)
            .await?
            .ok_or_else(|| "订单不存在".to_owned())?;
        if order.pay_status != "paid" {
            return Err("仅已支付订单支持退款".to_owned());
        }
        if !settings.refund_enabled && !input.manual_only {
            return Err("当前配置未开启自动退款，请在支付设置中开启或选择人工登记退款".to_owned());
        }

        let refund_id = generate_refund_id();
        let mut provider_raw = String::new();
        if order.amount_cents > 0 && order.provider == "xorpay" && !input.manual_only {
            let client = XorPayClient::from_settings(&settings);
            let resp = client
                .refund(&order.provider_order_id, order.amount_cents)
                .await?;
            provider_raw = resp.raw;
        }

        // Restore points used during purchase & clawback cashback granules.
        if order.points_used > 0 && !order.emby_user_id.trim().is_empty() {
            let _ = self
                .economy
                .apply_wallet_delta(
                    &order.emby_user_id,
                    &order.emby_user_name,
                    order.points_used,
                    "order_refund_points_restore",
                    "payment_refund",
                    &refund_id,
                    &order.order_id,
                    &format!("refund-restore-pts:{refund_id}"),
                    "订单退款返还抵扣积分",
                    operator,
                    true,
                )
                .await;
        }
        if order.cashback_granules > 0 && !order.emby_user_id.trim().is_empty() {
            let _ = self
                .economy
                .apply_wallet_delta(
                    &order.emby_user_id,
                    &order.emby_user_name,
                    -order.cashback_granules,
                    "order_refund_cashback_clawback",
                    "payment_refund",
                    &refund_id,
                    &order.order_id,
                    &format!("refund-clawback-cb:{refund_id}"),
                    "订单退款扣回返现积分",
                    operator,
                    true,
                )
                .await;
        }

        // Optional entitlement revocation.
        let mut revoke_result = json!({ "revoked": false });
        if input.revoke_entitlement
            && order.grant_status == "granted"
            && !order.emby_user_id.is_empty()
        {
            let snapshot: EntitlementSnapshot = serde_json::from_str(
                &order.entitlement_snapshot_json,
            )
            .unwrap_or(EntitlementSnapshot {
                duration_days: 0,
                group_id: String::new(),
                granules: 0,
            });
            match order.product_type.as_str() {
                "points_topup" if snapshot.granules > 0 => {
                    let _ = self
                        .economy
                        .apply_wallet_delta(
                            &order.emby_user_id,
                            &order.emby_user_name,
                            -snapshot.granules,
                            "order_refund_topup_clawback",
                            "payment_refund",
                            &refund_id,
                            &order.order_id,
                            &format!("refund-clawback-topup:{refund_id}"),
                            "积分充值退款扣回",
                            operator,
                            true,
                        )
                        .await;
                    revoke_result =
                        json!({ "revoked": true, "deductedGranules": snapshot.granules });
                }
                "plan_renew" if snapshot.duration_days > 0 => {
                    if let Ok(Some(user)) = self.host.get_user(&order.emby_user_id).await {
                        let next = user
                            .expires_at
                            .map(|exp| exp - snapshot.duration_days * 86_400);
                        let _ = self
                            .host
                            .set_expiration(HostUsersSetExpirationRequest {
                                user_id: user.id,
                                expires_at: next,
                            })
                            .await;
                        revoke_result =
                            json!({ "revoked": true, "reducedDays": snapshot.duration_days });
                    }
                }
                "plan_new" => {
                    let _ = self
                        .host
                        .set_ban_state(HostUsersSetBanStateRequest {
                            user_id: order.emby_user_id.clone(),
                            disabled: true,
                            reason: Some("order_refunded".to_owned()),
                            message: Some("关联开号订单已退款，账号已停用".to_owned()),
                        })
                        .await;
                    revoke_result = json!({ "revoked": true, "disabledUser": true });
                }
                _ => {}
            }
        }

        sqlx::query(
            "INSERT INTO payment_refunds (
                id, order_id, provider, provider_order_id, amount_cents, status,
                revoke_entitlement, revoke_result_json, reason, operator, provider_raw
             ) VALUES (?, ?, ?, ?, ?, 'succeeded', ?, ?, ?, ?, ?)",
        )
        .bind(&refund_id)
        .bind(&order.order_id)
        .bind(&order.provider)
        .bind(&order.provider_order_id)
        .bind(order.amount_cents)
        .bind(if input.revoke_entitlement { 1 } else { 0 })
        .bind(revoke_result.to_string())
        .bind(input.reason.trim())
        .bind(operator)
        .bind(&provider_raw)
        .execute(self.pool())
        .await
        .map_err(|err| format!("保存退款记录失败: {err}"))?;

        let _ = sqlx::query(
            "UPDATE payment_orders
             SET pay_status = 'refunded',
                 refunded_cents = amount_cents,
                 updated_at = CURRENT_TIMESTAMP
             WHERE order_id = ?",
        )
        .bind(&order.order_id)
        .execute(self.pool())
        .await;

        self.record_event(
            &order.order_id,
            "order_refunded",
            operator,
            &format!(
                "已退款 {} 元（{}）",
                cents_to_yuan(order.amount_cents),
                input.reason.trim()
            ),
            revoke_result,
        )
        .await;

        sqlx::query_as::<_, PaymentRefundRow>(
            "SELECT id, order_id, provider, provider_order_id, amount_cents, status,
                    revoke_entitlement, revoke_result_json, reason, operator, created_at, updated_at
             FROM payment_refunds WHERE id = ?",
        )
        .bind(&refund_id)
        .fetch_one(self.pool())
        .await
        .map_err(|err| format!("读取退款记录失败: {err}"))
    }

    pub async fn run_reconcile_pass(&self) -> Result<ReconcileSummary, String> {
        let mut summary = ReconcileSummary {
            expired_orders: 0,
            synced_paid: 0,
            synced_expired: 0,
            queried_remote: 0,
            errors: 0,
        };
        let now_iso = Utc::now().to_rfc3339();
        let overdue = sqlx::query_as::<_, PaymentOrderRow>(select_orders_sql!(
            "WHERE pay_status = 'unpaid' AND expires_at < ?
             ORDER BY created_at ASC LIMIT 100"
        ))
        .bind(&now_iso)
        .fetch_all(self.pool())
        .await
        .map_err(|err| format!("查询超时订单失败: {err}"))?;
        for order in overdue {
            if self
                .expire_unpaid_order(&order, "expired_timeout")
                .await
                .is_ok()
            {
                summary.expired_orders += 1;
            } else {
                summary.errors += 1;
            }
        }

        let settings = self.current_settings();
        if settings.effective_provider() == "xorpay" && settings.is_provider_configured() {
            let client = XorPayClient::from_settings(&settings);
            let pending = sqlx::query_as::<_, PaymentOrderRow>(select_orders_sql!(
                "WHERE pay_status = 'unpaid' AND provider = 'xorpay'
                 ORDER BY created_at DESC LIMIT 20"
            ))
            .fetch_all(self.pool())
            .await
            .unwrap_or_default();
            for order in pending {
                summary.queried_remote += 1;
                match client.query_order(&order.order_id).await {
                    Ok(remote) if remote.status == REMOTE_STATUS_PAID => {
                        if self
                            .mark_paid_and_fulfill(
                                &order.order_id,
                                &remote.provider_order_id,
                                "reconcile_query",
                                "reconcile",
                            )
                            .await
                            .is_ok()
                        {
                            summary.synced_paid += 1;
                        } else {
                            summary.errors += 1;
                        }
                    }
                    Ok(remote) if remote.status == REMOTE_STATUS_EXPIRED => {
                        if self
                            .expire_unpaid_order(&order, "reconcile_expired")
                            .await
                            .is_ok()
                        {
                            summary.synced_expired += 1;
                        }
                    }
                    Ok(_) => {}
                    Err(_) => summary.errors += 1,
                }
            }
        }
        Ok(summary)
    }

    pub async fn list_anomalies(&self) -> Result<Vec<PaymentOrderRow>, String> {
        sqlx::query_as::<_, PaymentOrderRow>(select_orders_sql!(
            "WHERE (pay_status = 'paid' AND grant_status != 'granted')
                OR late_payment = 1
             ORDER BY updated_at DESC LIMIT 100"
        ))
        .fetch_all(self.pool())
        .await
        .map_err(|err| format!("查询异常订单失败: {err}"))
    }

    pub async fn repair_stock(&self) -> Result<Vec<StockRepairItem>, String> {
        let products = self.list_products(false).await?;
        let mut repaired = Vec::new();
        for p in products {
            let (actual_reserved,): (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM payment_orders
                 WHERE product_id = ? AND pay_status = 'unpaid' AND stock_reserved = 1",
            )
            .bind(&p.id)
            .fetch_one(self.pool())
            .await
            .unwrap_or((0,));
            let (actual_sold,): (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM payment_orders
                 WHERE product_id = ? AND pay_status = 'paid' AND grant_status = 'granted'",
            )
            .bind(&p.id)
            .fetch_one(self.pool())
            .await
            .unwrap_or((0,));
            if actual_reserved != p.reserved || actual_sold != p.sold {
                let _ = sqlx::query(
                    "UPDATE payment_products SET reserved = ?, sold = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
                )
                .bind(actual_reserved)
                .bind(actual_sold)
                .bind(&p.id)
                .execute(self.pool())
                .await;
                repaired.push(StockRepairItem {
                    product_id: p.id,
                    product_name: p.name,
                    old_reserved: p.reserved,
                    new_reserved: actual_reserved,
                    old_sold: p.sold,
                    new_sold: actual_sold,
                });
            }
        }
        Ok(repaired)
    }

    pub async fn export_reconcile_csv(&self, days: i64) -> Result<String, String> {
        let since = (Utc::now() - ChronoDuration::days(days.clamp(1, 365))).to_rfc3339();
        let rows = sqlx::query_as::<_, PaymentOrderRow>(select_orders_sql!(
            "WHERE created_at >= ?
             ORDER BY created_at DESC LIMIT 2000"
        ))
        .bind(since)
        .fetch_all(self.pool())
        .await
        .map_err(|err| format!("导出对账 CSV 失败: {err}"))?;

        let mut csv = String::from(
            "order_id,product_name,product_type,username,provider,original_yuan,points_used,amount_yuan,pay_status,grant_status,verify_source,late_payment,created_at,paid_at\n",
        );
        for r in rows {
            let cols = [
                csv_safe_cell(&r.order_id),
                csv_safe_cell(&r.product_name),
                csv_safe_cell(&r.product_type),
                csv_safe_cell(&r.emby_user_name),
                csv_safe_cell(&r.provider),
                cents_to_yuan(r.original_amount_cents),
                r.points_used.to_string(),
                cents_to_yuan(r.amount_cents),
                csv_safe_cell(&r.pay_status),
                csv_safe_cell(&r.grant_status),
                csv_safe_cell(&r.verify_source),
                r.late_payment.to_string(),
                csv_safe_cell(&r.created_at),
                csv_safe_cell(r.paid_at.as_deref().unwrap_or("")),
            ];
            csv.push_str(&cols.join(","));
            csv.push('\n');
        }
        Ok(csv)
    }

    pub async fn payment_stats(&self) -> Result<PaymentStats, String> {
        let (total_orders, paid_orders, unpaid_orders, refunded_orders, failed_grant_orders): (
            i64,
            i64,
            i64,
            i64,
            i64,
        ) = sqlx::query_as(
            "SELECT
                COUNT(*),
                COALESCE(SUM(CASE WHEN pay_status = 'paid' THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN pay_status = 'unpaid' THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN pay_status = 'refunded' THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN pay_status = 'paid' AND grant_status = 'failed' THEN 1 ELSE 0 END), 0)
             FROM payment_orders",
        )
        .fetch_one(self.pool())
        .await
        .unwrap_or((0, 0, 0, 0, 0));

        let (total_revenue_cents, total_refunded_cents): (i64, i64) = sqlx::query_as(
            "SELECT
                COALESCE(SUM(CASE WHEN pay_status = 'paid' THEN amount_cents ELSE 0 END), 0),
                COALESCE(SUM(refunded_cents), 0)
             FROM payment_orders",
        )
        .fetch_one(self.pool())
        .await
        .unwrap_or((0, 0));

        let today_prefix = format!("{}%", Utc::now().date_naive().format("%Y-%m-%d"));
        let (today_revenue_cents,): (i64,) = sqlx::query_as(
            "SELECT COALESCE(SUM(amount_cents), 0) FROM payment_orders
             WHERE pay_status = 'paid' AND paid_at LIKE ?",
        )
        .bind(today_prefix)
        .fetch_one(self.pool())
        .await
        .unwrap_or((0,));

        Ok(PaymentStats {
            total_orders,
            paid_orders,
            unpaid_orders,
            refunded_orders,
            failed_grant_orders,
            total_revenue_cents,
            total_refunded_cents,
            today_revenue_cents,
        })
    }

    pub async fn readiness_check(&self) -> Result<ReadinessCheck, String> {
        let settings = self.current_settings();
        let provider = settings.effective_provider();
        let provider_configured = settings.is_provider_configured();
        let base = self.resolve_public_base(&settings).await;
        let (notify_status, notify_message) = inspect_notify_url(&base);
        let xorpay_webhook_url = if base.is_empty() {
            format!("/api/v1/public/plugins/{PLUGIN_ID}/webhook/xorpay")
        } else {
            format!("{base}/api/v1/public/plugins/{PLUGIN_ID}/webhook/xorpay")
        };
        let epay_webhook_url = if base.is_empty() {
            format!("/api/v1/public/plugins/{PLUGIN_ID}/webhook/epay")
        } else {
            format!("{base}/api/v1/public/plugins/{PLUGIN_ID}/webhook/epay")
        };
        let public_pay_url = if base.is_empty() {
            format!("/p/{PLUGIN_ID}/pay")
        } else {
            format!("{base}/p/{PLUGIN_ID}/pay")
        };
        let (active_products,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM payment_products WHERE deleted_at IS NULL AND enabled = 1",
        )
        .fetch_one(self.pool())
        .await
        .unwrap_or((0,));

        Ok(ReadinessCheck {
            ready: provider != "disabled"
                && provider_configured
                && active_products > 0
                && notify_status != "invalid",
            provider,
            provider_configured,
            notify_base_url: base,
            notify_status: notify_status.to_owned(),
            notify_message,
            xorpay_webhook_url,
            epay_webhook_url,
            public_pay_url,
            active_products,
        })
    }
}
