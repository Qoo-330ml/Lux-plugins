//! Economy, wallet ledger, check-in, points shop, coupons, grace-period expiry worker, and
//! `quota.charge_hook` RPC implementation for `org.lux.payment-economy`.

use std::sync::Arc;

use chrono::{Datelike as _, Duration as ChronoDuration, NaiveDate, Utc};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{FromRow, SqlitePool};
use uuid::Uuid;

use super::{
    config::EconomySettings,
    gateways::generate_random_hex,
    host_client::{
        HostGateway, HostNotificationsSendRequest, HostUserRecord, HostUsersListRequest,
        HostUsersSetBanStateRequest, HostUsersSetExpirationRequest, HostUsersSetGroupRequest,
    },
    store::PaymentEconomyStore,
};

pub const BAN_REASON_EXPIRED_GRACE: &str = "expired_grace";

#[derive(Clone, Debug, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct UserWalletRow {
    pub user_id: String,
    pub username: String,
    pub balance_granules: i64,
    pub membership_tier: String,
    pub grace_started_at: Option<String>,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct WalletTransactionRow {
    pub id: String,
    pub emby_user_id: String,
    pub emby_user_name: String,
    pub amount_granules: i64,
    pub balance_after: i64,
    #[sqlx(rename = "type")]
    pub tx_type: String,
    pub related_type: String,
    pub related_id: String,
    pub related_order_id: String,
    pub idempotency_key: String,
    pub note: String,
    pub operator: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct PointsShopItemRow {
    pub id: String,
    pub name: String,
    pub description: String,
    pub item_type: String,
    pub cost_granules: i64,
    pub duration_days: i64,
    pub ip_delta: i64,
    pub group_id: String,
    pub valid_days: i64,
    pub stock: i64,
    pub sold: i64,
    pub per_user_limit: i64,
    pub badge: String,
    pub features_json: String,
    pub enabled: i64,
    pub sort_order: i64,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavePointsShopItemRequest {
    #[serde(default)]
    pub id: Option<String>,
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub item_type: String,
    pub cost_granules: i64,
    #[serde(default)]
    pub duration_days: i64,
    #[serde(default)]
    pub ip_delta: i64,
    #[serde(default)]
    pub group_id: String,
    #[serde(default)]
    pub valid_days: i64,
    #[serde(default)]
    pub stock: i64,
    #[serde(default)]
    pub per_user_limit: i64,
    #[serde(default)]
    pub badge: String,
    #[serde(default)]
    pub features: Vec<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub sort_order: i64,
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct PointsRedeemOrderRow {
    pub id: String,
    pub emby_user_id: String,
    pub emby_user_name: String,
    pub item_id: String,
    pub item_name: String,
    pub item_type: String,
    pub cost_granules: i64,
    pub status: String,
    pub result_summary: String,
    pub result_json: String,
    pub expires_at: Option<String>,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct PointsCouponRow {
    pub id: String,
    pub code: String,
    pub title: String,
    pub creator_type: String,
    pub creator_emby_user_id: String,
    pub creator_name: String,
    pub split_mode: String,
    pub total_granules: i64,
    pub remaining_granules: i64,
    pub fee_granules: i64,
    pub per_claim_granules: i64,
    pub max_claims: i64,
    pub claimed_count: i64,
    pub expires_at: Option<String>,
    pub enabled: i64,
    pub note: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckinResult {
    pub checkin_date: String,
    pub base_reward: i64,
    pub streak_bonus: i64,
    pub total_reward: i64,
    pub streak: i64,
    pub balance_after: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckinCalendar {
    pub month: String,
    pub checked_in_today: bool,
    pub current_streak: i64,
    pub days: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateAdminCouponRequest {
    pub title: String,
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default = "default_split_mode")]
    pub split_mode: String,
    pub total_granules: i64,
    pub max_claims: i64,
    #[serde(default)]
    pub expires_in_hours: Option<i64>,
    #[serde(default)]
    pub note: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateUserRedPacketRequest {
    pub title: String,
    #[serde(default = "default_split_mode")]
    pub split_mode: String,
    pub total_granules: i64,
    pub max_claims: i64,
    #[serde(default)]
    pub expires_in_hours: Option<i64>,
    #[serde(default)]
    pub note: String,
}

fn default_split_mode() -> String {
    "fixed".to_owned()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CouponClaimResult {
    pub coupon_id: String,
    pub code: String,
    pub title: String,
    pub amount_granules: i64,
    pub balance_after: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PointsDiscountQuote {
    pub requested_points: i64,
    pub applied_points: i64,
    pub discount_cents: i64,
    pub final_amount_cents: i64,
    pub available_balance: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SelfUnbanResult {
    pub cost_granules: i64,
    pub balance_after: i64,
    pub new_expires_at: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GracePassSummary {
    pub scanned_users: usize,
    pub marked_grace: usize,
    pub warned_users: usize,
    pub banned_users: usize,
    pub cleared_grace: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EconomyStats {
    pub total_wallets: i64,
    pub total_balance_granules: i64,
    pub total_minted_granules: i64,
    pub total_burned_granules: i64,
    pub total_checkins_today: i64,
    pub total_redeem_orders: i64,
    pub active_coupons: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaReserveRequest {
    pub idempotency_key: String,
    pub user_id: String,
    pub action: String,
    #[serde(default)]
    pub resource_id: Option<String>,
    #[serde(default = "default_qty")]
    pub quantity: u32,
    #[serde(default)]
    pub metadata: Option<Value>,
}

fn default_qty() -> u32 {
    1
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaReserveResult {
    pub allowed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipt_id: Option<String>,
    pub charged_amount: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remaining_balance: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaCommitRequest {
    pub receipt_id: String,
    pub idempotency_key: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaCommitResult {
    pub committed: bool,
    pub receipt_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaRefundRequest {
    pub receipt_id: String,
    pub idempotency_key: String,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaRefundResult {
    pub refunded: bool,
    pub receipt_id: String,
    pub refunded_amount: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remaining_balance: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaBalanceRequest {
    pub user_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaBalanceResult {
    pub user_id: String,
    pub balance: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

pub fn calculate_points_discount(
    settings: &EconomySettings,
    original_amount_cents: i64,
    available_balance: i64,
    requested_points: i64,
) -> PointsDiscountQuote {
    if !settings.points_discount_enabled
        || original_amount_cents <= 0
        || available_balance <= 0
        || requested_points <= 0
        || settings.granules_per_yuan <= 0
        || settings.max_discount_percent <= 0
    {
        return PointsDiscountQuote {
            requested_points: requested_points.max(0),
            applied_points: 0,
            discount_cents: 0,
            final_amount_cents: original_amount_cents.max(0),
            available_balance: available_balance.max(0),
        };
    }

    let max_discount_cents =
        (original_amount_cents * settings.max_discount_percent.clamp(0, 100)) / 100;
    // Keep at least 10 cents payable when max_discount_percent < 100.
    let cap_cents = if settings.max_discount_percent < 100 {
        max_discount_cents.min((original_amount_cents - 10).max(0))
    } else {
        max_discount_cents
    };
    let usable_points = requested_points.min(available_balance).max(0);
    let raw_discount_cents = (usable_points * 100) / settings.granules_per_yuan;
    let discount_cents = raw_discount_cents.min(cap_cents).max(0);
    let applied_points = if discount_cents == 0 {
        0
    } else {
        ((discount_cents * settings.granules_per_yuan) + 99) / 100
    }
    .min(usable_points);
    PointsDiscountQuote {
        requested_points,
        applied_points,
        discount_cents,
        final_amount_cents: (original_amount_cents - discount_cents).max(0),
        available_balance,
    }
}

fn rand_range_inclusive(min: i64, max: i64) -> i64 {
    if max <= min {
        return min;
    }
    let span = (max - min + 1) as u64;
    let n = OsRng.next_u64() % span;
    min + n as i64
}

pub fn extend_expiry_timestamp(current_expires_at: Option<i64>, add_days: i64) -> i64 {
    let now = Utc::now().timestamp();
    let base = current_expires_at.unwrap_or(now).max(now);
    base + add_days.max(0) * 86_400
}

#[derive(Clone)]
pub struct EconomyEngine {
    store: PaymentEconomyStore,
    host: Arc<dyn HostGateway>,
}

impl EconomyEngine {
    pub fn new(store: PaymentEconomyStore, host: Arc<dyn HostGateway>) -> Self {
        Self { store, host }
    }

    pub fn pool(&self) -> &SqlitePool {
        self.store.pool()
    }

    pub async fn settings(&self) -> EconomySettings {
        self.store.load_economy_settings().await
    }

    pub async fn save_settings(&self, settings: &EconomySettings) -> Result<(), String> {
        self.store.save_economy_settings(settings).await
    }

    pub async fn get_or_init_wallet(
        &self,
        user_id: &str,
        username_hint: &str,
    ) -> Result<UserWalletRow, String> {
        let user_id = user_id.trim();
        if user_id.is_empty() {
            return Err("user_id 不能为空".to_owned());
        }
        sqlx::query(
            "INSERT OR IGNORE INTO user_wallets (user_id, username, balance_granules, membership_tier)
             VALUES (?, ?, 0, '')",
        )
        .bind(user_id)
        .bind(username_hint.trim())
        .execute(self.pool())
        .await
        .map_err(|err| format!("初始化用户钱包失败: {err}"))?;

        if !username_hint.trim().is_empty() {
            let _ = sqlx::query(
                "UPDATE user_wallets SET username = ?, updated_at = CURRENT_TIMESTAMP
                 WHERE user_id = ? AND (username = '' OR username != ?)",
            )
            .bind(username_hint.trim())
            .bind(user_id)
            .bind(username_hint.trim())
            .execute(self.pool())
            .await;
        }

        sqlx::query_as::<_, UserWalletRow>(
            "SELECT user_id, username, balance_granules, membership_tier, grace_started_at, updated_at
             FROM user_wallets WHERE user_id = ?",
        )
        .bind(user_id)
        .fetch_one(self.pool())
        .await
        .map_err(|err| format!("查询用户钱包失败: {err}"))
    }

    /// Atomically applies a wallet delta (`+` credit, `-` debit) with optional idempotency key.
    #[allow(clippy::too_many_arguments)]
    pub async fn apply_wallet_delta(
        &self,
        user_id: &str,
        username: &str,
        delta: i64,
        tx_type: &str,
        related_type: &str,
        related_id: &str,
        related_order_id: &str,
        idempotency_key: &str,
        note: &str,
        operator: &str,
        allow_negative: bool,
    ) -> Result<(i64, bool), String> {
        let user_id = user_id.trim();
        if user_id.is_empty() {
            return Err("user_id 不能为空".to_owned());
        }
        let mut tx = self
            .pool()
            .begin()
            .await
            .map_err(|err| format!("开启钱包事务失败: {err}"))?;

        if !idempotency_key.trim().is_empty() {
            let existing: Option<(i64,)> = sqlx::query_as(
                "SELECT balance_after FROM wallet_transactions WHERE idempotency_key = ?",
            )
            .bind(idempotency_key.trim())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|err| format!("查询幂等记录失败: {err}"))?;
            if let Some((bal,)) = existing {
                let _ = tx.rollback().await;
                return Ok((bal, false));
            }
        }

        sqlx::query(
            "INSERT OR IGNORE INTO user_wallets (user_id, username, balance_granules, membership_tier)
             VALUES (?, ?, 0, '')",
        )
        .bind(user_id)
        .bind(username.trim())
        .execute(&mut *tx)
        .await
        .map_err(|err| format!("初始化钱包失败: {err}"))?;

        let (current_balance,): (i64,) =
            sqlx::query_as("SELECT balance_granules FROM user_wallets WHERE user_id = ?")
                .bind(user_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(|err| format!("读取钱包余额失败: {err}"))?;

        let next_balance = current_balance
            .checked_add(delta)
            .ok_or_else(|| "积分余额溢出".to_owned())?;
        if !allow_negative && next_balance < 0 {
            let _ = tx.rollback().await;
            return Err("积分余额不足".to_owned());
        }

        sqlx::query(
            "UPDATE user_wallets
             SET balance_granules = ?,
                 username = CASE WHEN ? != '' THEN ? ELSE username END,
                 updated_at = CURRENT_TIMESTAMP
             WHERE user_id = ?",
        )
        .bind(next_balance)
        .bind(username.trim())
        .bind(username.trim())
        .bind(user_id)
        .execute(&mut *tx)
        .await
        .map_err(|err| format!("更新钱包余额失败: {err}"))?;

        let tx_id = Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO wallet_transactions (
                id, emby_user_id, emby_user_name, amount_granules, balance_after,
                type, related_type, related_id, related_order_id, idempotency_key, note, operator
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&tx_id)
        .bind(user_id)
        .bind(username.trim())
        .bind(delta)
        .bind(next_balance)
        .bind(tx_type)
        .bind(related_type)
        .bind(related_id)
        .bind(related_order_id)
        .bind(idempotency_key.trim())
        .bind(note)
        .bind(operator)
        .execute(&mut *tx)
        .await
        .map_err(|err| format!("写入积分流水失败: {err}"))?;

        tx.commit()
            .await
            .map_err(|err| format!("提交钱包事务失败: {err}"))?;
        Ok((next_balance, true))
    }

    pub async fn set_membership_tier(&self, user_id: &str, tier: &str) -> Result<(), String> {
        sqlx::query(
            "INSERT INTO user_wallets (user_id, membership_tier) VALUES (?, ?)
             ON CONFLICT(user_id) DO UPDATE SET membership_tier = excluded.membership_tier, updated_at = CURRENT_TIMESTAMP",
        )
        .bind(user_id.trim())
        .bind(tier.trim())
        .execute(self.pool())
        .await
        .map_err(|err| format!("更新会员等级失败: {err}"))?;
        Ok(())
    }

    pub async fn list_transactions(
        &self,
        user_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<WalletTransactionRow>, String> {
        let limit = limit.clamp(1, 200);
        if let Some(uid) = user_id.map(str::trim).filter(|s| !s.is_empty()) {
            sqlx::query_as::<_, WalletTransactionRow>(
                "SELECT id, emby_user_id, emby_user_name, amount_granules, balance_after,
                        type, related_type, related_id, related_order_id, idempotency_key,
                        note, operator, created_at
                 FROM wallet_transactions
                 WHERE emby_user_id = ?
                 ORDER BY created_at DESC, id DESC
                 LIMIT ?",
            )
            .bind(uid)
            .bind(limit)
            .fetch_all(self.pool())
            .await
            .map_err(|err| format!("查询用户流水失败: {err}"))
        } else {
            sqlx::query_as::<_, WalletTransactionRow>(
                "SELECT id, emby_user_id, emby_user_name, amount_granules, balance_after,
                        type, related_type, related_id, related_order_id, idempotency_key,
                        note, operator, created_at
                 FROM wallet_transactions
                 ORDER BY created_at DESC, id DESC
                 LIMIT ?",
            )
            .bind(limit)
            .fetch_all(self.pool())
            .await
            .map_err(|err| format!("查询积分流水失败: {err}"))
        }
    }

    pub async fn checkin(&self, user_id: &str, username: &str) -> Result<CheckinResult, String> {
        let settings = self.settings().await;
        let today = Utc::now().date_naive();
        let today_str = today.format("%Y-%m-%d").to_string();
        let yesterday_str = (today - ChronoDuration::days(1))
            .format("%Y-%m-%d")
            .to_string();

        let already: Option<(i64,)> = sqlx::query_as(
            "SELECT id FROM checkin_records WHERE emby_user_id = ? AND checkin_date = ?",
        )
        .bind(user_id)
        .bind(&today_str)
        .fetch_optional(self.pool())
        .await
        .map_err(|err| format!("查询签到记录失败: {err}"))?;
        if already.is_some() {
            return Err("今日已签到，明天再来吧".to_owned());
        }

        let prev_streak: i64 = sqlx::query_as::<_, (i64,)>(
            "SELECT streak FROM checkin_records WHERE emby_user_id = ? AND checkin_date = ?",
        )
        .bind(user_id)
        .bind(&yesterday_str)
        .fetch_optional(self.pool())
        .await
        .ok()
        .flatten()
        .map(|r| r.0)
        .unwrap_or(0);
        let streak = prev_streak + 1;
        let base_reward =
            rand_range_inclusive(settings.checkin_min_granules, settings.checkin_max_granules)
                .max(1);
        let streak_bonus = if streak % 30 == 0 {
            settings.checkin_streak_30_bonus.max(0)
        } else if streak % 7 == 0 {
            settings.checkin_streak_7_bonus.max(0)
        } else {
            0
        };
        let total_reward = base_reward + streak_bonus;

        sqlx::query(
            "INSERT INTO checkin_records (emby_user_id, emby_user_name, checkin_date, reward_granules, streak)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(user_id)
        .bind(username)
        .bind(&today_str)
        .bind(total_reward)
        .bind(streak)
        .execute(self.pool())
        .await
        .map_err(|err| {
            if err.to_string().contains("UNIQUE") {
                "今日已签到，明天再来吧".to_owned()
            } else {
                format!("保存签到记录失败: {err}")
            }
        })?;

        let (balance_after, _) = self
            .apply_wallet_delta(
                user_id,
                username,
                total_reward,
                "checkin",
                "checkin",
                &today_str,
                "",
                &format!("checkin:{user_id}:{today_str}"),
                &format!("每日签到（连续 {streak} 天）"),
                "system",
                false,
            )
            .await?;

        Ok(CheckinResult {
            checkin_date: today_str,
            base_reward,
            streak_bonus,
            total_reward,
            streak,
            balance_after,
        })
    }

    pub async fn checkin_calendar(
        &self,
        user_id: &str,
        month: Option<&str>,
    ) -> Result<CheckinCalendar, String> {
        let today = Utc::now().date_naive();
        let target_month = month
            .map(str::trim)
            .filter(|s| s.len() == 7 && s.as_bytes()[4] == b'-')
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{:04}-{:02}", today.year(), today.month()));
        let prefix = format!("{target_month}-%");
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT checkin_date, streak FROM checkin_records
             WHERE emby_user_id = ? AND checkin_date LIKE ?
             ORDER BY checkin_date ASC",
        )
        .bind(user_id)
        .bind(&prefix)
        .fetch_all(self.pool())
        .await
        .map_err(|err| format!("查询签到日历失败: {err}"))?;

        let today_str = today.format("%Y-%m-%d").to_string();
        let latest: Option<(String, i64)> = sqlx::query_as(
            "SELECT checkin_date, streak FROM checkin_records
             WHERE emby_user_id = ?
             ORDER BY checkin_date DESC LIMIT 1",
        )
        .bind(user_id)
        .fetch_optional(self.pool())
        .await
        .ok()
        .flatten();
        let checked_in_today = latest.as_ref().is_some_and(|(d, _)| d == &today_str);
        let yesterday_str = (today - ChronoDuration::days(1))
            .format("%Y-%m-%d")
            .to_string();
        let current_streak = match latest {
            Some((d, s)) if d == today_str || d == yesterday_str => s,
            _ => 0,
        };
        Ok(CheckinCalendar {
            month: target_month,
            checked_in_today,
            current_streak,
            days: rows.into_iter().map(|(d, _)| d).collect(),
        })
    }

    pub async fn list_shop_items(
        &self,
        only_enabled: bool,
    ) -> Result<Vec<PointsShopItemRow>, String> {
        let query = if only_enabled {
            "SELECT id, name, description, item_type, cost_granules, duration_days, ip_delta,
                    group_id, valid_days, stock, sold, per_user_limit, badge, features_json,
                    enabled, sort_order, created_at, updated_at
             FROM points_shop_items
             WHERE deleted_at IS NULL AND enabled = 1
             ORDER BY sort_order ASC, created_at ASC"
        } else {
            "SELECT id, name, description, item_type, cost_granules, duration_days, ip_delta,
                    group_id, valid_days, stock, sold, per_user_limit, badge, features_json,
                    enabled, sort_order, created_at, updated_at
             FROM points_shop_items
             WHERE deleted_at IS NULL
             ORDER BY sort_order ASC, created_at ASC"
        };
        sqlx::query_as::<_, PointsShopItemRow>(query)
            .fetch_all(self.pool())
            .await
            .map_err(|err| format!("查询积分商品失败: {err}"))
    }

    pub async fn save_shop_item(
        &self,
        req: SavePointsShopItemRequest,
    ) -> Result<PointsShopItemRow, String> {
        if req.name.trim().is_empty() {
            return Err("商品名称不能为空".to_owned());
        }
        if req.cost_granules <= 0 {
            return Err("兑换积分必须大于 0".to_owned());
        }
        let id = req
            .id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("shop-{}", generate_random_hex(6)));
        let features_json =
            serde_json::to_string(&req.features).unwrap_or_else(|_| "[]".to_owned());
        sqlx::query(
            "INSERT INTO points_shop_items (
                id, name, description, item_type, cost_granules, duration_days, ip_delta,
                group_id, valid_days, stock, per_user_limit, badge, features_json, enabled, sort_order
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                description = excluded.description,
                item_type = excluded.item_type,
                cost_granules = excluded.cost_granules,
                duration_days = excluded.duration_days,
                ip_delta = excluded.ip_delta,
                group_id = excluded.group_id,
                valid_days = excluded.valid_days,
                stock = excluded.stock,
                per_user_limit = excluded.per_user_limit,
                badge = excluded.badge,
                features_json = excluded.features_json,
                enabled = excluded.enabled,
                sort_order = excluded.sort_order,
                deleted_at = NULL,
                updated_at = CURRENT_TIMESTAMP",
        )
        .bind(&id)
        .bind(req.name.trim())
        .bind(req.description.trim())
        .bind(req.item_type.trim())
        .bind(req.cost_granules)
        .bind(req.duration_days)
        .bind(req.ip_delta)
        .bind(req.group_id.trim())
        .bind(req.valid_days)
        .bind(req.stock)
        .bind(req.per_user_limit)
        .bind(req.badge.trim())
        .bind(features_json)
        .bind(if req.enabled { 1 } else { 0 })
        .bind(req.sort_order)
        .execute(self.pool())
        .await
        .map_err(|err| format!("保存积分商品失败: {err}"))?;

        sqlx::query_as::<_, PointsShopItemRow>(
            "SELECT id, name, description, item_type, cost_granules, duration_days, ip_delta,
                    group_id, valid_days, stock, sold, per_user_limit, badge, features_json,
                    enabled, sort_order, created_at, updated_at
             FROM points_shop_items WHERE id = ?",
        )
        .bind(&id)
        .fetch_one(self.pool())
        .await
        .map_err(|err| format!("读取已保存的积分商品失败: {err}"))
    }

    pub async fn delete_shop_item(&self, item_id: &str) -> Result<(), String> {
        sqlx::query(
            "UPDATE points_shop_items SET deleted_at = CURRENT_TIMESTAMP, enabled = 0 WHERE id = ?",
        )
        .bind(item_id.trim())
        .execute(self.pool())
        .await
        .map_err(|err| format!("删除积分商品失败: {err}"))?;
        Ok(())
    }

    pub async fn seed_default_shop_items(&self) -> Result<usize, String> {
        let existing = self.list_shop_items(false).await?;
        if !existing.is_empty() {
            return Ok(0);
        }
        let defaults = [
            SavePointsShopItemRequest {
                id: Some("shop-renew-7d".to_owned()),
                name: "7 天续期卡".to_owned(),
                description: "使用积分立即为账号延长 7 天有效期".to_owned(),
                item_type: "renew_days".to_owned(),
                cost_granules: 150,
                duration_days: 7,
                ip_delta: 0,
                group_id: String::new(),
                valid_days: 0,
                stock: 0,
                per_user_limit: 0,
                badge: "热门".to_owned(),
                features: vec!["自动顺延有效期 7 天".to_owned()],
                enabled: true,
                sort_order: 10,
            },
            SavePointsShopItemRequest {
                id: Some("shop-renew-30d".to_owned()),
                name: "30 天续期卡".to_owned(),
                description: "使用积分立即为账号延长 30 天有效期".to_owned(),
                item_type: "renew_days".to_owned(),
                cost_granules: 500,
                duration_days: 30,
                ip_delta: 0,
                group_id: String::new(),
                valid_days: 0,
                stock: 0,
                per_user_limit: 0,
                badge: "超值".to_owned(),
                features: vec!["自动顺延有效期 30 天".to_owned()],
                enabled: true,
                sort_order: 20,
            },
        ];
        let mut created = 0;
        for item in defaults {
            self.save_shop_item(item).await?;
            created += 1;
        }
        Ok(created)
    }

    pub async fn redeem_shop_item(
        &self,
        user_id: &str,
        username: &str,
        item_id: &str,
    ) -> Result<PointsRedeemOrderRow, String> {
        let item = sqlx::query_as::<_, PointsShopItemRow>(
            "SELECT id, name, description, item_type, cost_granules, duration_days, ip_delta,
                    group_id, valid_days, stock, sold, per_user_limit, badge, features_json,
                    enabled, sort_order, created_at, updated_at
             FROM points_shop_items WHERE id = ? AND deleted_at IS NULL AND enabled = 1",
        )
        .bind(item_id.trim())
        .fetch_optional(self.pool())
        .await
        .map_err(|err| format!("查询商品失败: {err}"))?
        .ok_or_else(|| "商品不存在或已下架".to_owned())?;

        if item.stock > 0 && item.sold >= item.stock {
            return Err("商品库存不足".to_owned());
        }
        if item.per_user_limit > 0 {
            let (bought,): (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM points_redeem_orders WHERE emby_user_id = ? AND item_id = ?",
            )
            .bind(user_id)
            .bind(&item.id)
            .fetch_one(self.pool())
            .await
            .unwrap_or((0,));
            if bought >= item.per_user_limit {
                return Err(format!("该商品每人限兑 {} 次", item.per_user_limit));
            }
        }

        let order_id = format!("RDM{}", generate_random_hex(6).to_ascii_uppercase());
        // Deduct granules first atomically.
        self.apply_wallet_delta(
            user_id,
            username,
            -item.cost_granules,
            "shop_redeem",
            "points_shop_item",
            &item.id,
            &order_id,
            &format!("redeem:{order_id}"),
            &format!("兑换商品：{}", item.name),
            username,
            false,
        )
        .await?;

        // Fulfill via Host RPC. Refund automatically if host call fails.
        let fulfill_result: Result<(String, Value), String> = match item.item_type.as_str() {
            "renew_days" => {
                let user = self
                    .host
                    .get_user(user_id)
                    .await?
                    .ok_or_else(|| "宿主用户不存在".to_owned())?;
                let next_exp = extend_expiry_timestamp(user.expires_at, item.duration_days.max(1));
                let updated = self
                    .host
                    .set_expiration(HostUsersSetExpirationRequest {
                        user_id: user_id.to_owned(),
                        expires_at: Some(next_exp),
                    })
                    .await?;
                if updated.is_disabled
                    && updated.disabled_reason.as_deref() == Some(BAN_REASON_EXPIRED_GRACE)
                {
                    let _ = self
                        .host
                        .set_ban_state(HostUsersSetBanStateRequest {
                            user_id: user_id.to_owned(),
                            disabled: false,
                            reason: None,
                            message: None,
                        })
                        .await;
                }
                Ok((
                    format!("已延期 {} 天", item.duration_days.max(1)),
                    json!({ "expiresAt": updated.expires_at }),
                ))
            }
            "group_upgrade" if !item.group_id.trim().is_empty() => {
                let updated = self
                    .host
                    .set_group(HostUsersSetGroupRequest {
                        user_id: user_id.to_owned(),
                        group_id: Some(item.group_id.clone()),
                    })
                    .await?;
                Ok((
                    format!("已切换用户组为 {}", item.group_id),
                    json!({ "groupId": updated.group_id }),
                ))
            }
            _ => Ok((
                format!("已兑换 {}", item.name),
                json!({ "itemId": item.id }),
            )),
        };

        let (summary, result_val) = match fulfill_result {
            Ok(pair) => pair,
            Err(err) => {
                let _ = self
                    .apply_wallet_delta(
                        user_id,
                        username,
                        item.cost_granules,
                        "shop_redeem_refund",
                        "points_shop_item",
                        &item.id,
                        &order_id,
                        &format!("redeem-refund:{order_id}"),
                        &format!("兑换失败退回：{}", item.name),
                        "system",
                        true,
                    )
                    .await;
                return Err(err);
            }
        };

        let _ = sqlx::query(
            "UPDATE points_shop_items SET sold = sold + 1, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
        )
        .bind(&item.id)
        .execute(self.pool())
        .await;

        sqlx::query(
            "INSERT INTO points_redeem_orders (
                id, emby_user_id, emby_user_name, item_id, item_name, item_type,
                cost_granules, status, result_summary, result_json
             ) VALUES (?, ?, ?, ?, ?, ?, ?, 'done', ?, ?)",
        )
        .bind(&order_id)
        .bind(user_id)
        .bind(username)
        .bind(&item.id)
        .bind(&item.name)
        .bind(&item.item_type)
        .bind(item.cost_granules)
        .bind(&summary)
        .bind(result_val.to_string())
        .execute(self.pool())
        .await
        .map_err(|err| format!("记录兑换订单失败: {err}"))?;

        sqlx::query_as::<_, PointsRedeemOrderRow>(
            "SELECT id, emby_user_id, emby_user_name, item_id, item_name, item_type,
                    cost_granules, status, result_summary, result_json, expires_at, created_at
             FROM points_redeem_orders WHERE id = ?",
        )
        .bind(&order_id)
        .fetch_one(self.pool())
        .await
        .map_err(|err| format!("读取兑换记录失败: {err}"))
    }

    pub async fn list_redeems(
        &self,
        user_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<PointsRedeemOrderRow>, String> {
        let limit = limit.clamp(1, 200);
        if let Some(uid) = user_id.map(str::trim).filter(|s| !s.is_empty()) {
            sqlx::query_as::<_, PointsRedeemOrderRow>(
                "SELECT id, emby_user_id, emby_user_name, item_id, item_name, item_type,
                        cost_granules, status, result_summary, result_json, expires_at, created_at
                 FROM points_redeem_orders WHERE emby_user_id = ?
                 ORDER BY created_at DESC LIMIT ?",
            )
            .bind(uid)
            .bind(limit)
            .fetch_all(self.pool())
            .await
            .map_err(|err| format!("查询兑换记录失败: {err}"))
        } else {
            sqlx::query_as::<_, PointsRedeemOrderRow>(
                "SELECT id, emby_user_id, emby_user_name, item_id, item_name, item_type,
                        cost_granules, status, result_summary, result_json, expires_at, created_at
                 FROM points_redeem_orders
                 ORDER BY created_at DESC LIMIT ?",
            )
            .bind(limit)
            .fetch_all(self.pool())
            .await
            .map_err(|err| format!("查询兑换记录失败: {err}"))
        }
    }

    pub async fn self_unban(
        &self,
        user_id: &str,
        username: &str,
    ) -> Result<SelfUnbanResult, String> {
        let settings = self.settings().await;
        let user = self
            .host
            .get_user(user_id)
            .await?
            .ok_or_else(|| "用户不存在".to_owned())?;
        if user.is_admin {
            return Err("管理员账号不支持此操作".to_owned());
        }
        if !user.is_disabled {
            return Err("当前账号未被封禁，无需解封".to_owned());
        }
        if user.disabled_reason.as_deref() != Some(BAN_REASON_EXPIRED_GRACE) {
            return Err("仅到期宽限期自动封禁的账号支持自助积分复活".to_owned());
        }
        let cost = settings.self_unban_cost_granules.max(0);
        let key = format!("self-unban:{user_id}:{}", Utc::now().timestamp());
        let (balance_after, _) = if cost > 0 {
            self.apply_wallet_delta(
                user_id,
                username,
                -cost,
                "self_unban",
                "user",
                user_id,
                "",
                &key,
                "自助积分复活解封",
                username,
                false,
            )
            .await?
        } else {
            let w = self.get_or_init_wallet(user_id, username).await?;
            (w.balance_granules, true)
        };

        let next_exp =
            extend_expiry_timestamp(user.expires_at, settings.self_unban_extend_days.max(1));
        if let Err(err) = self
            .host
            .set_expiration(HostUsersSetExpirationRequest {
                user_id: user_id.to_owned(),
                expires_at: Some(next_exp),
            })
            .await
        {
            if cost > 0 {
                let _ = self
                    .apply_wallet_delta(
                        user_id,
                        username,
                        cost,
                        "self_unban_refund",
                        "user",
                        user_id,
                        "",
                        &format!("{key}:refund"),
                        "自助解封失败退回积分",
                        "system",
                        true,
                    )
                    .await;
            }
            return Err(err);
        }

        let updated = self
            .host
            .set_ban_state(HostUsersSetBanStateRequest {
                user_id: user_id.to_owned(),
                disabled: false,
                reason: None,
                message: None,
            })
            .await?;

        let _ = sqlx::query(
            "UPDATE user_wallets SET grace_started_at = NULL, updated_at = CURRENT_TIMESTAMP WHERE user_id = ?",
        )
        .bind(user_id)
        .execute(self.pool())
        .await;

        Ok(SelfUnbanResult {
            cost_granules: cost,
            balance_after,
            new_expires_at: updated.expires_at,
        })
    }

    pub async fn create_admin_coupon(
        &self,
        operator: &str,
        req: CreateAdminCouponRequest,
    ) -> Result<PointsCouponRow, String> {
        if req.title.trim().is_empty() || req.total_granules <= 0 || req.max_claims <= 0 {
            return Err("红包标题、总积分和领取人数必须有效".to_owned());
        }
        let split_mode = if req.split_mode.eq_ignore_ascii_case("random") {
            "random"
        } else {
            "fixed"
        };
        let per_claim = if split_mode == "fixed" {
            req.total_granules / req.max_claims
        } else {
            0
        };
        if split_mode == "fixed" && per_claim <= 0 {
            return Err("固定红包每人分得积分不能小于 1".to_owned());
        }
        if split_mode == "random" && req.total_granules < req.max_claims {
            return Err("拼手气红包总积分不能小于领取人数".to_owned());
        }
        let id = Uuid::now_v7().to_string();
        let code = req
            .code
            .map(|c| c.trim().to_ascii_uppercase())
            .filter(|c| !c.is_empty())
            .unwrap_or_else(|| format!("LUX-{}", generate_random_hex(4).to_ascii_uppercase()));
        let expires_at = req
            .expires_in_hours
            .filter(|&h| h > 0)
            .map(|h| (Utc::now() + ChronoDuration::hours(h)).to_rfc3339());
        sqlx::query(
            "INSERT INTO points_coupons (
                id, code, title, creator_type, creator_emby_user_id, creator_name,
                split_mode, total_granules, remaining_granules, fee_granules,
                per_claim_granules, max_claims, claimed_count, expires_at, enabled, note
             ) VALUES (?, ?, ?, 'admin', '', ?, ?, ?, ?, 0, ?, ?, 0, ?, 1, ?)",
        )
        .bind(&id)
        .bind(&code)
        .bind(req.title.trim())
        .bind(operator)
        .bind(split_mode)
        .bind(req.total_granules)
        .bind(req.total_granules)
        .bind(per_claim)
        .bind(req.max_claims)
        .bind(expires_at)
        .bind(req.note.trim())
        .execute(self.pool())
        .await
        .map_err(|err| format!("创建口令红包失败: {err}"))?;

        self.get_coupon_by_id(&id).await
    }

    pub async fn create_user_redpacket(
        &self,
        user_id: &str,
        username: &str,
        req: CreateUserRedPacketRequest,
    ) -> Result<PointsCouponRow, String> {
        if req.title.trim().is_empty() || req.total_granules <= 0 || req.max_claims <= 0 {
            return Err("红包标题、总积分和份数必须有效".to_owned());
        }
        let settings = self.settings().await;
        let fee = (req.total_granules * settings.user_redpacket_fee_percent.clamp(0, 50)) / 100;
        let total_debit = req.total_granules + fee;
        let split_mode = if req.split_mode.eq_ignore_ascii_case("random") {
            "random"
        } else {
            "fixed"
        };
        let per_claim = if split_mode == "fixed" {
            req.total_granules / req.max_claims
        } else {
            0
        };
        if (split_mode == "fixed" && per_claim <= 0) || req.total_granules < req.max_claims {
            return Err("每份红包至少需要 1 积分".to_owned());
        }

        let id = Uuid::now_v7().to_string();
        let code = format!("PKT-{}", generate_random_hex(4).to_ascii_uppercase());
        self.apply_wallet_delta(
            user_id,
            username,
            -total_debit,
            "redpacket_create",
            "points_coupon",
            &id,
            "",
            &format!("redpacket-create:{id}"),
            &format!("发口令红包：{}（含手续费 {}）", req.title.trim(), fee),
            username,
            false,
        )
        .await?;

        let expires_at = req
            .expires_in_hours
            .filter(|&h| h > 0)
            .map(|h| (Utc::now() + ChronoDuration::hours(h)).to_rfc3339());
        if let Err(err) = sqlx::query(
            "INSERT INTO points_coupons (
                id, code, title, creator_type, creator_emby_user_id, creator_name,
                split_mode, total_granules, remaining_granules, fee_granules,
                per_claim_granules, max_claims, claimed_count, expires_at, enabled, note
             ) VALUES (?, ?, ?, 'user', ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 1, ?)",
        )
        .bind(&id)
        .bind(&code)
        .bind(req.title.trim())
        .bind(user_id)
        .bind(username)
        .bind(split_mode)
        .bind(req.total_granules)
        .bind(req.total_granules)
        .bind(fee)
        .bind(per_claim)
        .bind(req.max_claims)
        .bind(expires_at)
        .bind(req.note.trim())
        .execute(self.pool())
        .await
        {
            let _ = self
                .apply_wallet_delta(
                    user_id,
                    username,
                    total_debit,
                    "redpacket_create_refund",
                    "points_coupon",
                    &id,
                    "",
                    &format!("redpacket-create-refund:{id}"),
                    "发红包失败退回积分",
                    "system",
                    true,
                )
                .await;
            return Err(format!("创建用户红包失败: {err}"));
        }
        self.get_coupon_by_id(&id).await
    }

    pub async fn claim_coupon(
        &self,
        user_id: &str,
        username: &str,
        code: &str,
    ) -> Result<CouponClaimResult, String> {
        let normalized = code.trim().to_ascii_uppercase();
        if normalized.is_empty() {
            return Err("请输入口令/兑换码".to_owned());
        }
        let coupon = sqlx::query_as::<_, PointsCouponRow>(
            "SELECT id, code, title, creator_type, creator_emby_user_id, creator_name,
                    split_mode, total_granules, remaining_granules, fee_granules,
                    per_claim_granules, max_claims, claimed_count, expires_at, enabled, note, created_at
             FROM points_coupons WHERE UPPER(code) = ?",
        )
        .bind(&normalized)
        .fetch_optional(self.pool())
        .await
        .map_err(|err| format!("查询口令失败: {err}"))?
        .ok_or_else(|| "口令不存在".to_owned())?;

        if coupon.enabled == 0 {
            return Err("该口令已停用".to_owned());
        }
        if let Some(exp) = coupon.expires_at.as_deref()
            && let Ok(dt) = chrono::DateTime::parse_from_rfc3339(exp)
            && dt.with_timezone(&Utc) < Utc::now()
        {
            return Err("该口令已过期".to_owned());
        }
        if coupon.claimed_count >= coupon.max_claims || coupon.remaining_granules <= 0 {
            return Err("手慢了，该口令已被领完".to_owned());
        }

        let remaining_slots = (coupon.max_claims - coupon.claimed_count).max(1);
        let amount = if remaining_slots == 1 {
            coupon.remaining_granules
        } else if coupon.split_mode == "random" {
            let max_pick = ((coupon.remaining_granules / remaining_slots) * 2)
                .max(1)
                .min(coupon.remaining_granules - (remaining_slots - 1));
            rand_range_inclusive(1, max_pick.max(1))
        } else {
            coupon
                .per_claim_granules
                .min(coupon.remaining_granules)
                .max(1)
        };

        let mut tx = self
            .pool()
            .begin()
            .await
            .map_err(|err| format!("开启领取事务失败: {err}"))?;
        let inserted = sqlx::query(
            "INSERT INTO points_coupon_claims (coupon_id, emby_user_id, emby_user_name, amount_granules)
             VALUES (?, ?, ?, ?)",
        )
        .bind(&coupon.id)
        .bind(user_id)
        .bind(username)
        .bind(amount)
        .execute(&mut *tx)
        .await;
        if let Err(err) = inserted {
            let _ = tx.rollback().await;
            if err.to_string().contains("UNIQUE") {
                return Err("你已经领取过该口令".to_owned());
            }
            return Err(format!("领取口令失败: {err}"));
        }

        let updated = sqlx::query(
            "UPDATE points_coupons
             SET remaining_granules = remaining_granules - ?,
                 claimed_count = claimed_count + 1,
                 updated_at = CURRENT_TIMESTAMP
             WHERE id = ? AND claimed_count < max_claims AND remaining_granules >= ?",
        )
        .bind(amount)
        .bind(&coupon.id)
        .bind(amount)
        .execute(&mut *tx)
        .await
        .map_err(|err| format!("扣减红包库存失败: {err}"))?;
        if updated.rows_affected() == 0 {
            let _ = tx.rollback().await;
            return Err("手慢了，该口令已被领完".to_owned());
        }
        tx.commit()
            .await
            .map_err(|err| format!("提交领取事务失败: {err}"))?;

        let (balance_after, _) = self
            .apply_wallet_delta(
                user_id,
                username,
                amount,
                "coupon_claim",
                "points_coupon",
                &coupon.id,
                "",
                &format!("coupon-claim:{}:{user_id}", coupon.id),
                &format!("领取口令红包：{}", coupon.title),
                "system",
                false,
            )
            .await?;

        Ok(CouponClaimResult {
            coupon_id: coupon.id,
            code: coupon.code,
            title: coupon.title,
            amount_granules: amount,
            balance_after,
        })
    }

    pub async fn list_coupons(
        &self,
        creator_user_id: Option<&str>,
    ) -> Result<Vec<PointsCouponRow>, String> {
        if let Some(uid) = creator_user_id.map(str::trim).filter(|s| !s.is_empty()) {
            sqlx::query_as::<_, PointsCouponRow>(
                "SELECT id, code, title, creator_type, creator_emby_user_id, creator_name,
                        split_mode, total_granules, remaining_granules, fee_granules,
                        per_claim_granules, max_claims, claimed_count, expires_at, enabled, note, created_at
                 FROM points_coupons WHERE creator_emby_user_id = ?
                 ORDER BY created_at DESC LIMIT 100",
            )
            .bind(uid)
            .fetch_all(self.pool())
            .await
            .map_err(|err| format!("查询口令列表失败: {err}"))
        } else {
            sqlx::query_as::<_, PointsCouponRow>(
                "SELECT id, code, title, creator_type, creator_emby_user_id, creator_name,
                        split_mode, total_granules, remaining_granules, fee_granules,
                        per_claim_granules, max_claims, claimed_count, expires_at, enabled, note, created_at
                 FROM points_coupons ORDER BY created_at DESC LIMIT 200",
            )
            .fetch_all(self.pool())
            .await
            .map_err(|err| format!("查询口令列表失败: {err}"))
        }
    }

    pub async fn toggle_coupon(
        &self,
        coupon_id: &str,
        enabled: bool,
    ) -> Result<PointsCouponRow, String> {
        sqlx::query(
            "UPDATE points_coupons SET enabled = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
        )
        .bind(if enabled { 1 } else { 0 })
        .bind(coupon_id.trim())
        .execute(self.pool())
        .await
        .map_err(|err| format!("更新口令状态失败: {err}"))?;
        self.get_coupon_by_id(coupon_id).await
    }

    async fn get_coupon_by_id(&self, id: &str) -> Result<PointsCouponRow, String> {
        sqlx::query_as::<_, PointsCouponRow>(
            "SELECT id, code, title, creator_type, creator_emby_user_id, creator_name,
                    split_mode, total_granules, remaining_granules, fee_granules,
                    per_claim_granules, max_claims, claimed_count, expires_at, enabled, note, created_at
             FROM points_coupons WHERE id = ?",
        )
        .bind(id.trim())
        .fetch_one(self.pool())
        .await
        .map_err(|err| format!("口令不存在: {err}"))
    }

    pub async fn airdrop_all_non_admin_users(
        &self,
        amount_granules: i64,
        note: &str,
        operator: &str,
    ) -> Result<(usize, i64), String> {
        if amount_granules <= 0 {
            return Err("空投积分必须大于 0".to_owned());
        }
        let batch_id = Uuid::now_v7().to_string();
        let mut offset = 0u64;
        let mut affected = 0usize;
        let mut total_distributed = 0i64;
        loop {
            let page = self
                .host
                .list_users(HostUsersListRequest {
                    offset,
                    limit: Some(100),
                    search: None,
                })
                .await?;
            if page.users.is_empty() {
                break;
            }
            let count = page.users.len() as u64;
            for user in page.users {
                if user.is_admin || user.is_disabled {
                    continue;
                }
                let (_, applied) = self
                    .apply_wallet_delta(
                        &user.id,
                        &user.username,
                        amount_granules,
                        "airdrop",
                        "airdrop",
                        &batch_id,
                        "",
                        &format!("airdrop:{batch_id}:{}", user.id),
                        if note.trim().is_empty() {
                            "管理员全员空投"
                        } else {
                            note.trim()
                        },
                        operator,
                        false,
                    )
                    .await?;
                if applied {
                    affected += 1;
                    total_distributed += amount_granules;
                }
            }
            offset += count;
            if offset >= page.total {
                break;
            }
        }
        Ok((affected, total_distributed))
    }

    pub async fn economy_stats(&self) -> Result<EconomyStats, String> {
        let (total_wallets, total_balance): (i64, i64) =
            sqlx::query_as("SELECT COUNT(*), COALESCE(SUM(balance_granules), 0) FROM user_wallets")
                .fetch_one(self.pool())
                .await
                .unwrap_or((0, 0));
        let (minted,): (i64,) = sqlx::query_as(
            "SELECT COALESCE(SUM(amount_granules), 0) FROM wallet_transactions WHERE amount_granules > 0",
        )
        .fetch_one(self.pool())
        .await
        .unwrap_or((0,));
        let (burned,): (i64,) = sqlx::query_as(
            "SELECT COALESCE(SUM(-amount_granules), 0) FROM wallet_transactions WHERE amount_granules < 0",
        )
        .fetch_one(self.pool())
        .await
        .unwrap_or((0,));
        let today_str = Utc::now().date_naive().format("%Y-%m-%d").to_string();
        let (checkins_today,): (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM checkin_records WHERE checkin_date = ?")
                .bind(today_str)
                .fetch_one(self.pool())
                .await
                .unwrap_or((0,));
        let (redeems,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM points_redeem_orders")
            .fetch_one(self.pool())
            .await
            .unwrap_or((0,));
        let (active_coupons,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM points_coupons WHERE enabled = 1 AND claimed_count < max_claims",
        )
        .fetch_one(self.pool())
        .await
        .unwrap_or((0,));

        Ok(EconomyStats {
            total_wallets,
            total_balance_granules: total_balance,
            total_minted_granules: minted,
            total_burned_granules: burned,
            total_checkins_today: checkins_today,
            total_redeem_orders: redeems,
            active_coupons,
        })
    }

    /// ADR-059 Primitive 4: `quota.reserve`
    pub async fn quota_reserve(
        &self,
        req: QuotaReserveRequest,
    ) -> Result<QuotaReserveResult, String> {
        let key = req.idempotency_key.trim();
        let user_id = req.user_id.trim();
        if key.is_empty() || user_id.is_empty() {
            return Err("idempotencyKey 和 userId 不能为空".to_owned());
        }
        let settings = self.settings().await;
        // Idempotent replay check.
        if let Some((receipt_id, amount_granules, status)) = sqlx::query_as::<
            _,
            (String, i64, String),
        >(
            "SELECT receipt_id, amount_granules, status FROM quota_holds WHERE idempotency_key = ?",
        )
        .bind(key)
        .fetch_optional(self.pool())
        .await
        .map_err(|err| format!("查询配额预扣记录失败: {err}"))?
        {
            let wallet = self.get_or_init_wallet(user_id, "").await?;
            return Ok(QuotaReserveResult {
                allowed: status != "rejected",
                receipt_id: Some(receipt_id),
                charged_amount: amount_granules,
                currency: Some(settings.currency_name),
                remaining_balance: Some(wallet.balance_granules),
                reason: None,
            });
        }

        let unit_cost = if !settings.quota_charge_enabled {
            0
        } else if let Some(override_cost) = req
            .metadata
            .as_ref()
            .and_then(|m| m.get("unitCostGranules"))
            .and_then(Value::as_i64)
            .filter(|&v| v >= 0)
        {
            override_cost
        } else {
            settings.media_request_cost_granules.max(0)
        };
        let qty = i64::from(req.quantity.max(1));
        let total_cost = unit_cost.saturating_mul(qty);
        let receipt_id = format!("QH-{}", Uuid::now_v7());

        if total_cost == 0 {
            sqlx::query(
                "INSERT INTO quota_holds (receipt_id, idempotency_key, user_id, action, resource_id, quantity, amount_granules, status)
                 VALUES (?, ?, ?, ?, ?, ?, 0, 'reserved')",
            )
            .bind(&receipt_id)
            .bind(key)
            .bind(user_id)
            .bind(req.action.trim())
            .bind(req.resource_id.as_deref().unwrap_or(""))
            .bind(qty)
            .execute(self.pool())
            .await
            .map_err(|err| format!("写入免费配额凭证失败: {err}"))?;
            let wallet = self.get_or_init_wallet(user_id, "").await?;
            return Ok(QuotaReserveResult {
                allowed: true,
                receipt_id: Some(receipt_id),
                charged_amount: 0,
                currency: Some(settings.currency_name),
                remaining_balance: Some(wallet.balance_granules),
                reason: None,
            });
        }

        match self
            .apply_wallet_delta(
                user_id,
                "",
                -total_cost,
                "quota_reserve",
                req.action.trim(),
                req.resource_id.as_deref().unwrap_or(""),
                &receipt_id,
                &format!("quota-reserve:{key}"),
                &format!("求片/配额预扣（{}）", req.action.trim()),
                "system",
                false,
            )
            .await
        {
            Ok((remaining, _)) => {
                sqlx::query(
                    "INSERT INTO quota_holds (receipt_id, idempotency_key, user_id, action, resource_id, quantity, amount_granules, status)
                     VALUES (?, ?, ?, ?, ?, ?, ?, 'reserved')",
                )
                .bind(&receipt_id)
                .bind(key)
                .bind(user_id)
                .bind(req.action.trim())
                .bind(req.resource_id.as_deref().unwrap_or(""))
                .bind(qty)
                .bind(total_cost)
                .execute(self.pool())
                .await
                .map_err(|err| format!("保存配额预扣凭证失败: {err}"))?;
                Ok(QuotaReserveResult {
                    allowed: true,
                    receipt_id: Some(receipt_id),
                    charged_amount: total_cost,
                    currency: Some(settings.currency_name),
                    remaining_balance: Some(remaining),
                    reason: None,
                })
            }
            Err(err) if err.contains("余额不足") => {
                let wallet = self.get_or_init_wallet(user_id, "").await?;
                Ok(QuotaReserveResult {
                    allowed: false,
                    receipt_id: None,
                    charged_amount: 0,
                    currency: Some(settings.currency_name.clone()),
                    remaining_balance: Some(wallet.balance_granules),
                    reason: Some(format!(
                        "{}不足：需要 {}，当前余额 {}",
                        settings.currency_name, total_cost, wallet.balance_granules
                    )),
                })
            }
            Err(err) => Err(err),
        }
    }

    /// ADR-059 Primitive 4: `quota.commit`
    pub async fn quota_commit(&self, req: QuotaCommitRequest) -> Result<QuotaCommitResult, String> {
        let receipt_id = req.receipt_id.trim();
        let row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM quota_holds WHERE receipt_id = ?")
                .bind(receipt_id)
                .fetch_optional(self.pool())
                .await
                .map_err(|err| format!("查询配额凭证失败: {err}"))?;
        let Some((status,)) = row else {
            return Err("配额凭证不存在".to_owned());
        };
        if status == "committed" {
            return Ok(QuotaCommitResult {
                committed: true,
                receipt_id: receipt_id.to_owned(),
            });
        }
        if status == "refunded" {
            return Err("配额凭证已退款，无法确认扣费".to_owned());
        }
        sqlx::query(
            "UPDATE quota_holds SET status = 'committed', commit_key = ?, updated_at = CURRENT_TIMESTAMP
             WHERE receipt_id = ? AND status = 'reserved'",
        )
        .bind(req.idempotency_key.trim())
        .bind(receipt_id)
        .execute(self.pool())
        .await
        .map_err(|err| format!("更新配额凭证失败: {err}"))?;
        Ok(QuotaCommitResult {
            committed: true,
            receipt_id: receipt_id.to_owned(),
        })
    }

    /// ADR-059 Primitive 4: `quota.refund`
    pub async fn quota_refund(&self, req: QuotaRefundRequest) -> Result<QuotaRefundResult, String> {
        let receipt_id = req.receipt_id.trim();
        let row: Option<(String, i64, String, String)> = sqlx::query_as(
            "SELECT user_id, amount_granules, status, action FROM quota_holds WHERE receipt_id = ?",
        )
        .bind(receipt_id)
        .fetch_optional(self.pool())
        .await
        .map_err(|err| format!("查询配额凭证失败: {err}"))?;
        let Some((user_id, amount_granules, status, action)) = row else {
            return Err("配额凭证不存在".to_owned());
        };
        if status == "refunded" {
            let wallet = self.get_or_init_wallet(&user_id, "").await?;
            return Ok(QuotaRefundResult {
                refunded: true,
                receipt_id: receipt_id.to_owned(),
                refunded_amount: amount_granules,
                remaining_balance: Some(wallet.balance_granules),
            });
        }

        let updated = sqlx::query(
            "UPDATE quota_holds
             SET status = 'refunded', refund_key = ?, reason = ?, updated_at = CURRENT_TIMESTAMP
             WHERE receipt_id = ? AND status IN ('reserved', 'committed')",
        )
        .bind(req.idempotency_key.trim())
        .bind(req.reason.as_deref().unwrap_or(""))
        .bind(receipt_id)
        .execute(self.pool())
        .await
        .map_err(|err| format!("更新配额退款状态失败: {err}"))?;

        let remaining = if updated.rows_affected() > 0 && amount_granules > 0 {
            let (bal, _) = self
                .apply_wallet_delta(
                    &user_id,
                    "",
                    amount_granules,
                    "quota_refund",
                    &action,
                    receipt_id,
                    receipt_id,
                    &format!("quota-refund:{receipt_id}"),
                    req.reason
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or("配额退回"),
                    "system",
                    true,
                )
                .await?;
            bal
        } else {
            self.get_or_init_wallet(&user_id, "")
                .await?
                .balance_granules
        };

        Ok(QuotaRefundResult {
            refunded: true,
            receipt_id: receipt_id.to_owned(),
            refunded_amount: amount_granules,
            remaining_balance: Some(remaining),
        })
    }

    /// ADR-059 Primitive 4: `quota.balance`
    pub async fn quota_balance(
        &self,
        req: QuotaBalanceRequest,
    ) -> Result<QuotaBalanceResult, String> {
        let settings = self.settings().await;
        let wallet = self.get_or_init_wallet(&req.user_id, "").await?;
        Ok(QuotaBalanceResult {
            user_id: wallet.user_id,
            balance: wallet.balance_granules,
            currency: Some(settings.currency_name.clone()),
            label: Some(format!(
                "{} {}",
                wallet.balance_granules, settings.currency_name
            )),
        })
    }

    /// Periodic grace-period check: queries Lux users via Host RPC, tracks grace window locally,
    /// warns via `host.notifications.send`, and bans non-admin users past the grace window.
    pub async fn run_grace_pass(&self) -> Result<GracePassSummary, String> {
        let settings = self.settings().await;
        let mut summary = GracePassSummary {
            scanned_users: 0,
            marked_grace: 0,
            warned_users: 0,
            banned_users: 0,
            cleared_grace: 0,
        };
        if !settings.grace_enabled {
            return Ok(summary);
        }
        let now = Utc::now();
        let now_ts = now.timestamp();
        let grace_secs = settings.grace_days.max(0) * 86_400;
        let mut offset = 0u64;
        let mut newly_banned: Vec<HostUserRecord> = Vec::new();

        loop {
            let page = self
                .host
                .list_users(HostUsersListRequest {
                    offset,
                    limit: Some(100),
                    search: None,
                })
                .await?;
            if page.users.is_empty() {
                break;
            }
            let count = page.users.len() as u64;
            for user in page.users {
                if user.is_admin {
                    continue;
                }
                summary.scanned_users += 1;
                let wallet = self.get_or_init_wallet(&user.id, &user.username).await?;
                let is_expired = user.expires_at.is_some_and(|exp| exp <= now_ts);
                if !is_expired {
                    if wallet.grace_started_at.is_some() {
                        let _ = sqlx::query(
                            "UPDATE user_wallets SET grace_started_at = NULL, updated_at = CURRENT_TIMESTAMP WHERE user_id = ?",
                        )
                        .bind(&user.id)
                        .execute(self.pool())
                        .await;
                        summary.cleared_grace += 1;
                    }
                    continue;
                }
                if user.is_disabled {
                    continue;
                }
                let grace_start = wallet
                    .grace_started_at
                    .as_deref()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.with_timezone(&Utc));
                let start_dt = match grace_start {
                    Some(dt) => dt,
                    None => {
                        let now_iso = now.to_rfc3339();
                        let _ = sqlx::query(
                            "UPDATE user_wallets SET grace_started_at = ?, updated_at = CURRENT_TIMESTAMP WHERE user_id = ?",
                        )
                        .bind(&now_iso)
                        .bind(&user.id)
                        .execute(self.pool())
                        .await;
                        summary.marked_grace += 1;
                        summary.warned_users += 1;
                        now
                    }
                };
                if now_ts - start_dt.timestamp() >= grace_secs
                    && self
                        .host
                        .set_ban_state(HostUsersSetBanStateRequest {
                            user_id: user.id.clone(),
                            disabled: true,
                            reason: Some(BAN_REASON_EXPIRED_GRACE.to_owned()),
                            message: Some(
                                "账号已到期且宽限期已结束，请续费或使用积分自助复活".to_owned(),
                            ),
                        })
                        .await
                        .is_ok()
                {
                    summary.banned_users += 1;
                    newly_banned.push(user);
                }
            }
            offset += count;
            if offset >= page.total {
                break;
            }
        }

        if !newly_banned.is_empty() {
            let names = newly_banned
                .iter()
                .take(10)
                .map(|u| u.username.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            let today = NaiveDate::from_ymd_opt(now.year(), now.month(), now.day())
                .map(|d| d.format("%Y-%m-%d").to_string())
                .unwrap_or_default();
            let _ = self
                .host
                .send_notification(HostNotificationsSendRequest {
                    event_type: Some("GRACE_EXPIRED_BAN".to_owned()),
                    title: format!("到期宽限期自动封禁 {} 名用户", newly_banned.len()),
                    content: format!("已自动封禁到期超时用户：{names}"),
                    image_url: None,
                    detail_url: None,
                    dedupe_key: Some(format!("grace-ban:{today}:{}", newly_banned.len())),
                })
                .await;
        }

        Ok(summary)
    }
}
