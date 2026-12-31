//! Independent SQLite storage (`<state-dir>/payment.db`) for `org.lux.payment-economy`.
//!
//! Preserves column compatibility with legacy Lux/Hexgate `hexgate.db` payment & economy tables
//! so `import-legacy` can migrate existing installations losslessly, while adding plugin-owned
//! `user_wallets` and `quota_holds` tables for zero host-database coupling.

use std::{
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};

use super::config::{
    EconomySettings, PaymentGatewaySettings, write_private_json_file,
};

const SCHEMA_STATEMENTS: &[&str] = &[
    r#"CREATE TABLE IF NOT EXISTS user_wallets (
        user_id TEXT PRIMARY KEY,
        username TEXT NOT NULL DEFAULT '',
        balance_granules INTEGER NOT NULL DEFAULT 0,
        membership_tier TEXT NOT NULL DEFAULT '',
        grace_started_at TEXT,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )"#,
    r#"CREATE TABLE IF NOT EXISTS quota_holds (
        receipt_id TEXT PRIMARY KEY,
        idempotency_key TEXT NOT NULL UNIQUE,
        user_id TEXT NOT NULL,
        action TEXT NOT NULL,
        resource_id TEXT NOT NULL DEFAULT '',
        quantity INTEGER NOT NULL DEFAULT 1,
        amount_granules INTEGER NOT NULL DEFAULT 0,
        status TEXT NOT NULL DEFAULT 'reserved',
        commit_key TEXT NOT NULL DEFAULT '',
        refund_key TEXT NOT NULL DEFAULT '',
        reason TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )"#,
    r#"CREATE TABLE IF NOT EXISTS payment_products (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        description TEXT NOT NULL DEFAULT '',
        product_type TEXT NOT NULL,
        price_cents INTEGER NOT NULL,
        currency TEXT NOT NULL DEFAULT 'CNY',
        duration_days INTEGER NOT NULL DEFAULT 0,
        group_id TEXT NOT NULL DEFAULT '',
        library_scope TEXT NOT NULL DEFAULT 'all',
        allowed_library_ids_json TEXT NOT NULL DEFAULT '[]',
        badge TEXT NOT NULL DEFAULT '',
        features_json TEXT NOT NULL DEFAULT '[]',
        enabled INTEGER NOT NULL DEFAULT 1,
        sort_order INTEGER NOT NULL DEFAULT 0,
        stock INTEGER NOT NULL DEFAULT 0,
        reserved INTEGER NOT NULL DEFAULT 0,
        sold INTEGER NOT NULL DEFAULT 0,
        per_user_limit INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        deleted_at TEXT
    )"#,
    r#"CREATE TABLE IF NOT EXISTS payment_orders (
        order_id TEXT PRIMARY KEY,
        product_id TEXT NOT NULL,
        product_name TEXT NOT NULL,
        product_type TEXT NOT NULL,
        entitlement_snapshot_json TEXT NOT NULL DEFAULT '{}',
        emby_user_id TEXT NOT NULL DEFAULT '',
        emby_user_name TEXT NOT NULL DEFAULT '',
        original_amount_cents INTEGER NOT NULL,
        points_used INTEGER NOT NULL DEFAULT 0,
        points_discount_cents INTEGER NOT NULL DEFAULT 0,
        amount_cents INTEGER NOT NULL,
        cashback_granules INTEGER NOT NULL DEFAULT 0,
        points_held INTEGER NOT NULL DEFAULT 0,
        refunded_cents INTEGER NOT NULL DEFAULT 0,
        currency TEXT NOT NULL DEFAULT 'CNY',
        provider TEXT NOT NULL,
        pay_type TEXT NOT NULL,
        provider_order_id TEXT NOT NULL DEFAULT '',
        pay_url TEXT NOT NULL DEFAULT '',
        qr_code TEXT NOT NULL DEFAULT '',
        pay_status TEXT NOT NULL DEFAULT 'unpaid',
        grant_status TEXT NOT NULL DEFAULT 'none',
        grant_attempts INTEGER NOT NULL DEFAULT 0,
        grant_result_json TEXT NOT NULL DEFAULT '',
        last_error TEXT NOT NULL DEFAULT '',
        query_token_hash TEXT NOT NULL UNIQUE,
        provisioning_payload_enc TEXT NOT NULL DEFAULT '',
        client_ip TEXT NOT NULL DEFAULT '',
        verify_source TEXT NOT NULL DEFAULT '',
        late_payment INTEGER NOT NULL DEFAULT 0,
        stock_reserved INTEGER NOT NULL DEFAULT 0,
        expires_at TEXT NOT NULL,
        paid_at TEXT,
        granted_at TEXT,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )"#,
    r#"CREATE TABLE IF NOT EXISTS payment_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        actor TEXT NOT NULL DEFAULT '',
        message TEXT NOT NULL DEFAULT '',
        payload_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )"#,
    r#"CREATE TABLE IF NOT EXISTS payment_refunds (
        id TEXT PRIMARY KEY,
        order_id TEXT NOT NULL,
        provider TEXT NOT NULL,
        provider_order_id TEXT NOT NULL DEFAULT '',
        amount_cents INTEGER NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        revoke_entitlement INTEGER NOT NULL DEFAULT 1,
        revoke_result_json TEXT NOT NULL DEFAULT '',
        reason TEXT NOT NULL DEFAULT '',
        operator TEXT NOT NULL DEFAULT '',
        provider_raw TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )"#,
    r#"CREATE TABLE IF NOT EXISTS wallet_transactions (
        id TEXT PRIMARY KEY,
        emby_user_id TEXT NOT NULL,
        emby_user_name TEXT NOT NULL DEFAULT '',
        amount_granules INTEGER NOT NULL,
        balance_after INTEGER NOT NULL,
        type TEXT NOT NULL DEFAULT '',
        related_type TEXT NOT NULL DEFAULT '',
        related_id TEXT NOT NULL DEFAULT '',
        related_order_id TEXT NOT NULL DEFAULT '',
        idempotency_key TEXT NOT NULL DEFAULT '',
        note TEXT NOT NULL DEFAULT '',
        operator TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )"#,
    r#"CREATE TABLE IF NOT EXISTS checkin_records (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        emby_user_id TEXT NOT NULL,
        emby_user_name TEXT NOT NULL DEFAULT '',
        checkin_date TEXT NOT NULL,
        reward_granules INTEGER NOT NULL DEFAULT 0,
        streak INTEGER NOT NULL DEFAULT 1,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(emby_user_id, checkin_date)
    )"#,
    r#"CREATE TABLE IF NOT EXISTS economy_settings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL DEFAULT '',
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )"#,
    r#"CREATE TABLE IF NOT EXISTS points_shop_items (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        description TEXT NOT NULL DEFAULT '',
        item_type TEXT NOT NULL,
        cost_granules INTEGER NOT NULL,
        duration_days INTEGER NOT NULL DEFAULT 0,
        ip_delta INTEGER NOT NULL DEFAULT 0,
        group_id TEXT NOT NULL DEFAULT '',
        valid_days INTEGER NOT NULL DEFAULT 0,
        stock INTEGER NOT NULL DEFAULT 0,
        sold INTEGER NOT NULL DEFAULT 0,
        per_user_limit INTEGER NOT NULL DEFAULT 0,
        badge TEXT NOT NULL DEFAULT '',
        features_json TEXT NOT NULL DEFAULT '[]',
        enabled INTEGER NOT NULL DEFAULT 1,
        sort_order INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        deleted_at TEXT
    )"#,
    r#"CREATE TABLE IF NOT EXISTS points_redeem_orders (
        id TEXT PRIMARY KEY,
        emby_user_id TEXT NOT NULL,
        emby_user_name TEXT NOT NULL DEFAULT '',
        item_id TEXT NOT NULL,
        item_name TEXT NOT NULL,
        item_type TEXT NOT NULL,
        cost_granules INTEGER NOT NULL,
        status TEXT NOT NULL DEFAULT 'done',
        result_summary TEXT NOT NULL DEFAULT '',
        result_json TEXT NOT NULL DEFAULT '{}',
        expires_at TEXT,
        reverted_at TEXT,
        revert_payload_json TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )"#,
    r#"CREATE TABLE IF NOT EXISTS points_coupons (
        id TEXT PRIMARY KEY,
        code TEXT NOT NULL UNIQUE,
        title TEXT NOT NULL,
        creator_type TEXT NOT NULL,
        creator_emby_user_id TEXT NOT NULL DEFAULT '',
        creator_name TEXT NOT NULL DEFAULT '',
        split_mode TEXT NOT NULL DEFAULT 'fixed',
        total_granules INTEGER NOT NULL,
        remaining_granules INTEGER NOT NULL,
        fee_granules INTEGER NOT NULL DEFAULT 0,
        per_claim_granules INTEGER NOT NULL DEFAULT 0,
        max_claims INTEGER NOT NULL,
        claimed_count INTEGER NOT NULL DEFAULT 0,
        expires_at TEXT,
        enabled INTEGER NOT NULL DEFAULT 1,
        note TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )"#,
    r#"CREATE TABLE IF NOT EXISTS points_coupon_claims (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        coupon_id TEXT NOT NULL,
        emby_user_id TEXT NOT NULL,
        emby_user_name TEXT NOT NULL DEFAULT '',
        amount_granules INTEGER NOT NULL,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(coupon_id, emby_user_id)
    )"#,
    "CREATE INDEX IF NOT EXISTS idx_payment_orders_user ON payment_orders(emby_user_id, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_payment_orders_status ON payment_orders(pay_status, grant_status, expires_at)",
    "CREATE INDEX IF NOT EXISTS idx_payment_events_order ON payment_events(order_id, id DESC)",
    "CREATE INDEX IF NOT EXISTS idx_wallet_tx_user ON wallet_transactions(emby_user_id, created_at DESC)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_wallet_tx_idempotency ON wallet_transactions(idempotency_key) WHERE idempotency_key != ''",
    "CREATE INDEX IF NOT EXISTS idx_quota_holds_user ON quota_holds(user_id, created_at DESC)",
];

#[derive(Clone)]
pub struct PaymentEconomyStore {
    state_dir: PathBuf,
    db_path: PathBuf,
    pool: SqlitePool,
}

impl PaymentEconomyStore {
    pub async fn open(state_dir: PathBuf) -> Result<Self, String> {
        std::fs::create_dir_all(&state_dir)
            .map_err(|err| format!("创建插件状态目录失败: {err}"))?;
        let db_path = state_dir.join("payment.db");
        let dsn = format!("sqlite://{}", db_path.display());
        let opts = SqliteConnectOptions::from_str(&dsn)
            .map_err(|err| format!("解析插件 SQLite 连接串失败: {err}"))?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(Duration::from_secs(5))
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(8)
            .connect_with(opts)
            .await
            .map_err(|err| format!("打开插件数据库失败: {err}"))?;

        for stmt in SCHEMA_STATEMENTS {
            sqlx::query(*stmt)
                .execute(&pool)
                .await
                .map_err(|err| format!("初始化插件数据库表失败: {err}"))?;
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let _ = std::fs::set_permissions(&db_path, std::fs::Permissions::from_mode(0o600));
        }

        Ok(Self {
            state_dir,
            db_path,
            pool,
        })
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub fn provider_settings_path(&self) -> PathBuf {
        self.state_dir.join("provider-settings.json")
    }

    pub fn load_provider_settings(&self) -> PaymentGatewaySettings {
        let path = self.provider_settings_path();
        if let Ok(raw) = std::fs::read_to_string(&path)
            && let Ok(parsed) = serde_json::from_str::<PaymentGatewaySettings>(&raw)
        {
            return parsed;
        }
        PaymentGatewaySettings::default()
    }

    pub fn save_provider_settings(&self, settings: &PaymentGatewaySettings) -> Result<(), String> {
        write_private_json_file(&self.provider_settings_path(), settings)
    }

    pub async fn load_economy_settings(&self) -> EconomySettings {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT value FROM economy_settings WHERE key = 'economy_settings_json'")
                .fetch_optional(&self.pool)
                .await
                .ok()
                .flatten();
        if let Some((raw,)) = row
            && let Ok(parsed) = serde_json::from_str::<EconomySettings>(&raw)
        {
            return parsed;
        }
        EconomySettings::default()
    }

    pub async fn save_economy_settings(&self, settings: &EconomySettings) -> Result<(), String> {
        let raw = serde_json::to_string(settings)
            .map_err(|err| format!("序列化积分设置失败: {err}"))?;
        sqlx::query(
            "INSERT INTO economy_settings (key, value, updated_at) VALUES ('economy_settings_json', ?, CURRENT_TIMESTAMP)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
        )
        .bind(raw)
        .execute(&self.pool)
        .await
        .map_err(|err| format!("保存积分设置失败: {err}"))?;
        Ok(())
    }
}
