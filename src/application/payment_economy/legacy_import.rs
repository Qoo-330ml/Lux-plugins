//! One-shot idempotent legacy data importer (`import-legacy`) for `org.lux.payment-economy`.
//!
//! Reads legacy Lux/Hexgate `hexgate.db` (read-only) and optional YAML/JSON config file, and
//! migrates all 11 payment/economy tables + `emby_user_accounts` balances into the plugin's
//! independent `<state-dir>/payment.db` and `provider-settings.json` (`0600`).

use std::{
    collections::BTreeMap,
    path::Path,
    str::FromStr,
    time::Duration,
};

use serde::Serialize;
use serde_json::Value;
use sqlx::{
    Column as _, Row as _, SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};

use super::{
    config::{PaymentGatewaySettings, write_private_json_file},
    store::PaymentEconomyStore,
};

const LEGACY_TABLES: &[&str] = &[
    "payment_products",
    "payment_orders",
    "payment_events",
    "payment_refunds",
    "wallet_transactions",
    "checkin_records",
    "economy_settings",
    "points_shop_items",
    "points_redeem_orders",
    "points_coupons",
    "points_coupon_claims",
];

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyImportSummary {
    pub source_db: String,
    pub target_db: String,
    pub migrated_wallets: usize,
    pub migrated_tables: BTreeMap<String, usize>,
    pub imported_provider_config: bool,
}

async fn table_exists(pool: &SqlitePool, table: &str) -> bool {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(table)
            .fetch_optional(pool)
            .await
            .ok()
            .flatten();
    row.is_some()
}

async fn table_columns(pool: &SqlitePool, table: &str) -> Result<Vec<String>, String> {
    let pragma = format!("PRAGMA table_info(\"{table}\")");
    let rows = sqlx::query(sqlx::AssertSqlSafe(pragma))
        .fetch_all(pool)
        .await
        .map_err(|err| format!("读取表 {table} 结构失败: {err}"))?;
    let mut cols = Vec::with_capacity(rows.len());
    for r in rows {
        let name: String = r
            .try_get("name")
            .map_err(|err| format!("解析表 {table} 字段名失败: {err}"))?;
        cols.push(name);
    }
    Ok(cols)
}

async fn copy_table_rows(
    src: &SqlitePool,
    dst: &SqlitePool,
    table: &str,
) -> Result<usize, String> {
    if !table_exists(src, table).await {
        return Ok(0);
    }
    let src_cols = table_columns(src, table).await?;
    let dst_cols = table_columns(dst, table).await?;
    let shared_cols: Vec<String> = src_cols
        .into_iter()
        .filter(|c| dst_cols.iter().any(|dc| dc.eq_ignore_ascii_case(c)))
        .collect();
    if shared_cols.is_empty() {
        return Ok(0);
    }

    let quoted_cols = shared_cols
        .iter()
        .map(|c| format!("\"{c}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let placeholders = vec!["?"; shared_cols.len()].join(", ");

    let select_sql = format!("SELECT {quoted_cols} FROM \"{table}\"");
    let insert_sql = format!("INSERT OR IGNORE INTO \"{table}\" ({quoted_cols}) VALUES ({placeholders})");

    let rows = sqlx::query(sqlx::AssertSqlSafe(select_sql))
        .fetch_all(src)
        .await
        .map_err(|err| format!("读取源表 {table} 失败: {err}"))?;

    let mut tx = dst
        .begin()
        .await
        .map_err(|err| format!("开启迁移事务失败: {err}"))?;
    let mut copied = 0usize;
    for row in rows {
        let mut q = sqlx::query(sqlx::AssertSqlSafe(insert_sql.clone()));
        for (idx, _col) in shared_cols.iter().enumerate() {
            // Bind preserving SQLite affinity (NULL / INTEGER / REAL / TEXT / BLOB).
            if let Ok(v) = row.try_get::<Option<i64>, _>(idx) {
                if let Some(n) = v {
                    q = q.bind(n);
                } else {
                    q = q.bind(Option::<String>::None);
                }
            } else if let Ok(v) = row.try_get::<Option<f64>, _>(idx) {
                q = q.bind(v);
            } else if let Ok(v) = row.try_get::<Option<String>, _>(idx) {
                q = q.bind(v);
            } else if let Ok(v) = row.try_get::<Option<Vec<u8>>, _>(idx) {
                q = q.bind(v);
            } else {
                let col_name = row.column(idx).name().to_owned();
                let _ = tx.rollback().await;
                return Err(format!("无法读取源表 {table} 字段 {col_name}"));
            }
        }
        let res = q
            .execute(&mut *tx)
            .await
            .map_err(|err| format!("写入目标表 {table} 失败: {err}"))?;
        if res.rows_affected() > 0 {
            copied += 1;
        }
    }
    tx.commit()
        .await
        .map_err(|err| format!("提交表 {table} 迁移事务失败: {err}"))?;
    Ok(copied)
}

async fn migrate_user_wallets(src: &SqlitePool, dst: &SqlitePool) -> Result<usize, String> {
    if !table_exists(src, "emby_user_accounts").await {
        return Ok(0);
    }
    let cols = table_columns(src, "emby_user_accounts").await?;
    let has_col = |name: &str| cols.iter().any(|c| c.eq_ignore_ascii_case(name));
    if !has_col("emby_user_id") {
        return Ok(0);
    }
    let uname_expr = if has_col("emby_user_name") {
        "COALESCE(emby_user_name, '')"
    } else if has_col("username") {
        "COALESCE(username, '')"
    } else {
        "''"
    };
    let granules_expr = if has_col("granules") {
        "COALESCE(granules, 0)"
    } else {
        "0"
    };
    let tier_expr = if has_col("membership_tier") {
        "COALESCE(membership_tier, '')"
    } else {
        "''"
    };
    let grace_expr = if has_col("grace_period_started_at") {
        "grace_period_started_at"
    } else {
        "NULL"
    };
    let sql = format!(
        "SELECT emby_user_id, {uname_expr}, {granules_expr}, {tier_expr}, {grace_expr}
         FROM emby_user_accounts WHERE emby_user_id IS NOT NULL AND emby_user_id != ''"
    );
    let rows: Vec<(String, String, i64, String, Option<String>)> =
        sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .fetch_all(src)
            .await
            .map_err(|err| format!("读取旧用户积分余额失败: {err}"))?;

    let mut tx = dst
        .begin()
        .await
        .map_err(|err| format!("开启钱包迁移事务失败: {err}"))?;
    let mut migrated = 0usize;
    for (uid, uname, bal, tier, grace) in rows {
        let res = sqlx::query(
            "INSERT INTO user_wallets (user_id, username, balance_granules, membership_tier, grace_started_at)
             VALUES (?, ?, ?, ?, ?)
             ON CONFLICT(user_id) DO NOTHING",
        )
        .bind(&uid)
        .bind(&uname)
        .bind(bal)
        .bind(&tier)
        .bind(&grace)
        .execute(&mut *tx)
        .await
        .map_err(|err| format!("写入用户钱包失败: {err}"))?;
        if res.rows_affected() > 0 {
            migrated += 1;
        }
    }
    tx.commit()
        .await
        .map_err(|err| format!("提交钱包迁移事务失败: {err}"))?;
    Ok(migrated)
}

fn import_legacy_provider_config(
    legacy_config_path: &Path,
    store: &PaymentEconomyStore,
) -> Result<bool, String> {
    let raw = std::fs::read_to_string(legacy_config_path)
        .map_err(|err| format!("读取旧配置文件失败: {err}"))?;
    let root: Value = if legacy_config_path
        .extension()
        .and_then(|s| s.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("json"))
    {
        serde_json::from_str(&raw).map_err(|err| format!("解析旧 JSON 配置失败: {err}"))?
    } else {
        serde_yaml_ng::from_str(&raw).map_err(|err| format!("解析旧 YAML 配置失败: {err}"))?
    };

    let Some(pay) = root.get("payment").and_then(Value::as_object) else {
        return Ok(false);
    };

    let mut settings: PaymentGatewaySettings = store.load_provider_settings();
    let str_at = |obj: &serde_json::Map<String, Value>, key: &str| -> Option<String> {
        obj.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };

    if let Some(v) = str_at(pay, "provider") {
        settings.provider = v.to_ascii_lowercase();
    }
    if let Some(v) = str_at(pay, "notify_base_url").or_else(|| str_at(pay, "notifyBaseUrl")) {
        settings.notify_base_url = v;
    }
    if let Some(v) = str_at(pay, "provisioning_secret").or_else(|| str_at(pay, "provisioningSecret"))
    {
        settings.provisioning_secret = v;
    }
    if let Some(v) = pay
        .get("refund_enabled")
        .or_else(|| pay.get("refundEnabled"))
        .and_then(Value::as_bool)
    {
        settings.refund_enabled = v;
    }

    if let Some(xp) = pay.get("xorpay").and_then(Value::as_object) {
        if let Some(v) = str_at(xp, "aid") {
            settings.xorpay_aid = v;
        }
        if let Some(v) = str_at(xp, "app_secret").or_else(|| str_at(xp, "appSecret")) {
            settings.xorpay_app_secret = v;
        }
        if let Some(v) = str_at(xp, "api_base").or_else(|| str_at(xp, "apiBase")) {
            settings.xorpay_api_base = v;
        }
        if let Some(v) = str_at(xp, "pay_type").or_else(|| str_at(xp, "payType")) {
            settings.xorpay_pay_type = v.to_ascii_lowercase();
        }
    }

    if let Some(ep) = pay.get("epay").and_then(Value::as_object) {
        if let Some(v) = str_at(ep, "gateway_url").or_else(|| str_at(ep, "gatewayUrl")) {
            settings.epay_gateway_url = v;
        }
        if let Some(v) = str_at(ep, "pid") {
            settings.epay_pid = v;
        }
        if let Some(v) = str_at(ep, "key") {
            settings.epay_key = v;
        }
        if let Some(v) = str_at(ep, "pay_type").or_else(|| str_at(ep, "payType")) {
            settings.epay_pay_type = v.to_ascii_lowercase();
        }
    }

    write_private_json_file(&store.provider_settings_path(), &settings)?;
    Ok(true)
}

pub async fn import_legacy(
    hexgate_db: &Path,
    legacy_config: Option<&Path>,
    state_dir: &Path,
) -> Result<LegacyImportSummary, String> {
    if !hexgate_db.is_file() {
        return Err(format!("源数据库文件不存在: {}", hexgate_db.display()));
    }
    let store = PaymentEconomyStore::open(state_dir.to_path_buf()).await?;
    let src_dsn = format!("sqlite://{}", hexgate_db.display());
    let src_opts = SqliteConnectOptions::from_str(&src_dsn)
        .map_err(|err| format!("解析源数据库连接串失败: {err}"))?
        .read_only(true)
        .busy_timeout(Duration::from_secs(5));
    let src_pool = SqlitePoolOptions::new()
        .max_connections(2)
        .connect_with(src_opts)
        .await
        .map_err(|err| format!("只读打开源数据库失败: {err}"))?;

    let mut migrated_tables = BTreeMap::new();
    for table in LEGACY_TABLES {
        let count = copy_table_rows(&src_pool, store.pool(), table).await?;
        migrated_tables.insert((*table).to_owned(), count);
    }
    let migrated_wallets = migrate_user_wallets(&src_pool, store.pool()).await?;

    let imported_provider_config = if let Some(cfg_path) = legacy_config {
        import_legacy_provider_config(cfg_path, &store)?
    } else {
        false
    };

    Ok(LegacyImportSummary {
        source_db: hexgate_db.display().to_string(),
        target_db: store.db_path().display().to_string(),
        migrated_wallets,
        migrated_tables,
        imported_provider_config,
    })
}
