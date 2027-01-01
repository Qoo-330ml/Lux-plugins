//! Atomic JSON state store for `org.lux.p115-void` inside `LUX_PLUGIN_STATE_DIR`.
//!
//! Persists:
//! - `settings.json` (`0600`): 115 credentials, temp dir CID, cleanup policy, naming templates
//! - `ledger.json` (`0600`): share batches, void STRM records, and temp-dir transfer cache

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use super::{p115_client::mask_cookie, parser::MediaKind, template::NamingTemplates};

const SETTINGS_FILE: &str = "settings.json";
const LEDGER_FILE: &str = "ledger.json";
const DEFAULT_LRU_MAX_ITEMS: usize = 20;
const DEFAULT_LRU_MAX_GB: u64 = 100;
const DEFAULT_DELAYED_DELETE_MINUTES: u64 = 30;
const DEFAULT_URL_CACHE_TTL_SECS: u64 = 300;
const DEFAULT_SELF_HOST_BATCH_SIZE: usize = 50;

static ATOMIC_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CleanupPolicy {
    #[default]
    LruPool,
    DelayedDelete,
    ImmediateDelete,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum NamingMode {
    #[default]
    Host,
    Custom,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AccountMode {
    #[default]
    Host,
    PluginCookie,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ImportMode {
    #[default]
    DirectReference,
    SelfRehost,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VoidPluginSettings {
    #[serde(default)]
    pub naming_mode: NamingMode,
    #[serde(default)]
    pub account_mode: AccountMode,
    #[serde(default)]
    pub host_account_name: String,
    #[serde(default)]
    pub share_owner_account_name: String,
    #[serde(default)]
    pub default_import_mode: ImportMode,
    #[serde(default = "default_self_host_batch_size")]
    pub self_host_batch_size: usize,
    #[serde(default)]
    pub cookie: String,
    #[serde(default)]
    pub temp_dir_cid: String,
    #[serde(default)]
    pub cleanup_policy: CleanupPolicy,
    #[serde(default = "default_lru_max_items")]
    pub lru_max_items: usize,
    #[serde(default = "default_lru_max_gb")]
    pub lru_max_gb: u64,
    #[serde(default = "default_delayed_delete_minutes")]
    pub delayed_delete_minutes: u64,
    #[serde(default)]
    pub clean_recycle_bin: bool,
    #[serde(default)]
    pub recycle_password: String,
    #[serde(default = "default_url_cache_ttl_secs")]
    pub url_cache_ttl_secs: u64,
    #[serde(default)]
    pub templates: NamingTemplates,
}

impl Default for VoidPluginSettings {
    fn default() -> Self {
        Self {
            naming_mode: NamingMode::Host,
            account_mode: AccountMode::Host,
            host_account_name: String::new(),
            share_owner_account_name: String::new(),
            default_import_mode: ImportMode::DirectReference,
            self_host_batch_size: default_self_host_batch_size(),
            cookie: String::new(),
            temp_dir_cid: String::new(),
            cleanup_policy: CleanupPolicy::LruPool,
            lru_max_items: default_lru_max_items(),
            lru_max_gb: default_lru_max_gb(),
            delayed_delete_minutes: default_delayed_delete_minutes(),
            clean_recycle_bin: false,
            recycle_password: String::new(),
            url_cache_ttl_secs: default_url_cache_ttl_secs(),
            templates: NamingTemplates::default(),
        }
    }
}

fn default_self_host_batch_size() -> usize {
    DEFAULT_SELF_HOST_BATCH_SIZE
}
fn default_lru_max_items() -> usize {
    DEFAULT_LRU_MAX_ITEMS
}
fn default_lru_max_gb() -> u64 {
    DEFAULT_LRU_MAX_GB
}
fn default_delayed_delete_minutes() -> u64 {
    DEFAULT_DELAYED_DELETE_MINUTES
}
fn default_url_cache_ttl_secs() -> u64 {
    DEFAULT_URL_CACHE_TTL_SECS
}

/// Safe public settings view returned to the admin workbench UI (never exposes raw secrets).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MaskedPluginSettings {
    pub naming_mode: NamingMode,
    pub account_mode: AccountMode,
    pub host_account_name: String,
    pub share_owner_account_name: String,
    pub default_import_mode: ImportMode,
    pub self_host_batch_size: usize,
    pub cookie_configured: bool,
    pub cookie_masked: String,
    pub temp_dir_cid: String,
    pub cleanup_policy: CleanupPolicy,
    pub lru_max_items: usize,
    pub lru_max_gb: u64,
    pub delayed_delete_minutes: u64,
    pub clean_recycle_bin: bool,
    pub recycle_password_configured: bool,
    pub url_cache_ttl_secs: u64,
    pub templates: NamingTemplates,
}

impl VoidPluginSettings {
    pub fn to_masked(&self) -> MaskedPluginSettings {
        let cookie_configured = !self.cookie.trim().is_empty();
        MaskedPluginSettings {
            naming_mode: self.naming_mode,
            account_mode: self.account_mode,
            host_account_name: self.host_account_name.clone(),
            share_owner_account_name: self.share_owner_account_name.clone(),
            default_import_mode: self.default_import_mode,
            self_host_batch_size: self.self_host_batch_size,
            cookie_configured,
            cookie_masked: if cookie_configured {
                mask_cookie(&self.cookie)
            } else {
                String::new()
            },
            temp_dir_cid: self.temp_dir_cid.clone(),
            cleanup_policy: self.cleanup_policy,
            lru_max_items: self.lru_max_items,
            lru_max_gb: self.lru_max_gb,
            delayed_delete_minutes: self.delayed_delete_minutes,
            clean_recycle_bin: self.clean_recycle_bin,
            recycle_password_configured: !self.recycle_password.trim().is_empty(),
            url_cache_ttl_secs: self.url_cache_ttl_secs,
            templates: self.templates.clone(),
        }
    }

    pub fn is_ready_for_playback(&self) -> bool {
        self.is_ready_for_playback_with_host(false)
    }

    pub fn is_ready_for_playback_with_host(&self, host_p115_available: bool) -> bool {
        let cid_ok = !self.temp_dir_cid.trim().is_empty() && self.temp_dir_cid.trim() != "0";
        if !cid_ok {
            return false;
        }
        match self.account_mode {
            AccountMode::Host => host_p115_available || !self.cookie.trim().is_empty(),
            AccountMode::PluginCookie => !self.cookie.trim().is_empty(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RecordStatus {
    #[default]
    Active,
    Invalid,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareBatchRecord {
    pub batch_id: String,
    pub share_code: String,
    pub receive_code: String,
    pub share_title: String,
    pub library_id: String,
    pub library_name: String,
    pub status: RecordStatus,
    pub created_at: i64,
    pub updated_at: i64,
    pub last_checked_at: Option<i64>,
    #[serde(default)]
    pub self_hosted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_share_code: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VoidStrmRecord {
    pub record_id: String,
    pub batch_id: String,
    pub share_code: String,
    pub receive_code: String,
    pub file_id: String,
    pub file_name: String,
    pub rel_path: String,
    pub size: u64,
    pub sha1: String,
    pub library_id: String,
    pub library_name: String,
    pub relative_path: String,
    pub media_kind: MediaKind,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub year: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tmdb_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub season: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub episode: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edition: Option<String>,
    pub status: RecordStatus,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_played_at: Option<i64>,
    #[serde(default)]
    pub self_hosted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_share_code: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TempCacheEntry {
    pub record_id: String,
    pub temp_fid: String,
    pub pick_code: String,
    pub file_name: String,
    pub size: u64,
    pub sha1: String,
    pub created_at: i64,
    pub last_used_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_after: Option<i64>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VoidLedger {
    #[serde(default)]
    pub batches: BTreeMap<String, ShareBatchRecord>,
    #[serde(default)]
    pub records: BTreeMap<String, VoidStrmRecord>,
    #[serde(default)]
    pub temp_cache: BTreeMap<String, TempCacheEntry>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerStats {
    pub batch_count: usize,
    pub record_count: usize,
    pub invalid_count: usize,
    pub temp_cache_count: usize,
    pub temp_cache_bytes: u64,
}

pub struct VoidStateStore {
    state_dir: PathBuf,
    settings: RwLock<VoidPluginSettings>,
    ledger: RwLock<VoidLedger>,
}

impl VoidStateStore {
    pub fn open(state_dir: PathBuf) -> Result<Self, String> {
        fs::create_dir_all(&state_dir).map_err(|err| format!("创建插件状态目录失败: {err}"))?;
        let settings = load_json_or_default::<VoidPluginSettings>(&state_dir.join(SETTINGS_FILE))?;
        let ledger = load_json_or_default::<VoidLedger>(&state_dir.join(LEDGER_FILE))?;
        Ok(Self {
            state_dir,
            settings: RwLock::new(settings),
            ledger: RwLock::new(ledger),
        })
    }

    /// Imports initial non-empty settings from `LUX_PLUGIN_CONFIG_PATH` if the plugin's own
    /// settings file has not configured them yet.
    pub async fn sync_from_host_config_file(&self, config_path: Option<&Path>) {
        let Some(path) = config_path else {
            return;
        };
        let Ok(raw) = fs::read_to_string(path) else {
            return;
        };
        let Ok(json) = serde_json::from_str::<serde_json::Value>(&raw) else {
            return;
        };
        let mut settings = self.settings.write().await;
        let mut changed = false;
        if settings.cookie.trim().is_empty()
            && let Some(c) = json
                .get("cookie")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            settings.cookie = c.to_owned();
            changed = true;
        }
        if settings.temp_dir_cid.trim().is_empty()
            && let Some(cid) = json
                .get("tempDirCid")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            settings.temp_dir_cid = cid.to_owned();
            changed = true;
        }
        if changed {
            let _ = write_json_atomic(&self.state_dir.join(SETTINGS_FILE), &*settings);
        }
    }

    pub async fn settings(&self) -> VoidPluginSettings {
        self.settings.read().await.clone()
    }

    pub async fn update_settings<F>(&self, mutate: F) -> Result<VoidPluginSettings, String>
    where
        F: FnOnce(&mut VoidPluginSettings) -> Result<(), String>,
    {
        let mut guard = self.settings.write().await;
        mutate(&mut guard)?;
        write_json_atomic(&self.state_dir.join(SETTINGS_FILE), &*guard)?;
        Ok(guard.clone())
    }

    pub async fn ledger_snapshot(&self) -> VoidLedger {
        self.ledger.read().await.clone()
    }

    pub async fn stats(&self) -> LedgerStats {
        let guard = self.ledger.read().await;
        let invalid_count = guard
            .records
            .values()
            .filter(|r| r.status == RecordStatus::Invalid)
            .count();
        let temp_cache_bytes = guard.temp_cache.values().map(|c| c.size).sum();
        LedgerStats {
            batch_count: guard.batches.len(),
            record_count: guard.records.len(),
            invalid_count,
            temp_cache_count: guard.temp_cache.len(),
            temp_cache_bytes,
        }
    }

    pub async fn get_record(&self, record_id: &str) -> Option<VoidStrmRecord> {
        self.ledger.read().await.records.get(record_id).cloned()
    }

    pub async fn get_temp_cache(&self, record_id: &str) -> Option<TempCacheEntry> {
        self.ledger.read().await.temp_cache.get(record_id).cloned()
    }

    pub async fn find_record_by_library_path(
        &self,
        library_id: &str,
        relative_path: &str,
    ) -> Option<VoidStrmRecord> {
        let guard = self.ledger.read().await;
        guard
            .records
            .values()
            .find(|r| r.library_id == library_id && r.relative_path == relative_path)
            .cloned()
    }

    pub async fn mutate_ledger<F, R>(&self, mutate: F) -> Result<R, String>
    where
        F: FnOnce(&mut VoidLedger) -> R,
    {
        let mut guard = self.ledger.write().await;
        let out = mutate(&mut guard);
        write_json_atomic(&self.state_dir.join(LEDGER_FILE), &*guard)?;
        Ok(out)
    }

    /// Inserts or refreshes a temp cache entry and returns entries evicted by LRU count/size caps.
    pub async fn record_temp_cache_and_select_evictions(
        &self,
        entry: TempCacheEntry,
        policy: CleanupPolicy,
        lru_max_items: usize,
        lru_max_gb: u64,
    ) -> Result<Vec<TempCacheEntry>, String> {
        self.mutate_ledger(|ledger| {
            let keep_id = entry.record_id.clone();
            ledger.temp_cache.insert(keep_id.clone(), entry);
            if policy != CleanupPolicy::LruPool {
                return Vec::new();
            }
            select_lru_evictions(&mut ledger.temp_cache, &keep_id, lru_max_items, lru_max_gb)
        })
        .await
    }

    pub async fn take_expired_temp_cache(
        &self,
        now_ts: i64,
    ) -> Result<Vec<TempCacheEntry>, String> {
        self.mutate_ledger(|ledger| {
            let expired_ids: Vec<String> = ledger
                .temp_cache
                .values()
                .filter(|c| c.delete_after.is_some_and(|deadline| deadline <= now_ts))
                .map(|c| c.record_id.clone())
                .collect();
            let mut removed = Vec::with_capacity(expired_ids.len());
            for id in expired_ids {
                if let Some(entry) = ledger.temp_cache.remove(&id) {
                    removed.push(entry);
                }
            }
            removed
        })
        .await
    }

    pub async fn take_all_temp_cache(&self) -> Result<Vec<TempCacheEntry>, String> {
        self.mutate_ledger(|ledger| {
            let entries: Vec<TempCacheEntry> = ledger.temp_cache.values().cloned().collect();
            ledger.temp_cache.clear();
            entries
        })
        .await
    }
}

pub fn select_lru_evictions(
    cache: &mut BTreeMap<String, TempCacheEntry>,
    protected_record_id: &str,
    max_items: usize,
    max_gb: u64,
) -> Vec<TempCacheEntry> {
    let eff_max_items = max_items.max(1);
    let max_bytes = max_gb.saturating_mul(1024 * 1024 * 1024);

    let mut ordered: Vec<(String, i64, u64)> = cache
        .values()
        .filter(|e| e.record_id != protected_record_id)
        .map(|e| (e.record_id.clone(), e.last_used_at, e.size))
        .collect();
    // Oldest `last_used_at` first
    ordered.sort_by_key(|(id, ts, _)| (*ts, id.clone()));

    let mut total_items = cache.len();
    let mut total_bytes: u64 = cache.values().map(|e| e.size).sum();
    let mut evicted = Vec::new();

    for (id, _, size) in ordered {
        let over_items = total_items > eff_max_items;
        let over_bytes = max_bytes > 0 && total_bytes > max_bytes;
        if !over_items && !over_bytes {
            break;
        }
        if let Some(entry) = cache.remove(&id) {
            total_items = total_items.saturating_sub(1);
            total_bytes = total_bytes.saturating_sub(size);
            evicted.push(entry);
        }
    }
    evicted
}

pub fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn generate_record_id(prefix: &str) -> String {
    let seq = ATOMIC_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{prefix}_{:x}_{:x}_{:x}", std::process::id(), nanos, seq)
}

fn load_json_or_default<T: for<'de> Deserialize<'de> + Default>(path: &Path) -> Result<T, String> {
    if !path.exists() {
        return Ok(T::default());
    }
    let raw = fs::read_to_string(path)
        .map_err(|err| format!("读取状态文件 {} 失败: {err}", path.display()))?;
    if raw.trim().is_empty() {
        return Ok(T::default());
    }
    serde_json::from_str(&raw).map_err(|err| format!("解析状态文件 {} 失败: {err}", path.display()))
}

fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("无效状态文件路径: {}", path.display()))?;
    fs::create_dir_all(parent).map_err(|err| format!("创建状态目录失败: {err}"))?;

    let seq = ATOMIC_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".{}.tmp.{}.{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("state"),
        std::process::id(),
        seq
    );
    let tmp_path = parent.join(tmp_name);
    let serialized =
        serde_json::to_vec_pretty(value).map_err(|err| format!("序列化状态失败: {err}"))?;
    fs::write(&tmp_path, serialized).map_err(|err| format!("写入临时状态文件失败: {err}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
    }
    fs::rename(&tmp_path, path).map_err(|err| {
        let _ = fs::remove_file(&tmp_path);
        format!("原子替换状态文件失败: {err}")
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lru_eviction_removes_oldest_by_count_and_bytes_while_protecting_current() {
        let mut cache = BTreeMap::new();
        for i in 1..=4 {
            let id = format!("rec_{i}");
            cache.insert(
                id.clone(),
                TempCacheEntry {
                    record_id: id,
                    temp_fid: format!("fid_{i}"),
                    pick_code: format!("pc_{i}"),
                    file_name: format!("f{i}.mkv"),
                    size: 1024 * 1024 * 1024, // 1 GiB each
                    sha1: String::new(),
                    created_at: i * 10,
                    last_used_at: i * 10,
                    delete_after: None,
                },
            );
        }
        // Cap at 2 items; protect rec_4
        let evicted = select_lru_evictions(&mut cache, "rec_4", 2, 100);
        assert_eq!(evicted.len(), 2);
        assert_eq!(evicted[0].record_id, "rec_1");
        assert_eq!(evicted[1].record_id, "rec_2");
        assert!(cache.contains_key("rec_3"));
        assert!(cache.contains_key("rec_4"));
    }

    #[tokio::test]
    async fn persists_settings_and_masks_cookie() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = VoidStateStore::open(dir.path().to_path_buf()).expect("open");
        store
            .update_settings(|s| {
                s.cookie = "UID=99999_A1_1; CID=secret1; SEID=secret2".to_owned();
                s.temp_dir_cid = "123456789".to_owned();
                Ok(())
            })
            .await
            .expect("update");

        let reopened = VoidStateStore::open(dir.path().to_path_buf()).expect("reopen");
        let s = reopened.settings().await;
        assert!(s.is_ready_for_playback());
        let masked = s.to_masked();
        assert!(masked.cookie_configured);
        assert!(!masked.cookie_masked.contains("secret1"));
        assert_eq!(masked.temp_dir_cid, "123456789");
    }
}
