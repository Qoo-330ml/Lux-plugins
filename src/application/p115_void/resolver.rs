//! On-demand `strm.resolve` playback resolver for `lux-plugin://org.lux.p115-void/v1/<record_id>`.
//!
//! Features:
//! - Single-flight coalescing per `record_id`
//! - Short-lived in-memory direct URL cache keyed by `(record_id, ua_hash)`
//! - 3 temp-file cleanup policies: LRU Cache Pool (default), Delayed Delete, Immediate Delete

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use sha2::{Digest as _, Sha256};
use tokio::sync::{Mutex, RwLock};

use super::{
    PLUGIN_ID,
    host_client::{HostGateway, is_host_capability_unavailable},
    p115_client::{DriveFileEntry, P115AccountTarget, P115Error, P115Executor, UA_DEFAULT_PLAYER},
    store::{
        AccountMode, CleanupPolicy, TempCacheEntry, VoidPluginSettings, VoidStateStore,
        VoidStrmRecord, now_unix_secs,
    },
};

const TARGET_PREFIX: &str = "lux-plugin://org.lux.p115-void/v1/";

pub fn build_strm_target(record_id: &str) -> String {
    format!("{TARGET_PREFIX}{record_id}")
}

pub fn parse_strm_target(target: &str) -> Option<&str> {
    let trimmed = target.trim();
    let rest = trimmed.strip_prefix(TARGET_PREFIX)?;
    let record_id = rest.split(['?', '#']).next().unwrap_or("").trim();
    if record_id.is_empty()
        || record_id.contains('/')
        || record_id.contains("..")
        || record_id.len() > 128
    {
        return None;
    }
    Some(record_id)
}

#[derive(Clone, Debug)]
struct CachedDirectUrl {
    url: String,
    expires_at: Instant,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ResolveOutcome {
    Resolved { url: String },
    Unsupported,
}

pub struct VoidStrmResolver {
    store: Arc<VoidStateStore>,
    host: Arc<dyn HostGateway>,
    executor: Arc<P115Executor>,
    url_cache: RwLock<HashMap<(String, String), CachedDirectUrl>>,
    inflight_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl VoidStrmResolver {
    pub fn new(
        store: Arc<VoidStateStore>,
        host: Arc<dyn HostGateway>,
        executor: Arc<P115Executor>,
    ) -> Self {
        Self {
            store,
            host,
            executor,
            url_cache: RwLock::new(HashMap::new()),
            inflight_locks: Mutex::new(HashMap::new()),
        }
    }

    pub async fn clear_url_cache(&self) {
        self.url_cache.write().await.clear();
    }

    async fn resolve_target(
        &self,
        settings: &VoidPluginSettings,
    ) -> Result<P115AccountTarget, String> {
        match settings.account_mode {
            AccountMode::PluginCookie => {
                if settings.cookie.trim().is_empty() {
                    Err("115 Cookie 尚未配置，请先在插件工作台「账号与策略」中设置".to_owned())
                } else {
                    Ok(P115AccountTarget::PluginCookie(settings.cookie.clone()))
                }
            }
            AccountMode::Host => match self.host.p115_list_accounts().await {
                Ok(res) if res.accounts.iter().any(|a| a.enabled) => {
                    let chosen = settings.host_account_name.trim();
                    Ok(P115AccountTarget::HostAccount(
                        (!chosen.is_empty()).then(|| chosen.to_owned()),
                    ))
                }
                Ok(_) => {
                    if !settings.cookie.trim().is_empty() {
                        Ok(P115AccountTarget::PluginCookie(settings.cookie.clone()))
                    } else {
                        Err("宿主 115 账号池尚未配置可用账号，请先在 Lux 网盘设置中添加账号或切换为插件独立 Cookie".to_owned())
                    }
                }
                Err(err) if is_host_capability_unavailable(&err) => {
                    if !settings.cookie.trim().is_empty() {
                        Ok(P115AccountTarget::PluginCookie(settings.cookie.clone()))
                    } else {
                        Err("当前宿主未启用 115 账号池代理，请在「账号与策略」切换为插件独立 Cookie 并填写 Cookie".to_owned())
                    }
                }
                Err(err) => Err(format!("查询宿主 115 账号池失败: {err}")),
            },
        }
    }

    pub async fn resolve(
        &self,
        target: &str,
        user_agent: Option<&str>,
    ) -> Result<ResolveOutcome, String> {
        let Some(record_id) = parse_strm_target(target) else {
            return Ok(ResolveOutcome::Unsupported);
        };
        let eff_ua = user_agent
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(UA_DEFAULT_PLAYER);
        let ua_hash = hash_ua(eff_ua);
        let cache_key = (record_id.to_owned(), ua_hash);

        if let Some(url) = self.get_cached_url(&cache_key).await {
            return Ok(ResolveOutcome::Resolved { url });
        }

        // Single-flight lock per record_id so concurrent player probes share one transfer.
        let lock = self.record_lock(record_id).await;
        let _guard = lock.lock().await;

        // Re-check URL cache after acquiring lock.
        if let Some(url) = self.get_cached_url(&cache_key).await {
            return Ok(ResolveOutcome::Resolved { url });
        }

        let record = self.store.get_record(record_id).await.ok_or_else(|| {
            format!("虚空账本中不存在该记录 ({PLUGIN_ID}/{record_id})，可能已被删除")
        })?;
        let settings = self.store.settings().await;
        let account_target = self.resolve_target(&settings).await?;
        let temp_cid = settings.temp_dir_cid.trim();
        if temp_cid.is_empty() || temp_cid == "0" {
            return Err(
                "隔离临时目录 CID 尚未配置（禁止使用根目录 0），请先在「账号与策略」中设置"
                    .to_owned(),
            );
        }

        // Fast path: reuse existing temp-dir cache entry if still valid in 115.
        if let Some(existing) = self.store.get_temp_cache(record_id).await {
            match self
                .executor
                .download_url_with_ua(&account_target, &existing.pick_code, eff_ua)
                .await
            {
                Ok(url) => {
                    let now = now_unix_secs();
                    let mut refreshed = existing;
                    refreshed.last_used_at = now;
                    if settings.cleanup_policy == CleanupPolicy::DelayedDelete {
                        refreshed.delete_after =
                            Some(now + (settings.delayed_delete_minutes.max(1) * 60) as i64);
                    }
                    let _ = self
                        .store
                        .record_temp_cache_and_select_evictions(
                            refreshed,
                            settings.cleanup_policy,
                            settings.lru_max_items,
                            settings.lru_max_gb,
                        )
                        .await;
                    self.put_cached_url(cache_key, url.clone(), settings.url_cache_ttl_secs)
                        .await;
                    self.touch_last_played(record_id).await;
                    return Ok(ResolveOutcome::Resolved { url });
                }
                Err(err) if err.is_auth_or_risk() => {
                    return Err(err.to_string());
                }
                Err(_) => {
                    // Cached temp file vanished or pickcode expired; remove stale entry and re-transfer.
                    let _ = self
                        .store
                        .mutate_ledger(|ledger| {
                            ledger.temp_cache.remove(record_id);
                        })
                        .await;
                }
            }
        }

        // Cold path: single-file transfer into isolated temp_dir_cid -> locate fid/pc -> downurl.
        self.executor
            .share_receive(
                &account_target,
                &record.share_code,
                &record.receive_code,
                temp_cid,
                std::slice::from_ref(&record.file_id),
            )
            .await
            .map_err(|err| format!("转存分享文件到临时目录失败: {err}"))?;

        let received = self
            .locate_received_file(&account_target, temp_cid, &record)
            .await?;

        let url = self
            .executor
            .download_url_with_ua(&account_target, &received.pick_code, eff_ua)
            .await
            .map_err(|err| format!("换取 115 直链失败: {err}"))?;

        let now = now_unix_secs();
        match settings.cleanup_policy {
            CleanupPolicy::ImmediateDelete => {
                let _ = self
                    .executor
                    .delete_files(&account_target, std::slice::from_ref(&received.fid))
                    .await;
                if settings.clean_recycle_bin {
                    let _ = self
                        .executor
                        .clean_recycle_bin(&account_target, &settings.recycle_password)
                        .await;
                }
            }
            CleanupPolicy::DelayedDelete => {
                let delete_after =
                    now + (settings.delayed_delete_minutes.max(1).saturating_mul(60)) as i64;
                let entry = TempCacheEntry {
                    record_id: record_id.to_owned(),
                    temp_fid: received.fid,
                    pick_code: received.pick_code,
                    file_name: received.name,
                    size: if received.size > 0 {
                        received.size
                    } else {
                        record.size
                    },
                    sha1: received.sha1,
                    created_at: now,
                    last_used_at: now,
                    delete_after: Some(delete_after),
                };
                let _ = self
                    .store
                    .record_temp_cache_and_select_evictions(
                        entry,
                        CleanupPolicy::DelayedDelete,
                        settings.lru_max_items,
                        settings.lru_max_gb,
                    )
                    .await;
            }
            CleanupPolicy::LruPool => {
                let entry = TempCacheEntry {
                    record_id: record_id.to_owned(),
                    temp_fid: received.fid,
                    pick_code: received.pick_code,
                    file_name: received.name,
                    size: if received.size > 0 {
                        received.size
                    } else {
                        record.size
                    },
                    sha1: received.sha1,
                    created_at: now,
                    last_used_at: now,
                    delete_after: None,
                };
                if let Ok(evicted) = self
                    .store
                    .record_temp_cache_and_select_evictions(
                        entry,
                        CleanupPolicy::LruPool,
                        settings.lru_max_items,
                        settings.lru_max_gb,
                    )
                    .await
                    && !evicted.is_empty()
                {
                    let fids: Vec<String> = evicted.into_iter().map(|e| e.temp_fid).collect();
                    let _ = self.executor.delete_files(&account_target, &fids).await;
                    if settings.clean_recycle_bin {
                        let _ = self
                            .executor
                            .clean_recycle_bin(&account_target, &settings.recycle_password)
                            .await;
                    }
                }
            }
        }

        self.put_cached_url(cache_key, url.clone(), settings.url_cache_ttl_secs)
            .await;
        self.touch_last_played(record_id).await;
        Ok(ResolveOutcome::Resolved { url })
    }

    async fn locate_received_file(
        &self,
        account_target: &P115AccountTarget,
        temp_cid: &str,
        record: &VoidStrmRecord,
    ) -> Result<DriveFileEntry, String> {
        let mut last_err: Option<P115Error> = None;
        for attempt in 0..3 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(350)).await;
            }
            match self
                .executor
                .list_dir_files(account_target, temp_cid, 200)
                .await
            {
                Ok(entries) => {
                    if let Some(found) = match_received_entry(&entries, record) {
                        return Ok(found);
                    }
                }
                Err(err) => {
                    if err.is_auth_or_risk() || err.is_not_found() {
                        return Err(format!("读取临时目录文件列表失败: {err}"));
                    }
                    last_err = Some(err);
                }
            }
        }
        Err(match last_err {
            Some(err) => format!("转存后未能读取临时目录文件: {err}"),
            None => format!("转存完成但在临时目录中未定位到文件: {}", record.file_name),
        })
    }

    /// Reaps expired temp files for `DelayedDelete` mode.
    pub async fn sweep_expired_temp_files(&self) -> usize {
        let settings = self.store.settings().await;
        let Ok(account_target) = self.resolve_target(&settings).await else {
            return 0;
        };
        let Ok(expired) = self.store.take_expired_temp_cache(now_unix_secs()).await else {
            return 0;
        };
        if expired.is_empty() {
            return 0;
        }
        let count = expired.len();
        let fids: Vec<String> = expired.into_iter().map(|e| e.temp_fid).collect();
        let _ = self.executor.delete_files(&account_target, &fids).await;
        if settings.clean_recycle_bin {
            let _ = self
                .executor
                .clean_recycle_bin(&account_target, &settings.recycle_password)
                .await;
        }
        count
    }

    /// Deletes all tracked files in the isolated temp directory and flushes in-memory URL cache.
    pub async fn purge_all_temp_cache(&self) -> Result<usize, String> {
        let settings = self.store.settings().await;
        let entries = self.store.take_all_temp_cache().await?;
        self.clear_url_cache().await;
        if entries.is_empty() {
            return Ok(0);
        }
        let count = entries.len();
        if let Ok(account_target) = self.resolve_target(&settings).await {
            let fids: Vec<String> = entries.into_iter().map(|e| e.temp_fid).collect();
            self.executor
                .delete_files(&account_target, &fids)
                .await
                .map_err(|err| format!("清理 115 临时目录失败: {err}"))?;
            if settings.clean_recycle_bin {
                let _ = self
                    .executor
                    .clean_recycle_bin(&account_target, &settings.recycle_password)
                    .await;
            }
        }
        Ok(count)
    }

    async fn record_lock(&self, record_id: &str) -> Arc<Mutex<()>> {
        let mut guard = self.inflight_locks.lock().await;
        Arc::clone(
            guard
                .entry(record_id.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    async fn get_cached_url(&self, key: &(String, String)) -> Option<String> {
        let now = Instant::now();
        let guard = self.url_cache.read().await;
        guard
            .get(key)
            .filter(|entry| entry.expires_at > now)
            .map(|entry| entry.url.clone())
    }

    async fn put_cached_url(&self, key: (String, String), url: String, ttl_secs: u64) {
        if ttl_secs == 0 {
            return;
        }
        let mut guard = self.url_cache.write().await;
        let now = Instant::now();
        guard.retain(|_, v| v.expires_at > now);
        guard.insert(
            key,
            CachedDirectUrl {
                url,
                expires_at: now + Duration::from_secs(ttl_secs.clamp(30, 3600)),
            },
        );
    }

    async fn touch_last_played(&self, record_id: &str) {
        let now = now_unix_secs();
        let _ = self
            .store
            .mutate_ledger(|ledger| {
                if let Some(rec) = ledger.records.get_mut(record_id) {
                    rec.last_played_at = Some(now);
                }
            })
            .await;
    }
}

fn match_received_entry(
    entries: &[DriveFileEntry],
    record: &VoidStrmRecord,
) -> Option<DriveFileEntry> {
    let files: Vec<&DriveFileEntry> = entries
        .iter()
        .filter(|e| !e.is_dir && !e.pick_code.is_empty())
        .collect();
    // 1. Exact SHA-1 match (strongest)
    if !record.sha1.is_empty()
        && let Some(found) = files
            .iter()
            .find(|e| e.sha1.eq_ignore_ascii_case(&record.sha1))
    {
        return Some((*found).clone());
    }
    // 2. Exact filename + size match
    if record.size > 0
        && let Some(found) = files
            .iter()
            .find(|e| e.name == record.file_name && e.size == record.size)
    {
        return Some((*found).clone());
    }
    // 3. Exact filename match
    files
        .iter()
        .find(|e| e.name == record.file_name)
        .map(|e| (*e).clone())
}

fn hash_ua(ua: &str) -> String {
    let digest = Sha256::digest(ua.as_bytes());
    let mut out = String::with_capacity(16);
    for b in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_and_rejects_foreign_or_traversal_targets() {
        assert_eq!(
            parse_strm_target("lux-plugin://org.lux.p115-void/v1/rec_12345"),
            Some("rec_12345")
        );
        assert_eq!(
            parse_strm_target("lux-plugin://org.lux.other/v1/rec_12345"),
            None
        );
        assert_eq!(
            parse_strm_target("lux-plugin://org.lux.p115-void/v1/../escape"),
            None
        );
        assert_eq!(parse_strm_target("https://example.com/video.mkv"), None);
    }
}
