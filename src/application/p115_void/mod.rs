//! `org.lux.p115-void`: 115 Cloud Share Virtual STRM Library plugin ("虚空库").
//!
//! Built on top of Lux's ADR-057 generic plugin primitives:
//! - `lux-plugin://org.lux.p115-void/v1/<record_id>` playback resolution (`strm.resolve`)
//! - Reverse Host RPCs (`host.library.list`, `host.metadata.search`, `host.strm.*`)
//! - Embedded 4-tab Admin Workbench UI served over `lux-uds.v1` `/ui` proxy (`ui.panel`)

pub mod host_client;
pub mod m115;
pub mod p115_client;
pub mod parser;
pub mod resolver;
pub mod store;
pub mod template;
pub mod ui;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::application::plugin_protocol::{PluginRequest, PluginResponse, PluginRpcError};

use self::{
    host_client::{
        HostGateway, HostLibrarySummary, HostMetadataSearchItem, HostMetadataSearchRequest,
        HostOrganizerNamingConfigResult, HostP115AccountSummary, HostStrmDeleteRequest,
        HostStrmTriggerScanRequest, HostStrmUpsertRequest, is_host_capability_unavailable,
    },
    p115_client::{
        AccountProfile, DriveFileEntry, P115AccountTarget, P115Backend, P115Client, P115Endpoints,
        P115Executor, ShareFileEntry, normalize_cookie, parse_share_links,
    },
    parser::{MediaKind, parse_share_media_file},
    resolver::{ResolveOutcome, VoidStrmResolver, build_strm_target},
    store::{
        AccountMode, CleanupPolicy, ImportMode, LedgerStats, MaskedPluginSettings, NamingMode,
        RecordStatus, ShareBatchRecord, VoidPluginSettings, VoidStateStore, VoidStrmRecord,
        generate_record_id, now_unix_secs,
    },
    template::{
        NamingTemplates, TemplateContext, normalize_relative_strm_path, render_strm_relative_path,
    },
};

pub const PLUGIN_ID: &str = "org.lux.p115-void";
pub const PLUGIN_NAME: &str = "115 虚空库工作台";
pub const PLUGIN_VERSION: &str = "0.3.0";
pub const PLUGIN_API_VERSION: u32 = 3;
const MAX_SCAN_PATHS_PER_CALL: usize = 500;
const MAX_DRIVE_WASH_FOLDERS_PER_BATCH: usize = 50;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PreviewStatus {
    Matched,
    NeedsConfirm,
    Conflict,
    Skipped,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewItemDto {
    pub temp_id: String,
    pub group_key: String,
    pub share_code: String,
    pub receive_code: String,
    pub share_title: String,
    pub file_id: String,
    pub file_name: String,
    pub rel_dir: String,
    pub rel_path: String,
    pub size: u64,
    pub sha1: String,
    pub media_kind: MediaKind,
    pub title: String,
    pub original_title: Option<String>,
    pub year: Option<i32>,
    pub tmdb_id: Option<String>,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub resolution: Option<String>,
    pub edition: Option<String>,
    pub raw_stem: String,
    pub use_fallback: bool,
    pub relative_path: String,
    pub status: PreviewStatus,
    pub selected: bool,
    pub overwrite: bool,
    pub reason: Option<String>,
    pub conflict_record_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewGroupDto {
    pub group_key: String,
    pub share_code: String,
    pub receive_code: String,
    pub share_title: String,
    pub media_kind: MediaKind,
    pub title: String,
    pub original_title: Option<String>,
    pub year: Option<i32>,
    pub tmdb_id: Option<String>,
    pub poster_url: Option<String>,
    pub item_count: usize,
    pub matched_provider: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SharePreviewResponse {
    pub library_id: String,
    pub library_name: String,
    pub library_type: String,
    pub groups: Vec<PreviewGroupDto>,
    pub items: Vec<PreviewItemDto>,
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub folder_video_counts: HashMap<String, usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub truncated_folder_cids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_account_name: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveBrowseResponse {
    pub cid: String,
    pub entries: Vec<DriveFileEntry>,
    pub total: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveFolderTarget {
    pub cid: String,
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrivePreviewRequest {
    pub folders: Vec<DriveFolderTarget>,
    pub library_id: String,
    #[serde(default)]
    pub account_name: Option<String>,
    #[serde(default)]
    pub max_depth: usize,
    #[serde(default = "default_true")]
    pub auto_match_metadata: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DriveDeleteMode {
    #[default]
    DeleteFolder,
    DeleteFilesOnly,
    KeepSource,
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveWashCommitRequest {
    pub library_id: String,
    #[serde(default)]
    pub library_name: String,
    #[serde(default)]
    pub account_name: Option<String>,
    pub items: Vec<CommitItemInput>,
    #[serde(default = "default_true")]
    pub trigger_scan: bool,
    #[serde(default)]
    pub delete_mode: DriveDeleteMode,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub folder_video_counts: HashMap<String, usize>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub truncated_folder_cids: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveWashFolderOutcome {
    pub folder_cid: String,
    pub folder_name: String,
    pub share_code: Option<String>,
    pub receive_code: Option<String>,
    pub created_count: usize,
    pub updated_count: usize,
    pub failed_count: usize,
    pub deleted_source: bool,
    pub deleted_kind: String,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveWashCommitResponse {
    pub created_count: usize,
    pub updated_count: usize,
    pub washed_folder_count: usize,
    pub deleted_folder_count: usize,
    pub deleted_file_count: usize,
    pub folders: Vec<DriveWashFolderOutcome>,
    pub failed: Vec<CommitFailure>,
    pub warnings: Vec<String>,
    pub scan_job_ids: Vec<String>,
    pub record_ids: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SharePreviewRequest {
    pub links_text: String,
    pub library_id: String,
    #[serde(default)]
    pub max_depth: usize,
    #[serde(default = "default_true")]
    pub auto_match_metadata: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommitItemInput {
    pub share_code: String,
    pub receive_code: String,
    #[serde(default)]
    pub share_title: String,
    pub file_id: String,
    pub file_name: String,
    #[serde(default)]
    pub rel_path: String,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub sha1: String,
    pub media_kind: MediaKind,
    pub title: String,
    #[serde(default)]
    pub original_title: Option<String>,
    #[serde(default)]
    pub year: Option<i32>,
    #[serde(default)]
    pub tmdb_id: Option<String>,
    #[serde(default)]
    pub season: Option<u32>,
    #[serde(default)]
    pub episode: Option<u32>,
    #[serde(default)]
    pub resolution: Option<String>,
    #[serde(default)]
    pub edition: Option<String>,
    pub relative_path: String,
    #[serde(default)]
    pub overwrite: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareCommitRequest {
    pub library_id: String,
    #[serde(default)]
    pub library_name: String,
    pub items: Vec<CommitItemInput>,
    #[serde(default = "default_true")]
    pub trigger_scan: bool,
    #[serde(default)]
    pub import_mode: Option<ImportMode>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareCommitResponse {
    pub created_count: usize,
    pub updated_count: usize,
    pub self_hosted_count: usize,
    pub failed: Vec<CommitFailure>,
    pub rehost_warnings: Vec<String>,
    pub scan_job_ids: Vec<String>,
    pub record_ids: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RehostBatchResponse {
    pub batch_id: String,
    pub rehosted_count: usize,
    pub failed_count: usize,
    pub new_share_codes: Vec<String>,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CommitFailure {
    pub file_name: String,
    pub relative_path: String,
    pub error: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReorganizeItemInput {
    pub record_id: String,
    pub media_kind: MediaKind,
    pub title: String,
    #[serde(default)]
    pub original_title: Option<String>,
    #[serde(default)]
    pub year: Option<i32>,
    #[serde(default)]
    pub tmdb_id: Option<String>,
    #[serde(default)]
    pub season: Option<u32>,
    #[serde(default)]
    pub episode: Option<u32>,
    #[serde(default)]
    pub resolution: Option<String>,
    #[serde(default)]
    pub edition: Option<String>,
    #[serde(default)]
    pub relative_path: Option<String>,
    #[serde(default)]
    pub use_fallback: bool,
    #[serde(default = "default_true")]
    pub overwrite: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReorganizeResponse {
    pub updated_count: usize,
    pub renamed_count: usize,
    pub failed: Vec<CommitFailure>,
    pub scan_job_ids: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteLedgerRequest {
    #[serde(default)]
    pub record_ids: Vec<String>,
    #[serde(default)]
    pub batch_id: Option<String>,
    #[serde(default = "default_true")]
    pub delete_strm_files: bool,
    #[serde(default = "default_true")]
    pub trigger_scan: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteLedgerResponse {
    pub deleted_count: usize,
    pub scan_job_ids: Vec<String>,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BootstrapResponse {
    pub plugin_id: String,
    pub plugin_version: String,
    pub libraries: Vec<HostLibrarySummary>,
    pub library_error: Option<String>,
    pub settings: MaskedPluginSettings,
    pub effective_templates: NamingTemplates,
    pub using_host_naming: bool,
    pub host_naming: Option<HostOrganizerNamingConfigResult>,
    pub host_accounts: Vec<HostP115AccountSummary>,
    pub host_p115_available: bool,
    pub host_p115_error: Option<String>,
    pub stats: LedgerStats,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerViewResponse {
    pub batches: Vec<ShareBatchRecord>,
    pub records: Vec<VoidStrmRecord>,
    pub stats: LedgerStats,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateTemplatesRequest {
    #[serde(default)]
    pub naming_mode: Option<NamingMode>,
    #[serde(flatten)]
    pub templates: NamingTemplates,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateSettingsRequest {
    #[serde(default)]
    pub naming_mode: Option<NamingMode>,
    #[serde(default)]
    pub account_mode: Option<AccountMode>,
    #[serde(default)]
    pub host_account_name: Option<String>,
    #[serde(default)]
    pub share_owner_account_name: Option<String>,
    #[serde(default)]
    pub default_import_mode: Option<ImportMode>,
    #[serde(default)]
    pub self_host_batch_size: Option<usize>,
    #[serde(default)]
    pub cookie: Option<String>,
    #[serde(default)]
    pub clear_cookie: bool,
    #[serde(default)]
    pub temp_dir_cid: Option<String>,
    #[serde(default)]
    pub create_temp_dir_name: Option<String>,
    #[serde(default)]
    pub cleanup_policy: Option<CleanupPolicy>,
    #[serde(default)]
    pub lru_max_items: Option<usize>,
    #[serde(default)]
    pub lru_max_gb: Option<u64>,
    #[serde(default)]
    pub delayed_delete_minutes: Option<u64>,
    #[serde(default)]
    pub clean_recycle_bin: Option<bool>,
    #[serde(default)]
    pub recycle_password: Option<String>,
    #[serde(default)]
    pub url_cache_ttl_secs: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionTestResponse {
    pub ok: bool,
    pub profile: Option<AccountProfile>,
    pub temp_dir_readable: bool,
    pub temp_dir_file_count: usize,
    pub message: String,
}

pub struct P115VoidService {
    store: Arc<VoidStateStore>,
    host: Arc<dyn HostGateway>,
    executor: Arc<P115Executor>,
    resolver: Arc<VoidStrmResolver>,
}

impl P115VoidService {
    pub fn new(
        state_dir: PathBuf,
        host: Arc<dyn HostGateway>,
        endpoints: P115Endpoints,
    ) -> Result<Self, String> {
        let p115: Arc<dyn P115Backend> =
            Arc::new(P115Client::new(endpoints).map_err(|err| err.to_string())?);
        Self::with_backend(state_dir, host, p115)
    }

    pub fn with_backend(
        state_dir: PathBuf,
        host: Arc<dyn HostGateway>,
        p115: Arc<dyn P115Backend>,
    ) -> Result<Self, String> {
        let store = Arc::new(VoidStateStore::open(state_dir)?);
        let executor = Arc::new(P115Executor::new(Arc::clone(&host), p115));
        let resolver = Arc::new(VoidStrmResolver::new(
            Arc::clone(&store),
            Arc::clone(&host),
            Arc::clone(&executor),
        ));
        Ok(Self {
            store,
            host,
            executor,
            resolver,
        })
    }

    pub fn store(&self) -> &Arc<VoidStateStore> {
        &self.store
    }

    pub fn resolver(&self) -> &Arc<VoidStrmResolver> {
        &self.resolver
    }

    /// Returns `(effective_templates, using_host_naming, host_naming_snapshot)`.
    pub async fn effective_templates(
        &self,
    ) -> (
        NamingTemplates,
        bool,
        Option<HostOrganizerNamingConfigResult>,
    ) {
        let settings = self.store.settings().await;
        let host_cfg = match self.host.get_organizer_naming_config().await {
            Ok(cfg) if cfg.available => Some(cfg),
            _ => None,
        };
        if settings.naming_mode == NamingMode::Host
            && let Some(ref cfg) = host_cfg
        {
            return (settings.templates.merge_with_host(cfg), true, host_cfg);
        }
        (settings.templates, false, host_cfg)
    }

    async fn host_accounts_info(&self) -> (Vec<HostP115AccountSummary>, bool, Option<String>) {
        match self.host.p115_list_accounts().await {
            Ok(res) => {
                let available = res.accounts.iter().any(|a| a.enabled);
                (res.accounts, available, None)
            }
            Err(err) if is_host_capability_unavailable(&err) => (Vec::new(), false, None),
            Err(err) => (Vec::new(), false, Some(err)),
        }
    }

    async fn resolve_account_target(
        &self,
        settings: &VoidPluginSettings,
        for_share_owner: bool,
    ) -> Result<P115AccountTarget, String> {
        match settings.account_mode {
            AccountMode::PluginCookie => {
                if settings.cookie.trim().is_empty() {
                    Err("请先在「账号与策略」中配置 115 Cookie".to_owned())
                } else {
                    Ok(P115AccountTarget::PluginCookie(settings.cookie.clone()))
                }
            }
            AccountMode::Host => match self.host.p115_list_accounts().await {
                Ok(res) if res.accounts.iter().any(|a| a.enabled) => {
                    let selected = if for_share_owner
                        && !settings.share_owner_account_name.trim().is_empty()
                    {
                        Some(settings.share_owner_account_name.trim().to_owned())
                    } else if !settings.host_account_name.trim().is_empty() {
                        Some(settings.host_account_name.trim().to_owned())
                    } else {
                        None
                    };
                    Ok(P115AccountTarget::HostAccount(selected))
                }
                Ok(_) => {
                    if !settings.cookie.trim().is_empty() {
                        Ok(P115AccountTarget::PluginCookie(settings.cookie.clone()))
                    } else {
                        Err("宿主 115 账号池中尚无已启用账号，请在 Lux 网盘配置中添加账号或切换为插件独立 Cookie".to_owned())
                    }
                }
                Err(err) if is_host_capability_unavailable(&err) => {
                    if !settings.cookie.trim().is_empty() {
                        Ok(P115AccountTarget::PluginCookie(settings.cookie.clone()))
                    } else {
                        Err("当前宿主未启用 115 账号池代理（纯 Lux 版或未授予 p115.proxy），请在「账号与策略」中填写插件独立 Cookie".to_owned())
                    }
                }
                Err(err) => Err(format!("读取宿主 115 账号池失败: {err}")),
            },
        }
    }

    async fn resolve_drive_account_target(
        &self,
        settings: &VoidPluginSettings,
        explicit_account_name: Option<&str>,
    ) -> Result<P115AccountTarget, String> {
        let explicit = explicit_account_name
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if settings.account_mode == AccountMode::Host
            && let Some(name) = explicit
        {
            let (_, available, err) = self.host_accounts_info().await;
            if available {
                return Ok(P115AccountTarget::HostAccount(Some(name.to_owned())));
            }
            if let Some(err_msg) = err {
                return Err(format!("读取宿主 115 账号池失败: {err_msg}"));
            }
        }
        self.resolve_account_target(settings, false).await
    }

    pub async fn browse_drive_dirs(
        &self,
        cid: &str,
        account_name: Option<&str>,
        offset: usize,
        limit: usize,
    ) -> Result<DriveBrowseResponse, String> {
        let trimmed = cid.trim();
        let eff_cid = if trimmed.is_empty() { "0" } else { trimmed };
        if eff_cid.len() > 32 || !eff_cid.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("目录 CID 格式无效: {eff_cid}"));
        }
        let settings = self.store.settings().await;
        let target = self
            .resolve_drive_account_target(&settings, account_name)
            .await?;
        let mut page = self
            .executor
            .list_dir_entries(&target, eff_cid, offset, limit.clamp(1, 500))
            .await
            .map_err(|err| format!("读取 115 网盘目录 {eff_cid} 失败: {err}"))?;
        // Show folders before files while preserving upstream order within each group.
        page.entries.sort_by_key(|e| !e.is_dir);
        let resolved_account = match target {
            P115AccountTarget::HostAccount(name) => name,
            P115AccountTarget::PluginCookie(_) => None,
        };
        Ok(DriveBrowseResponse {
            cid: eff_cid.to_owned(),
            entries: page.entries,
            total: page.total,
            account_name: resolved_account,
        })
    }

    /// Batch dry-run preview for user's own 115 cloud folders: scans selected non-root folders
    /// recursively, parses media files, optionally auto-matches metadata, renders target STRM
    /// paths, and detects conflicts without creating shares or deleting anything.
    pub async fn preview_drive_folders(
        &self,
        req: DrivePreviewRequest,
    ) -> Result<SharePreviewResponse, String> {
        if req.folders.is_empty() {
            return Err("请至少选择 1 个要洗链的 115 网盘文件夹".to_owned());
        }
        let settings = self.store.settings().await;
        let temp_cid = settings.temp_dir_cid.trim();
        let mut seen_cids: HashSet<String> = HashSet::new();
        let mut targets: Vec<(String, String)> = Vec::new();

        for folder in req.folders {
            let cid = folder.cid.trim().to_owned();
            if cid.is_empty() {
                continue;
            }
            if cid == "0" {
                return Err("出于安全护栏，禁止洗链或删除 115 根目录 0".to_owned());
            }
            if !is_valid_non_root_p115_cid(&cid) {
                return Err(format!("文件夹 CID 格式无效: {cid}（仅支持纯数字 CID）"));
            }
            if !temp_cid.is_empty() && cid == temp_cid {
                return Err(format!(
                    "出于安全护栏，禁止将虚空库隔离临时目录（CID {temp_cid}）作为洗链源目录"
                ));
            }
            if seen_cids.insert(cid.clone()) {
                let name = folder
                    .name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("115目录_{cid}"));
                targets.push((cid, name));
            }
        }

        if targets.is_empty() {
            return Err("请至少提供 1 个有效的非根文件夹 CID".to_owned());
        }
        if targets.len() > MAX_DRIVE_WASH_FOLDERS_PER_BATCH {
            return Err(format!(
                "单次最多批量预览 {MAX_DRIVE_WASH_FOLDERS_PER_BATCH} 个文件夹，请分批操作"
            ));
        }

        let account_target = self
            .resolve_drive_account_target(&settings, req.account_name.as_deref())
            .await?;
        let source_account_name = match &account_target {
            P115AccountTarget::HostAccount(name) => name.clone(),
            P115AccountTarget::PluginCookie(_) => None,
        };
        let (effective_templates, _, _) = self.effective_templates().await;

        let libraries = self.host.list_libraries().await?;
        let library = libraries
            .into_iter()
            .find(|l| l.id == req.library_id)
            .ok_or_else(|| format!("未找到目标媒体库: {}", req.library_id))?;

        let ledger = self.store.ledger_snapshot().await;
        let existing_paths: HashMap<String, String> = ledger
            .records
            .values()
            .filter(|r| r.library_id == library.id)
            .map(|r| (r.relative_path.clone(), r.record_id.clone()))
            .collect();

        let mut warnings = Vec::new();
        let mut items = Vec::new();
        let mut group_order: Vec<String> = Vec::new();
        let mut group_meta: HashMap<String, PreviewGroupDto> = HashMap::new();
        let mut group_items_indices: HashMap<String, Vec<usize>> = HashMap::new();
        let mut folder_video_counts: HashMap<String, usize> = HashMap::new();
        let mut truncated_folder_cids: Vec<String> = Vec::new();

        for (cid, folder_name) in targets {
            let tree = match self
                .executor
                .list_dir_recursive(&account_target, &cid, req.max_depth, 2000)
                .await
            {
                Ok(t) => t,
                Err(err) => {
                    warnings.push(format!(
                        "文件夹「{folder_name}」(CID {cid}) 扫描失败: {err}"
                    ));
                    continue;
                }
            };
            if tree.truncated {
                truncated_folder_cids.push(cid.clone());
                warnings.push(format!(
                    "文件夹「{folder_name}」(CID {cid}) 文件或子目录超过安全扫描上限，已截断；为防误删，洗链提交时将自动保留原文件夹外壳"
                ));
            }
            let drive_code = format!("drive:{cid}");
            let mut video_count = 0usize;
            for file in tree.files {
                let parsed = parse_share_media_file(
                    &file.name,
                    &file.rel_dir,
                    &folder_name,
                    file.size,
                    &library.library_type,
                    &effective_templates.video_extensions,
                    effective_templates.min_size_mb,
                );
                let group_media_kind = match parsed.media_kind {
                    MediaKind::Special => MediaKind::Series,
                    other => other,
                };
                let group_key = format!(
                    "{drive_code}::{}::{}",
                    parsed.title.to_ascii_lowercase(),
                    parsed.year.map(|y| y.to_string()).unwrap_or_default()
                );

                let idx = items.len();
                let temp_id = format!("tmp_{idx}");
                let skipped = parsed.skip_reason.is_some();
                if !skipped {
                    video_count += 1;
                }

                items.push(PreviewItemDto {
                    temp_id,
                    group_key: group_key.clone(),
                    share_code: drive_code.clone(),
                    receive_code: String::new(),
                    share_title: folder_name.clone(),
                    file_id: file.file_id,
                    file_name: file.name,
                    rel_dir: file.rel_dir,
                    rel_path: file.rel_path,
                    size: file.size,
                    sha1: file.sha1,
                    media_kind: parsed.media_kind,
                    title: parsed.title.clone(),
                    original_title: None,
                    year: parsed.year,
                    tmdb_id: None,
                    season: parsed.season,
                    episode: parsed.episode,
                    resolution: parsed.resolution,
                    edition: parsed.edition,
                    raw_stem: parsed.raw_stem,
                    use_fallback: false,
                    relative_path: String::new(),
                    status: if skipped {
                        PreviewStatus::Skipped
                    } else {
                        PreviewStatus::NeedsConfirm
                    },
                    selected: !skipped,
                    overwrite: false,
                    reason: parsed.skip_reason,
                    conflict_record_id: None,
                });

                if !skipped {
                    if !group_meta.contains_key(&group_key) {
                        group_order.push(group_key.clone());
                        group_meta.insert(
                            group_key.clone(),
                            PreviewGroupDto {
                                group_key: group_key.clone(),
                                share_code: drive_code.clone(),
                                receive_code: String::new(),
                                share_title: folder_name.clone(),
                                media_kind: group_media_kind,
                                title: parsed.title,
                                original_title: None,
                                year: parsed.year,
                                tmdb_id: None,
                                poster_url: None,
                                item_count: 0,
                                matched_provider: None,
                            },
                        );
                    }
                    if let Some(g) = group_meta.get_mut(&group_key) {
                        g.item_count += 1;
                    }
                    group_items_indices.entry(group_key).or_default().push(idx);
                }
            }
            folder_video_counts.insert(cid, video_count);
            if video_count == 0 {
                warnings.push(format!(
                    "文件夹「{folder_name}」未发现符合大小/扩展名条件的视频文件"
                ));
            }
        }

        self.finalize_preview_items(
            &effective_templates,
            &existing_paths,
            req.auto_match_metadata,
            20,
            &group_order,
            &mut group_meta,
            &group_items_indices,
            &mut items,
        )
        .await;

        let groups = group_order
            .into_iter()
            .filter_map(|k| group_meta.remove(&k))
            .collect();

        Ok(SharePreviewResponse {
            library_id: library.id,
            library_name: library.name,
            library_type: library.library_type,
            groups,
            items,
            warnings,
            folder_video_counts,
            truncated_folder_cids,
            source_account_name,
        })
    }

    /// Batch wash user's own 115 cloud folders into long-lived self-hosted share links, verify
    /// each share recursively before writing `.strm` files and Void Ledger records, and ONLY THEN
    /// delete the cloud source according to `delete_mode` safety guardrails.
    pub async fn wash_commit_drive_folders(
        &self,
        req: DriveWashCommitRequest,
    ) -> Result<DriveWashCommitResponse, String> {
        if req.items.is_empty() {
            return Err("提交列表为空，请至少勾选 1 个视频条目".to_owned());
        }
        let settings = self.store.settings().await;
        let temp_cid = settings.temp_dir_cid.trim().to_owned();
        let target = self
            .resolve_drive_account_target(&settings, req.account_name.as_deref())
            .await?;
        let library_name = if req.library_name.trim().is_empty() {
            self.host
                .list_libraries()
                .await
                .ok()
                .and_then(|libs| libs.into_iter().find(|l| l.id == req.library_id))
                .map(|l| l.name)
                .unwrap_or_else(|| req.library_id.clone())
        } else {
            req.library_name.trim().to_owned()
        };

        let truncated_set: HashSet<String> = req.truncated_folder_cids.into_iter().collect();

        // Preserve folder ordering while grouping items by source folder CID.
        let mut folder_order: Vec<String> = Vec::new();
        let mut folder_groups: HashMap<String, Vec<CommitItemInput>> = HashMap::new();
        for item in req.items {
            let folder_cid = item
                .share_code
                .strip_prefix("drive:")
                .unwrap_or(&item.share_code)
                .trim()
                .to_owned();
            if !folder_groups.contains_key(&folder_cid) {
                folder_order.push(folder_cid.clone());
            }
            folder_groups.entry(folder_cid).or_default().push(item);
        }

        let now = now_unix_secs();
        let mut created_count = 0usize;
        let mut updated_count = 0usize;
        let mut washed_folder_count = 0usize;
        let mut deleted_folder_count = 0usize;
        let mut deleted_file_count = 0usize;
        let mut any_deleted = false;
        let mut folders_out: Vec<DriveWashFolderOutcome> = Vec::new();
        let mut failed: Vec<CommitFailure> = Vec::new();
        let mut warnings: Vec<String> = Vec::new();
        let mut written_paths: Vec<String> = Vec::new();
        let mut record_ids: Vec<String> = Vec::new();
        let chunk_size = settings.self_host_batch_size.clamp(1, 200);

        for folder_cid in folder_order {
            let Some(group_items) = folder_groups.remove(&folder_cid) else {
                continue;
            };
            let folder_name = group_items
                .first()
                .map(|i| {
                    if !i.share_title.trim().is_empty() {
                        i.share_title.trim().to_owned()
                    } else {
                        i.title.trim().to_owned()
                    }
                })
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| format!("115目录_{folder_cid}"));

            // Hard safety guardrail: never share or delete root "0" or temp_dir_cid.
            if !is_valid_non_root_p115_cid(&folder_cid)
                || (!temp_cid.is_empty() && folder_cid == temp_cid)
            {
                let err_msg = if folder_cid == "0" {
                    "禁止洗链或删除 115 根目录 0".to_owned()
                } else if !temp_cid.is_empty() && folder_cid == temp_cid {
                    format!("禁止洗链或删除虚空库隔离临时目录 (CID {temp_cid})")
                } else {
                    format!("源文件夹 CID 无效: {folder_cid}")
                };
                let failed_len = group_items.len();
                for it in group_items {
                    failed.push(CommitFailure {
                        file_name: it.file_name,
                        relative_path: it.relative_path,
                        error: err_msg.clone(),
                    });
                }
                folders_out.push(DriveWashFolderOutcome {
                    folder_cid,
                    folder_name,
                    share_code: None,
                    receive_code: None,
                    created_count: 0,
                    updated_count: 0,
                    failed_count: failed_len,
                    deleted_source: false,
                    deleted_kind: "NONE".to_owned(),
                    error: Some(err_msg),
                });
                continue;
            }

            // Pre-validate STRM paths & conflict overwrite flags BEFORE touching 115 share/delete.
            let mut valid_items: Vec<(CommitItemInput, String, Option<VoidStrmRecord>)> =
                Vec::new();
            let mut folder_failed_count = 0usize;
            for item in group_items {
                let normalized_path = match normalize_relative_strm_path(&item.relative_path) {
                    Ok(p) => p,
                    Err(err) => {
                        folder_failed_count += 1;
                        failed.push(CommitFailure {
                            file_name: item.file_name,
                            relative_path: item.relative_path,
                            error: err,
                        });
                        continue;
                    }
                };
                let existing = self
                    .store
                    .find_record_by_library_path(&req.library_id, &normalized_path)
                    .await;
                if existing.is_some() && !item.overwrite {
                    folder_failed_count += 1;
                    failed.push(CommitFailure {
                        file_name: item.file_name,
                        relative_path: normalized_path,
                        error: "目标路径已存在，未启用覆盖".to_owned(),
                    });
                    continue;
                }
                valid_items.push((item, normalized_path, existing));
            }

            if valid_items.is_empty() {
                folders_out.push(DriveWashFolderOutcome {
                    folder_cid,
                    folder_name,
                    share_code: None,
                    receive_code: None,
                    created_count: 0,
                    updated_count: 0,
                    failed_count: folder_failed_count,
                    deleted_source: false,
                    deleted_kind: "NONE".to_owned(),
                    error: Some(
                        "文件夹内所有条目预校验未通过，未创建分享也未删除源文件".to_owned(),
                    ),
                });
                continue;
            }

            // Step 1 + 2: Create long-lived self-hosted share AND strictly verify via
            // `list_share_recursive` before any STRM write or source deletion.
            let origin_tag = format!("drive:{folder_cid}");
            let mut mapped_items: HashMap<usize, RehostedMapping> = HashMap::new();
            let mut folder_share_code: Option<String> = None;
            let mut folder_receive_code: Option<String> = None;
            let mut share_err_msg: Option<String> = None;

            let folder_share_attempt = self
                .executor
                .share_send(&target, std::slice::from_ref(&folder_cid), None, Some(-1))
                .await;

            match folder_share_attempt {
                Ok(sent) => {
                    match self
                        .executor
                        .list_share_recursive(&target, &sent.share_code, &sent.receive_code, 8)
                        .await
                    {
                        Ok(browse) => {
                            let source_items: Vec<RehostSourceItem> = valid_items
                                .iter()
                                .enumerate()
                                .map(|(idx, (it, _, _))| RehostSourceItem {
                                    key: idx.to_string(),
                                    share_code: origin_tag.clone(),
                                    receive_code: String::new(),
                                    file_id: it.file_id.clone(),
                                    file_name: it.file_name.clone(),
                                    size: it.size,
                                    sha1: it.sha1.clone(),
                                })
                                .collect();
                            let matched = match_chunk_share_entries(&browse.files, &source_items);
                            for (idx, entry) in matched {
                                mapped_items.insert(
                                    idx,
                                    RehostedMapping {
                                        new_share_code: sent.share_code.clone(),
                                        new_receive_code: sent.receive_code.clone(),
                                        new_file_id: entry.file_id,
                                        origin_share_code: origin_tag.clone(),
                                    },
                                );
                            }
                            folder_share_code = Some(sent.share_code);
                            folder_receive_code = Some(sent.receive_code);
                        }
                        Err(err) => {
                            share_err_msg = Some(format!(
                                "自持分享 {} 已生成，但二次校验读取失败（已中止删除保护源文件）: {err}",
                                sent.share_code
                            ));
                        }
                    }
                }
                Err(folder_err) => {
                    // Fallback: share selected file IDs directly in chunks (respecting 200 cap).
                    let all_indices: Vec<usize> = (0..valid_items.len()).collect();
                    let mut fallback_errors: Vec<String> = Vec::new();
                    for idx_chunk in all_indices.chunks(chunk_size) {
                        let fids: Vec<String> = idx_chunk
                            .iter()
                            .map(|&idx| valid_items[idx].0.file_id.clone())
                            .collect();
                        match self
                            .executor
                            .share_send(&target, &fids, None, Some(-1))
                            .await
                        {
                            Ok(sent) => {
                                match self
                                    .executor
                                    .list_share_recursive(
                                        &target,
                                        &sent.share_code,
                                        &sent.receive_code,
                                        4,
                                    )
                                    .await
                                {
                                    Ok(browse) => {
                                        let chunk_sources: Vec<RehostSourceItem> = idx_chunk
                                            .iter()
                                            .map(|&idx| {
                                                let it = &valid_items[idx].0;
                                                RehostSourceItem {
                                                    key: idx.to_string(),
                                                    share_code: origin_tag.clone(),
                                                    receive_code: String::new(),
                                                    file_id: it.file_id.clone(),
                                                    file_name: it.file_name.clone(),
                                                    size: it.size,
                                                    sha1: it.sha1.clone(),
                                                }
                                            })
                                            .collect();
                                        let matched = match_chunk_share_entries(
                                            &browse.files,
                                            &chunk_sources,
                                        );
                                        for (local_idx, entry) in matched {
                                            let orig_idx = idx_chunk[local_idx];
                                            mapped_items.insert(
                                                orig_idx,
                                                RehostedMapping {
                                                    new_share_code: sent.share_code.clone(),
                                                    new_receive_code: sent.receive_code.clone(),
                                                    new_file_id: entry.file_id,
                                                    origin_share_code: origin_tag.clone(),
                                                },
                                            );
                                        }
                                        if folder_share_code.is_none() {
                                            folder_share_code = Some(sent.share_code);
                                            folder_receive_code = Some(sent.receive_code);
                                        }
                                    }
                                    Err(err) => {
                                        fallback_errors.push(format!(
                                            "分批分享 {} 二次校验失败: {err}",
                                            sent.share_code
                                        ));
                                    }
                                }
                            }
                            Err(err) => {
                                fallback_errors.push(format!("按文件创建分享失败: {err}"));
                            }
                        }
                    }
                    if mapped_items.is_empty() {
                        share_err_msg = Some(format!(
                            "文件夹分享失败 ({folder_err})，按文件回退分享也失败（未删除任何源文件）: {}",
                            fallback_errors.join("; ")
                        ));
                    } else if !fallback_errors.is_empty() {
                        warnings.push(format!(
                            "文件夹「{folder_name}」回退按文件分批分享时存在部分失败: {}",
                            fallback_errors.join("; ")
                        ));
                    }
                }
            }

            if let Some(err_msg) = share_err_msg {
                for (it, path, _) in valid_items {
                    folder_failed_count += 1;
                    failed.push(CommitFailure {
                        file_name: it.file_name,
                        relative_path: path,
                        error: err_msg.clone(),
                    });
                }
                folders_out.push(DriveWashFolderOutcome {
                    folder_cid,
                    folder_name,
                    share_code: folder_share_code,
                    receive_code: folder_receive_code,
                    created_count: 0,
                    updated_count: 0,
                    failed_count: folder_failed_count,
                    deleted_source: false,
                    deleted_kind: "NONE".to_owned(),
                    error: Some(err_msg),
                });
                continue;
            }

            // Step 3: Write `.strm` files and persist Void Ledger batches/records.
            let mut folder_created = 0usize;
            let mut folder_updated = 0usize;
            let mut committed_source_file_ids: Vec<String> = Vec::new();
            let mut share_batch_ids: HashMap<(String, String), String> = HashMap::new();

            for (idx, (item, normalized_path, existing)) in valid_items.into_iter().enumerate() {
                let Some(mapped) = mapped_items.remove(&idx) else {
                    folder_failed_count += 1;
                    failed.push(CommitFailure {
                        file_name: item.file_name,
                        relative_path: normalized_path,
                        error:
                            "自持分享已创建，但二次校验中未匹配到该视频文件（已保护源文件未删除）"
                                .to_owned(),
                    });
                    continue;
                };

                let record_id = existing
                    .as_ref()
                    .map(|r| r.record_id.clone())
                    .unwrap_or_else(|| generate_record_id("v115"));
                let content = build_strm_target(&record_id);

                let upsert_res = self
                    .host
                    .upsert_strm(HostStrmUpsertRequest {
                        library_id: req.library_id.clone(),
                        relative_path: normalized_path.clone(),
                        content,
                        overwrite: item.overwrite || existing.is_some(),
                    })
                    .await;
                match upsert_res {
                    Ok(res) => {
                        let batch_key = (
                            mapped.new_share_code.clone(),
                            mapped.new_receive_code.clone(),
                        );
                        let batch_id = share_batch_ids
                            .entry(batch_key)
                            .or_insert_with(|| generate_record_id("batch"))
                            .clone();
                        let source_file_id = item.file_id.clone();
                        let rec = VoidStrmRecord {
                            record_id: record_id.clone(),
                            batch_id: batch_id.clone(),
                            share_code: mapped.new_share_code.clone(),
                            receive_code: mapped.new_receive_code.clone(),
                            file_id: mapped.new_file_id,
                            file_name: item.file_name,
                            rel_path: item.rel_path,
                            size: item.size,
                            sha1: item.sha1,
                            library_id: req.library_id.clone(),
                            library_name: library_name.clone(),
                            relative_path: normalized_path.clone(),
                            media_kind: item.media_kind,
                            title: item.title,
                            original_title: item.original_title,
                            year: item.year,
                            tmdb_id: item.tmdb_id,
                            season: item.season,
                            episode: item.episode,
                            resolution: item.resolution,
                            edition: item.edition,
                            status: RecordStatus::Active,
                            created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
                            updated_at: now,
                            last_played_at: existing.as_ref().and_then(|r| r.last_played_at),
                            self_hosted: true,
                            origin_share_code: Some(origin_tag.clone()),
                        };

                        if let Err(err) = self
                            .store
                            .mutate_ledger(|ledger| {
                                ledger
                                    .batches
                                    .entry(batch_id.clone())
                                    .and_modify(|b| {
                                        b.updated_at = now;
                                        b.status = RecordStatus::Active;
                                        b.self_hosted = true;
                                        if b.origin_share_code.is_none() {
                                            b.origin_share_code = Some(origin_tag.clone());
                                        }
                                    })
                                    .or_insert_with(|| ShareBatchRecord {
                                        batch_id: batch_id.clone(),
                                        share_code: mapped.new_share_code,
                                        receive_code: mapped.new_receive_code,
                                        share_title: folder_name.clone(),
                                        library_id: req.library_id.clone(),
                                        library_name: library_name.clone(),
                                        status: RecordStatus::Active,
                                        created_at: now,
                                        updated_at: now,
                                        last_checked_at: Some(now),
                                        self_hosted: true,
                                        origin_share_code: Some(origin_tag.clone()),
                                    });
                                ledger.records.insert(record_id.clone(), rec);
                            })
                            .await
                        {
                            folder_failed_count += 1;
                            failed.push(CommitFailure {
                                file_name: normalized_path.clone(),
                                relative_path: normalized_path,
                                error: format!("写入虚空账本失败（已保护源文件未删除）: {err}"),
                            });
                            continue;
                        }

                        if res.created && existing.is_none() {
                            folder_created += 1;
                            created_count += 1;
                        } else {
                            folder_updated += 1;
                            updated_count += 1;
                        }
                        if !source_file_id.is_empty() {
                            committed_source_file_ids.push(source_file_id);
                        }
                        written_paths.push(normalized_path);
                        record_ids.push(record_id);
                    }
                    Err(err) => {
                        folder_failed_count += 1;
                        failed.push(CommitFailure {
                            file_name: item.file_name,
                            relative_path: normalized_path,
                            error: err,
                        });
                    }
                }
            }

            let folder_committed = folder_created + folder_updated;
            if folder_committed > 0 {
                washed_folder_count += 1;
            }

            // Step 4: ONLY AFTER share + verify + STRM + ledger succeeded, execute deletion policy.
            let expected_total = req
                .folder_video_counts
                .get(&folder_cid)
                .copied()
                .unwrap_or(0);
            let is_truncated = truncated_set.contains(&folder_cid);
            let mut deleted_source = false;
            let mut deleted_kind = "NONE".to_owned();

            if folder_committed > 0 {
                match req.delete_mode {
                    DriveDeleteMode::KeepSource => {}
                    DriveDeleteMode::DeleteFolder => {
                        let whole_folder_safe = folder_failed_count == 0
                            && !is_truncated
                            && expected_total > 0
                            && folder_committed >= expected_total;
                        if whole_folder_safe {
                            match self
                                .executor
                                .delete_files(&target, std::slice::from_ref(&folder_cid))
                                .await
                            {
                                Ok(()) => {
                                    deleted_source = true;
                                    deleted_kind = "FOLDER".to_owned();
                                    deleted_folder_count += 1;
                                    any_deleted = true;
                                }
                                Err(err) => {
                                    warnings.push(format!(
                                        "文件夹「{folder_name}」(CID {folder_cid}) 已洗链入库，但删除原文件夹失败: {err}"
                                    ));
                                }
                            }
                        } else if !committed_source_file_ids.is_empty() {
                            let reason = if is_truncated {
                                "原目录扫描曾触发上限截断"
                            } else if folder_failed_count > 0 {
                                "目录内存在未成功入库的条目"
                            } else {
                                "仅勾选了该目录内的部分视频"
                            };
                            warnings.push(format!(
                                "文件夹「{folder_name}」因{reason}，已自动降级为仅删除已确认入库的 {} 个源视频文件并保留原文件夹",
                                committed_source_file_ids.len()
                            ));
                            match self
                                .executor
                                .delete_files(&target, &committed_source_file_ids)
                                .await
                            {
                                Ok(()) => {
                                    deleted_source = true;
                                    deleted_kind = "FILES".to_owned();
                                    deleted_file_count += committed_source_file_ids.len();
                                    any_deleted = true;
                                }
                                Err(err) => {
                                    warnings.push(format!(
                                        "文件夹「{folder_name}」已洗链入库，但删除源视频文件失败: {err}"
                                    ));
                                }
                            }
                        }
                    }
                    DriveDeleteMode::DeleteFilesOnly => {
                        if !committed_source_file_ids.is_empty() {
                            match self
                                .executor
                                .delete_files(&target, &committed_source_file_ids)
                                .await
                            {
                                Ok(()) => {
                                    deleted_source = true;
                                    deleted_kind = "FILES".to_owned();
                                    deleted_file_count += committed_source_file_ids.len();
                                    any_deleted = true;
                                }
                                Err(err) => {
                                    warnings.push(format!(
                                        "文件夹「{folder_name}」已洗链入库，但删除源视频文件失败: {err}"
                                    ));
                                }
                            }
                        }
                    }
                }
            }

            folders_out.push(DriveWashFolderOutcome {
                folder_cid,
                folder_name,
                share_code: folder_share_code,
                receive_code: folder_receive_code,
                created_count: folder_created,
                updated_count: folder_updated,
                failed_count: folder_failed_count,
                deleted_source,
                deleted_kind,
                error: None,
            });
        }

        if any_deleted && settings.clean_recycle_bin {
            if let Err(err) = self
                .executor
                .clean_recycle_bin(&target, &settings.recycle_password)
                .await
            {
                warnings.push(format!("洗链删除后自动清理 115 回收站失败: {err}"));
            }
        }

        let mut scan_job_ids = Vec::new();
        if req.trigger_scan && !written_paths.is_empty() {
            for chunk in written_paths.chunks(MAX_SCAN_PATHS_PER_CALL) {
                if let Ok(scan) = self
                    .host
                    .trigger_scan(HostStrmTriggerScanRequest {
                        library_id: req.library_id.clone(),
                        paths: chunk.to_vec(),
                        deleted_paths: Vec::new(),
                    })
                    .await
                    && let Some(job_id) = scan.job_id
                {
                    scan_job_ids.push(job_id);
                }
            }
        }

        Ok(DriveWashCommitResponse {
            created_count,
            updated_count,
            washed_folder_count,
            deleted_folder_count,
            deleted_file_count,
            folders: folders_out,
            failed,
            warnings,
            scan_job_ids,
            record_ids,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_preview_items(
        &self,
        effective_templates: &NamingTemplates,
        existing_paths: &HashMap<String, String>,
        auto_match_metadata: bool,
        max_auto_match_groups: usize,
        group_order: &[String],
        group_meta: &mut HashMap<String, PreviewGroupDto>,
        group_items_indices: &HashMap<String, Vec<usize>>,
        items: &mut [PreviewItemDto],
    ) {
        if auto_match_metadata {
            for key in group_order.iter().take(max_auto_match_groups) {
                let Some(group) = group_meta.get(key).cloned() else {
                    continue;
                };
                if group.title.trim().is_empty() {
                    continue;
                }
                let item_type = match group.media_kind {
                    MediaKind::Movie => "MOVIE",
                    MediaKind::Series | MediaKind::Special => "SERIES",
                };
                let search_res = self
                    .host
                    .search_metadata(HostMetadataSearchRequest {
                        query: group.title.clone(),
                        item_type: item_type.to_owned(),
                        year: group.year,
                        language: Some(effective_templates.language.clone()),
                        limit: Some(5),
                    })
                    .await;
                if let Ok(resp) = search_res
                    && let Some(best) =
                        pick_best_metadata_match(&group.title, group.year, &resp.items)
                {
                    let tmdb_id = (!best.provider_id.trim().is_empty())
                        .then(|| best.provider_id.trim().to_owned());
                    if let Some(g) = group_meta.get_mut(key) {
                        g.title = best.title.clone();
                        g.original_title = best.original_title.clone();
                        g.year = best.year.or(g.year);
                        g.tmdb_id = tmdb_id.clone();
                        g.poster_url = best.poster_url.clone();
                        g.matched_provider =
                            (!resp.provider_key.is_empty()).then(|| resp.provider_key.clone());
                    }
                    if let Some(indices) = group_items_indices.get(key) {
                        for &idx in indices {
                            if let Some(item) = items.get_mut(idx) {
                                item.title = best.title.clone();
                                item.original_title = best.original_title.clone();
                                item.year = best.year.or(item.year);
                                item.tmdb_id = tmdb_id.clone();
                            }
                        }
                    }
                }
            }
        }

        let mut batch_seen_paths: HashSet<String> = HashSet::new();
        for item in items.iter_mut() {
            if item.status == PreviewStatus::Skipped {
                continue;
            }
            let ctx = TemplateContext {
                media_kind: Some(item.media_kind),
                title: item.title.clone(),
                original_title: item.original_title.clone(),
                year: item.year,
                tmdb_id: item.tmdb_id.clone(),
                season: item.season,
                episode: item.episode,
                resolution: item.resolution.clone(),
                edition: item.edition.clone(),
                raw_stem: item.raw_stem.clone(),
                share_title: item.share_title.clone(),
                rel_dir: item.rel_dir.clone(),
                use_fallback: item.use_fallback,
            };
            match render_strm_relative_path(effective_templates, &ctx) {
                Ok(rel_path) => {
                    item.relative_path = rel_path.clone();
                    if let Some(existing_id) = existing_paths.get(&rel_path) {
                        item.status = PreviewStatus::Conflict;
                        item.conflict_record_id = Some(existing_id.clone());
                        item.reason =
                            Some("与账本中已有 STRM 路径冲突（勾选覆盖可替换）".to_owned());
                    } else if !batch_seen_paths.insert(rel_path) {
                        item.status = PreviewStatus::Conflict;
                        item.reason =
                            Some("与本批次内其他条目路径重名，请调整集号或版本标签".to_owned());
                    } else if item.tmdb_id.is_some()
                        && (item.media_kind == MediaKind::Movie || item.episode.is_some())
                    {
                        item.status = PreviewStatus::Matched;
                        item.reason = None;
                    } else {
                        item.status = PreviewStatus::NeedsConfirm;
                        item.reason = Some(if item.tmdb_id.is_none() {
                            "未自动命中 TMDB，建议点击「搜索匹配」或核对片名".to_owned()
                        } else {
                            "剧集未识别出集号，请手动补全季/集".to_owned()
                        });
                    }
                }
                Err(err) => {
                    item.status = PreviewStatus::NeedsConfirm;
                    item.reason = Some(err);
                }
            }
        }
    }

    /// Dispatches `lux-uds.v1` lifecycle and RPC requests.
    pub async fn handle_rpc(&self, request: PluginRequest) -> PluginResponse {
        match request.method.as_str() {
            "plugin.hello" => PluginResponse {
                id: request.id,
                result: Some(json!({
                    "id": PLUGIN_ID,
                    "name": PLUGIN_NAME,
                    "version": PLUGIN_VERSION,
                    "apiVersion": PLUGIN_API_VERSION,
                    "capabilities": ["strm.resolve", "ui.panel"]
                })),
                error: None,
            },
            "plugin.health" => {
                let settings = self.store.settings().await;
                let stats = self.store.stats().await;
                let (_, host_p115_available, _) = self.host_accounts_info().await;
                let configured = settings.is_ready_for_playback_with_host(host_p115_available);
                let message = if configured {
                    "115 虚空库就绪"
                } else if settings.account_mode == AccountMode::Host && host_p115_available {
                    "已连接宿主 115 账号池，请在插件工作台配置隔离临时目录 CID"
                } else {
                    "请在插件工作台配置 115 账号与隔离临时目录 CID"
                };
                // Always `ok`: the process fully serves RPC and the workbench even before the 115
                // Cookie / temp CID are set, and the workbench is where they are configured. Older
                // Lux hosts refuse to start a UDS plugin whose startup health is not `ok`, which
                // would make the workbench unreachable. `configured` + `message` carry the state.
                PluginResponse {
                    id: request.id,
                    result: Some(json!({
                        "status": "ok",
                        "available": true,
                        "configured": configured,
                        "message": message,
                        "details": {
                            "recordCount": stats.record_count,
                            "tempCacheCount": stats.temp_cache_count,
                            "hostP115Available": host_p115_available
                        }
                    })),
                    error: None,
                }
            }
            "plugin.config_changed" => {
                let config_path = std::env::var_os("LUX_PLUGIN_CONFIG_PATH").map(PathBuf::from);
                self.store
                    .sync_from_host_config_file(config_path.as_deref())
                    .await;
                self.resolver.clear_url_cache().await;
                PluginResponse {
                    id: request.id,
                    result: Some(json!({ "ok": true })),
                    error: None,
                }
            }
            "plugin.shutdown" => PluginResponse {
                id: request.id,
                result: Some(json!({ "ok": true, "accepted": true })),
                error: None,
            },
            "strm.resolve" => self.handle_strm_resolve(request.id, request.params).await,
            other => PluginResponse {
                id: request.id,
                result: None,
                error: Some(PluginRpcError {
                    code: "PLUGIN_UNSUPPORTED_METHOD".to_owned(),
                    message: format!("unsupported method: {other}"),
                }),
            },
        }
    }

    async fn handle_strm_resolve(&self, id: String, params: Value) -> PluginResponse {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Req {
            target: String,
            #[serde(default)]
            user_agent: Option<String>,
        }
        let parsed: Req = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(err) => {
                return PluginResponse {
                    id,
                    result: None,
                    error: Some(PluginRpcError {
                        code: "PLUGIN_INVALID_REQUEST".to_owned(),
                        message: format!("invalid strm.resolve params: {err}"),
                    }),
                };
            }
        };
        match self
            .resolver
            .resolve(&parsed.target, parsed.user_agent.as_deref())
            .await
        {
            Ok(ResolveOutcome::Resolved { url }) => PluginResponse {
                id,
                result: Some(json!({
                    "status": "RESOLVED",
                    "url": url
                })),
                error: None,
            },
            Ok(ResolveOutcome::Unsupported) => PluginResponse {
                id,
                result: Some(json!({
                    "status": "UNSUPPORTED"
                })),
                error: None,
            },
            Err(message) => PluginResponse {
                id,
                result: None,
                error: Some(PluginRpcError {
                    code: "UPSTREAM_ERROR".to_owned(),
                    message,
                }),
            },
        }
    }

    pub async fn bootstrap(&self) -> BootstrapResponse {
        let (libraries, library_error) = match self.host.list_libraries().await {
            Ok(libs) => (libs, None),
            Err(err) => (Vec::new(), Some(err)),
        };
        let (effective_templates, using_host_naming, host_naming) =
            self.effective_templates().await;
        let (host_accounts, host_p115_available, host_p115_error) = self.host_accounts_info().await;
        let settings = self.store.settings().await.to_masked();
        let stats = self.store.stats().await;
        BootstrapResponse {
            plugin_id: PLUGIN_ID.to_owned(),
            plugin_version: PLUGIN_VERSION.to_owned(),
            libraries,
            library_error,
            settings,
            effective_templates,
            using_host_naming,
            host_naming,
            host_accounts,
            host_p115_available,
            host_p115_error,
            stats,
        }
    }

    pub async fn search_metadata(
        &self,
        query: String,
        item_type: String,
        year: Option<i32>,
        limit: Option<u32>,
    ) -> Result<Vec<HostMetadataSearchItem>, String> {
        let (effective_templates, _, _) = self.effective_templates().await;
        let normalized_type = if item_type.eq_ignore_ascii_case("SERIES")
            || item_type.eq_ignore_ascii_case("SPECIAL")
        {
            "SERIES".to_owned()
        } else {
            "MOVIE".to_owned()
        };
        let result = self
            .host
            .search_metadata(HostMetadataSearchRequest {
                query: query.trim().to_owned(),
                item_type: normalized_type,
                year,
                language: Some(effective_templates.language),
                limit: Some(limit.unwrap_or(10).clamp(1, 25)),
            })
            .await?;
        Ok(result.items)
    }

    /// Dry-run preview: parses share links, lists files via 115 `share/snap`, extracts media
    /// metadata, optionally runs bounded `host.metadata.search` per group, and checks conflicts.
    pub async fn preview_shares(
        &self,
        req: SharePreviewRequest,
    ) -> Result<SharePreviewResponse, String> {
        let links = parse_share_links(&req.links_text);
        if links.is_empty() {
            return Err(
                "未识别到有效的 115 分享链接（支持 115.com / 115cdn.com / anxia.com）".to_owned(),
            );
        }
        let settings = self.store.settings().await;
        let account_target = self.resolve_account_target(&settings, false).await?;
        let (effective_templates, _, _) = self.effective_templates().await;

        let libraries = self.host.list_libraries().await?;
        let library = libraries
            .into_iter()
            .find(|l| l.id == req.library_id)
            .ok_or_else(|| format!("未找到目标媒体库: {}", req.library_id))?;

        let ledger = self.store.ledger_snapshot().await;
        let existing_paths: HashMap<String, String> = ledger
            .records
            .values()
            .filter(|r| r.library_id == library.id)
            .map(|r| (r.relative_path.clone(), r.record_id.clone()))
            .collect();

        let mut warnings = Vec::new();
        let mut items = Vec::new();
        let mut group_order: Vec<String> = Vec::new();
        let mut group_meta: HashMap<String, PreviewGroupDto> = HashMap::new();
        let mut group_items_indices: HashMap<String, Vec<usize>> = HashMap::new();

        for link in links {
            let browse = match self
                .executor
                .list_share_recursive(
                    &account_target,
                    &link.share_code,
                    &link.receive_code,
                    req.max_depth,
                )
                .await
            {
                Ok(b) => b,
                Err(err) => {
                    warnings.push(format!("分享 {} 读取失败: {}", link.share_code, err));
                    continue;
                }
            };
            if browse.truncated {
                warnings.push(format!(
                    "分享 {} 子目录超过保护上限，已截断部分目录",
                    link.share_code
                ));
            }
            for file in browse.files {
                let parsed = parse_share_media_file(
                    &file.name,
                    &file.rel_dir,
                    &browse.share_title,
                    file.size,
                    &library.library_type,
                    &effective_templates.video_extensions,
                    effective_templates.min_size_mb,
                );
                let group_media_kind = match parsed.media_kind {
                    MediaKind::Special => MediaKind::Series,
                    other => other,
                };
                let group_key = format!(
                    "{}::{}::{}",
                    link.share_code,
                    parsed.title.to_ascii_lowercase(),
                    parsed.year.map(|y| y.to_string()).unwrap_or_default()
                );

                let idx = items.len();
                let temp_id = format!("tmp_{idx}");
                let skipped = parsed.skip_reason.is_some();

                items.push(PreviewItemDto {
                    temp_id,
                    group_key: group_key.clone(),
                    share_code: link.share_code.clone(),
                    receive_code: link.receive_code.clone(),
                    share_title: browse.share_title.clone(),
                    file_id: file.file_id,
                    file_name: file.name,
                    rel_dir: file.rel_dir,
                    rel_path: file.rel_path,
                    size: file.size,
                    sha1: file.sha1,
                    media_kind: parsed.media_kind,
                    title: parsed.title.clone(),
                    original_title: None,
                    year: parsed.year,
                    tmdb_id: None,
                    season: parsed.season,
                    episode: parsed.episode,
                    resolution: parsed.resolution,
                    edition: parsed.edition,
                    raw_stem: parsed.raw_stem,
                    use_fallback: false,
                    relative_path: String::new(),
                    status: if skipped {
                        PreviewStatus::Skipped
                    } else {
                        PreviewStatus::NeedsConfirm
                    },
                    selected: !skipped,
                    overwrite: false,
                    reason: parsed.skip_reason,
                    conflict_record_id: None,
                });

                if !skipped {
                    if !group_meta.contains_key(&group_key) {
                        group_order.push(group_key.clone());
                        group_meta.insert(
                            group_key.clone(),
                            PreviewGroupDto {
                                group_key: group_key.clone(),
                                share_code: link.share_code.clone(),
                                receive_code: link.receive_code.clone(),
                                share_title: browse.share_title.clone(),
                                media_kind: group_media_kind,
                                title: parsed.title,
                                original_title: None,
                                year: parsed.year,
                                tmdb_id: None,
                                poster_url: None,
                                item_count: 0,
                                matched_provider: None,
                            },
                        );
                    }
                    if let Some(g) = group_meta.get_mut(&group_key) {
                        g.item_count += 1;
                    }
                    group_items_indices.entry(group_key).or_default().push(idx);
                }
            }
        }

        // Auto-match metadata once per distinct non-skipped group (bounded to 12 groups) and render paths.
        self.finalize_preview_items(
            &effective_templates,
            &existing_paths,
            req.auto_match_metadata,
            12,
            &group_order,
            &mut group_meta,
            &group_items_indices,
            &mut items,
        )
        .await;

        let groups = group_order
            .into_iter()
            .filter_map(|k| group_meta.remove(&k))
            .collect();

        Ok(SharePreviewResponse {
            library_id: library.id,
            library_name: library.name,
            library_type: library.library_type,
            groups,
            items,
            warnings,
            folder_video_counts: HashMap::new(),
            truncated_folder_cids: Vec::new(),
            source_account_name: None,
        })
    }

    pub async fn commit_shares(
        &self,
        req: ShareCommitRequest,
    ) -> Result<ShareCommitResponse, String> {
        if req.items.is_empty() {
            return Err("提交列表为空，请至少勾选 1 个条目".to_owned());
        }
        let settings = self.store.settings().await;
        let effective_import_mode = req.import_mode.unwrap_or(settings.default_import_mode);
        let library_name = if req.library_name.trim().is_empty() {
            self.host
                .list_libraries()
                .await
                .ok()
                .and_then(|libs| libs.into_iter().find(|l| l.id == req.library_id))
                .map(|l| l.name)
                .unwrap_or_else(|| req.library_id.clone())
        } else {
            req.library_name.trim().to_owned()
        };

        let mut failed = Vec::new();
        let mut rehost_warnings = Vec::new();
        let mut rehosted_map: HashMap<usize, RehostedMapping> = HashMap::new();
        let mut self_hosted_count = 0usize;

        if effective_import_mode == ImportMode::SelfRehost {
            let source_items: Vec<RehostSourceItem> = req
                .items
                .iter()
                .enumerate()
                .map(|(idx, it)| RehostSourceItem {
                    key: idx.to_string(),
                    share_code: it.share_code.clone(),
                    receive_code: it.receive_code.clone(),
                    file_id: it.file_id.clone(),
                    file_name: it.file_name.clone(),
                    size: it.size,
                    sha1: it.sha1.clone(),
                })
                .collect();
            let outcome = self.rehost_source_items(&settings, source_items).await?;
            rehost_warnings.extend(outcome.warnings);
            for (idx, item) in req.items.iter().enumerate() {
                if let Some(mapped) = outcome.mapped.get(&idx.to_string()) {
                    rehosted_map.insert(idx, mapped.clone());
                } else {
                    let err = outcome
                        .errors
                        .get(&idx.to_string())
                        .cloned()
                        .unwrap_or_else(|| "自持洗链失败：未能生成自持分享映射".to_owned());
                    failed.push(CommitFailure {
                        file_name: item.file_name.clone(),
                        relative_path: item.relative_path.clone(),
                        error: err,
                    });
                }
            }
        }

        let now = now_unix_secs();
        let mut created_count = 0usize;
        let mut updated_count = 0usize;
        let mut written_paths = Vec::new();
        let mut record_ids = Vec::new();
        let mut share_batch_ids: HashMap<(String, String), String> = HashMap::new();

        for (idx, item) in req.items.into_iter().enumerate() {
            let (eff_share_code, eff_receive_code, eff_file_id, self_hosted, origin_share_code) =
                if effective_import_mode == ImportMode::SelfRehost {
                    let Some(mapped) = rehosted_map.remove(&idx) else {
                        continue;
                    };
                    (
                        mapped.new_share_code,
                        mapped.new_receive_code,
                        mapped.new_file_id,
                        true,
                        Some(mapped.origin_share_code),
                    )
                } else {
                    (
                        item.share_code.clone(),
                        item.receive_code.clone(),
                        item.file_id.clone(),
                        false,
                        None,
                    )
                };

            let normalized_path = match normalize_relative_strm_path(&item.relative_path) {
                Ok(p) => p,
                Err(err) => {
                    failed.push(CommitFailure {
                        file_name: item.file_name,
                        relative_path: item.relative_path,
                        error: err,
                    });
                    continue;
                }
            };

            let existing = self
                .store
                .find_record_by_library_path(&req.library_id, &normalized_path)
                .await;
            if existing.is_some() && !item.overwrite {
                failed.push(CommitFailure {
                    file_name: item.file_name,
                    relative_path: normalized_path,
                    error: "目标路径已存在，未启用覆盖".to_owned(),
                });
                continue;
            }

            let record_id = existing
                .as_ref()
                .map(|r| r.record_id.clone())
                .unwrap_or_else(|| generate_record_id("v115"));
            let content = build_strm_target(&record_id);

            let upsert_res = self
                .host
                .upsert_strm(HostStrmUpsertRequest {
                    library_id: req.library_id.clone(),
                    relative_path: normalized_path.clone(),
                    content,
                    overwrite: item.overwrite || existing.is_some(),
                })
                .await;
            match upsert_res {
                Ok(res) => {
                    let batch_key = (eff_share_code.clone(), eff_receive_code.clone());
                    let batch_id = share_batch_ids
                        .entry(batch_key)
                        .or_insert_with(|| generate_record_id("batch"))
                        .clone();
                    let batch_title = if item.share_title.trim().is_empty() {
                        item.title.clone()
                    } else {
                        item.share_title.clone()
                    };
                    let rec = VoidStrmRecord {
                        record_id: record_id.clone(),
                        batch_id: batch_id.clone(),
                        share_code: eff_share_code.clone(),
                        receive_code: eff_receive_code.clone(),
                        file_id: eff_file_id,
                        file_name: item.file_name,
                        rel_path: item.rel_path,
                        size: item.size,
                        sha1: item.sha1,
                        library_id: req.library_id.clone(),
                        library_name: library_name.clone(),
                        relative_path: normalized_path.clone(),
                        media_kind: item.media_kind,
                        title: item.title,
                        original_title: item.original_title,
                        year: item.year,
                        tmdb_id: item.tmdb_id,
                        season: item.season,
                        episode: item.episode,
                        resolution: item.resolution,
                        edition: item.edition,
                        status: RecordStatus::Active,
                        created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
                        updated_at: now,
                        last_played_at: existing.as_ref().and_then(|r| r.last_played_at),
                        self_hosted,
                        origin_share_code: origin_share_code.clone(),
                    };

                    self.store
                        .mutate_ledger(|ledger| {
                            ledger
                                .batches
                                .entry(batch_id.clone())
                                .and_modify(|b| {
                                    b.updated_at = now;
                                    b.status = RecordStatus::Active;
                                    if self_hosted {
                                        b.self_hosted = true;
                                        if b.origin_share_code.is_none() {
                                            b.origin_share_code = origin_share_code.clone();
                                        }
                                    }
                                })
                                .or_insert_with(|| ShareBatchRecord {
                                    batch_id: batch_id.clone(),
                                    share_code: eff_share_code,
                                    receive_code: eff_receive_code,
                                    share_title: batch_title,
                                    library_id: req.library_id.clone(),
                                    library_name: library_name.clone(),
                                    status: RecordStatus::Active,
                                    created_at: now,
                                    updated_at: now,
                                    last_checked_at: Some(now),
                                    self_hosted,
                                    origin_share_code,
                                });
                            ledger.records.insert(record_id.clone(), rec);
                        })
                        .await?;

                    if res.created && existing.is_none() {
                        created_count += 1;
                    } else {
                        updated_count += 1;
                    }
                    if self_hosted {
                        self_hosted_count += 1;
                    }
                    written_paths.push(normalized_path);
                    record_ids.push(record_id);
                }
                Err(err) => {
                    failed.push(CommitFailure {
                        file_name: item.file_name,
                        relative_path: normalized_path,
                        error: err,
                    });
                }
            }
        }

        let mut scan_job_ids = Vec::new();
        if req.trigger_scan && !written_paths.is_empty() {
            for chunk in written_paths.chunks(MAX_SCAN_PATHS_PER_CALL) {
                if let Ok(scan) = self
                    .host
                    .trigger_scan(HostStrmTriggerScanRequest {
                        library_id: req.library_id.clone(),
                        paths: chunk.to_vec(),
                        deleted_paths: Vec::new(),
                    })
                    .await
                    && let Some(job_id) = scan.job_id
                {
                    scan_job_ids.push(job_id);
                }
            }
        }

        Ok(ShareCommitResponse {
            created_count,
            updated_count,
            self_hosted_count,
            failed,
            rehost_warnings,
            scan_job_ids,
            record_ids,
        })
    }

    /// Rehosts an existing external share batch into self-owned long-lived 115 share(s), then
    /// deletes the temporary source files and atomically updates the ledger without changing
    /// `record_id` or `.strm` files on disk (ADR-060).
    pub async fn rehost_batch(&self, batch_id: &str) -> Result<RehostBatchResponse, String> {
        let settings = self.store.settings().await;
        let ledger = self.store.ledger_snapshot().await;
        let batch = ledger
            .batches
            .get(batch_id)
            .cloned()
            .ok_or_else(|| format!("未找到分享批次: {batch_id}"))?;
        let batch_records: Vec<VoidStrmRecord> = ledger
            .records
            .values()
            .filter(|r| r.batch_id == batch_id)
            .cloned()
            .collect();
        if batch_records.is_empty() {
            return Err("该分享批次下没有可洗链的虚空 STRM 记录".to_owned());
        }

        let source_items: Vec<RehostSourceItem> = batch_records
            .iter()
            .map(|r| RehostSourceItem {
                key: r.record_id.clone(),
                share_code: r.share_code.clone(),
                receive_code: r.receive_code.clone(),
                file_id: r.file_id.clone(),
                file_name: r.file_name.clone(),
                size: r.size,
                sha1: r.sha1.clone(),
            })
            .collect();

        let outcome = self.rehost_source_items(&settings, source_items).await?;
        let rehosted_count = outcome.mapped.len();
        let failed_count = batch_records.len().saturating_sub(rehosted_count);
        let mut warnings = outcome.warnings;
        for (rec_id, err) in &outcome.errors {
            warnings.push(format!("{rec_id}: {err}"));
        }

        if rehosted_count == 0 {
            let reason = warnings
                .first()
                .cloned()
                .unwrap_or_else(|| "未能成功创建自持分享".to_owned());
            return Err(format!("洗链转自持失败: {reason}"));
        }

        let mut new_share_codes: Vec<String> = Vec::new();
        let mut primary_new_share: Option<(String, String)> = None;
        for mapped in outcome.mapped.values() {
            if primary_new_share.is_none() {
                primary_new_share = Some((
                    mapped.new_share_code.clone(),
                    mapped.new_receive_code.clone(),
                ));
            }
            if !new_share_codes.contains(&mapped.new_share_code) {
                new_share_codes.push(mapped.new_share_code.clone());
            }
        }

        let now = now_unix_secs();
        let old_batch_share_code = batch.origin_share_code.clone().unwrap_or(batch.share_code);
        self.store
            .mutate_ledger(|state| {
                for (record_id, mapped) in &outcome.mapped {
                    if let Some(rec) = state.records.get_mut(record_id) {
                        rec.origin_share_code = Some(
                            rec.origin_share_code
                                .clone()
                                .unwrap_or_else(|| mapped.origin_share_code.clone()),
                        );
                        rec.share_code = mapped.new_share_code.clone();
                        rec.receive_code = mapped.new_receive_code.clone();
                        rec.file_id = mapped.new_file_id.clone();
                        rec.self_hosted = true;
                        rec.status = RecordStatus::Active;
                        rec.updated_at = now;
                    }
                }
                if let Some(b) = state.batches.get_mut(batch_id)
                    && let Some((ref new_code, ref new_rc)) = primary_new_share
                {
                    b.origin_share_code = Some(old_batch_share_code.clone());
                    b.share_code = new_code.clone();
                    b.receive_code = new_rc.clone();
                    b.self_hosted = true;
                    b.status = RecordStatus::Active;
                    b.last_checked_at = Some(now);
                    b.updated_at = now;
                }
            })
            .await?;

        Ok(RehostBatchResponse {
            batch_id: batch_id.to_owned(),
            rehosted_count,
            failed_count,
            new_share_codes,
            warnings,
        })
    }

    async fn rehost_source_items(
        &self,
        settings: &VoidPluginSettings,
        items: Vec<RehostSourceItem>,
    ) -> Result<RehostExecutionOutcome, String> {
        let playback_target = self.resolve_account_target(settings, false).await?;
        let owner_target = self.resolve_account_target(settings, true).await?;
        let using_separate_owner = owner_target != playback_target;

        let (work_cid, created_owner_dir) = if using_separate_owner {
            let dir_name = format!("LuxVoidRehost_{}", now_unix_secs());
            let cid = self
                .executor
                .create_dir(&owner_target, "0", &dir_name)
                .await
                .map_err(|err| format!("在洗链建链账号下创建临时目录失败: {err}"))?;
            (cid, true)
        } else {
            let cid = settings.temp_dir_cid.trim();
            if cid.is_empty() || cid == "0" {
                return Err("启用「自持洗链」需要先配置隔离临时目录 CID（禁止根目录 0）".to_owned());
            }
            (cid.to_owned(), false)
        };

        let chunk_size = settings.self_host_batch_size.clamp(1, 200);
        let mut grouped: BTreeMap<(String, String), Vec<RehostSourceItem>> = BTreeMap::new();
        for item in items {
            grouped
                .entry((item.share_code.clone(), item.receive_code.clone()))
                .or_default()
                .push(item);
        }

        let mut mapped: HashMap<String, RehostedMapping> = HashMap::new();
        let mut errors: HashMap<String, String> = HashMap::new();
        let mut warnings: Vec<String> = Vec::new();

        for ((share_code, receive_code), group_items) in grouped {
            for chunk in group_items.chunks(chunk_size) {
                let src_ids: Vec<String> = chunk.iter().map(|i| i.file_id.clone()).collect();
                if let Err(err) = self
                    .executor
                    .share_receive(
                        &owner_target,
                        &share_code,
                        &receive_code,
                        &work_cid,
                        &src_ids,
                    )
                    .await
                {
                    let msg = format!("批量转存原分享 {share_code} 失败: {err}");
                    for it in chunk {
                        errors.insert(it.key.clone(), msg.clone());
                    }
                    continue;
                }

                // Locate transferred temp fids in work_cid (bounded retry for 115 eventual consistency).
                let mut matched_temp: Vec<(usize, DriveFileEntry)> = Vec::new();
                let mut last_list_err: Option<String> = None;
                for attempt in 0..3 {
                    if attempt > 0 {
                        tokio::time::sleep(Duration::from_millis(350)).await;
                    }
                    match self
                        .executor
                        .list_dir_files(&owner_target, &work_cid, 500)
                        .await
                    {
                        Ok(entries) => {
                            matched_temp = match_chunk_temp_entries(&entries, chunk);
                            if matched_temp.len() == chunk.len() {
                                break;
                            }
                        }
                        Err(err) => {
                            last_list_err = Some(err.to_string());
                        }
                    }
                }

                if matched_temp.is_empty() {
                    let msg = match last_list_err {
                        Some(e) => format!("转存后读取临时目录失败: {e}"),
                        None => format!("转存后在临时目录中未定位到 {share_code} 的文件"),
                    };
                    for it in chunk {
                        errors.insert(it.key.clone(), msg.clone());
                    }
                    continue;
                }

                let temp_fids: Vec<String> =
                    matched_temp.iter().map(|(_, e)| e.fid.clone()).collect();
                let send_res = self
                    .executor
                    .share_send(&owner_target, &temp_fids, None, Some(-1))
                    .await;

                let share_browse_res = match send_res {
                    Ok(sent) => match self
                        .executor
                        .list_share_recursive(
                            &owner_target,
                            &sent.share_code,
                            &sent.receive_code,
                            4,
                        )
                        .await
                    {
                        Ok(browse) => Ok((sent, browse.files)),
                        Err(err) => Err(format!(
                            "自持分享 {} 创建成功，但反查文件 ID 失败: {err}",
                            sent.share_code
                        )),
                    },
                    Err(err) => Err(format!("创建自持长期分享失败: {err}")),
                };

                // Always delete temporary source files so cloud drive capacity is reclaimed
                // regardless of whether listing the new share succeeded.
                if let Err(err) = self.executor.delete_files(&owner_target, &temp_fids).await {
                    warnings.push(format!(
                        "清理洗链临时源文件失败（请手动检查临时目录）: {err}"
                    ));
                } else if settings.clean_recycle_bin {
                    let _ = self
                        .executor
                        .clean_recycle_bin(&owner_target, &settings.recycle_password)
                        .await;
                }

                match share_browse_res {
                    Ok((sent, new_files)) => {
                        let matched_new = match_chunk_share_entries(&new_files, chunk);
                        for (idx, item) in chunk.iter().enumerate() {
                            if let Some(new_entry) = matched_new.get(&idx) {
                                mapped.insert(
                                    item.key.clone(),
                                    RehostedMapping {
                                        new_share_code: sent.share_code.clone(),
                                        new_receive_code: sent.receive_code.clone(),
                                        new_file_id: new_entry.file_id.clone(),
                                        origin_share_code: share_code.clone(),
                                    },
                                );
                            } else {
                                errors.insert(
                                    item.key.clone(),
                                    format!(
                                        "新自持分享 {} 中未匹配到文件 {}",
                                        sent.share_code, item.file_name
                                    ),
                                );
                            }
                        }
                    }
                    Err(err) => {
                        for it in chunk {
                            errors.insert(it.key.clone(), err.clone());
                        }
                    }
                }
            }
        }

        if created_owner_dir {
            let _ = self
                .executor
                .delete_files(&owner_target, std::slice::from_ref(&work_cid))
                .await;
            if settings.clean_recycle_bin {
                let _ = self
                    .executor
                    .clean_recycle_bin(&owner_target, &settings.recycle_password)
                    .await;
            }
        }

        Ok(RehostExecutionOutcome {
            mapped,
            errors,
            warnings,
        })
    }

    pub async fn reorganize_records(
        &self,
        items: Vec<ReorganizeItemInput>,
    ) -> Result<ReorganizeResponse, String> {
        let (effective_templates, _, _) = self.effective_templates().await;
        let now = now_unix_secs();
        let mut updated_count = 0usize;
        let mut renamed_count = 0usize;
        let mut failed = Vec::new();
        let mut scan_upserts: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut scan_deletes: BTreeMap<String, Vec<String>> = BTreeMap::new();

        for item in items {
            let Some(old) = self.store.get_record(&item.record_id).await else {
                failed.push(CommitFailure {
                    file_name: item.record_id,
                    relative_path: String::new(),
                    error: "账本中未找到该记录".to_owned(),
                });
                continue;
            };

            let raw_stem = old
                .file_name
                .rsplit_once('.')
                .map(|(s, _)| s.to_owned())
                .unwrap_or_else(|| old.file_name.clone());
            let new_path = match item
                .relative_path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(explicit) => normalize_relative_strm_path(explicit),
                None => render_strm_relative_path(
                    &effective_templates,
                    &TemplateContext {
                        media_kind: Some(item.media_kind),
                        title: item.title.clone(),
                        original_title: item.original_title.clone(),
                        year: item.year,
                        tmdb_id: item.tmdb_id.clone(),
                        season: item.season,
                        episode: item.episode,
                        resolution: item.resolution.clone(),
                        edition: item.edition.clone(),
                        raw_stem,
                        share_title: old.title.clone(),
                        rel_dir: old
                            .rel_path
                            .rsplit_once('/')
                            .map(|(d, _)| d.to_owned())
                            .unwrap_or_default(),
                        use_fallback: item.use_fallback,
                    },
                ),
            };
            let new_path = match new_path {
                Ok(p) => p,
                Err(err) => {
                    failed.push(CommitFailure {
                        file_name: old.file_name,
                        relative_path: old.relative_path,
                        error: err,
                    });
                    continue;
                }
            };

            let path_changed = new_path != old.relative_path;
            if path_changed {
                let target = build_strm_target(&old.record_id);
                if let Err(err) = self
                    .host
                    .upsert_strm(HostStrmUpsertRequest {
                        library_id: old.library_id.clone(),
                        relative_path: new_path.clone(),
                        content: target,
                        overwrite: item.overwrite,
                    })
                    .await
                {
                    failed.push(CommitFailure {
                        file_name: old.file_name,
                        relative_path: new_path,
                        error: err,
                    });
                    continue;
                }
                let _ = self
                    .host
                    .delete_strm(HostStrmDeleteRequest {
                        library_id: old.library_id.clone(),
                        relative_path: old.relative_path.clone(),
                    })
                    .await;
                scan_upserts
                    .entry(old.library_id.clone())
                    .or_default()
                    .push(new_path.clone());
                scan_deletes
                    .entry(old.library_id.clone())
                    .or_default()
                    .push(old.relative_path.clone());
                renamed_count += 1;
            }

            self.store
                .mutate_ledger(|ledger| {
                    if let Some(rec) = ledger.records.get_mut(&old.record_id) {
                        rec.media_kind = item.media_kind;
                        rec.title = item.title;
                        rec.original_title = item.original_title;
                        rec.year = item.year;
                        rec.tmdb_id = item.tmdb_id;
                        rec.season = item.season;
                        rec.episode = item.episode;
                        rec.resolution = item.resolution;
                        rec.edition = item.edition;
                        rec.relative_path = new_path;
                        rec.updated_at = now;
                    }
                })
                .await?;
            updated_count += 1;
        }

        let mut scan_job_ids = Vec::new();
        let all_libs: HashSet<String> = scan_upserts
            .keys()
            .chain(scan_deletes.keys())
            .cloned()
            .collect();
        for lib_id in all_libs {
            let paths = scan_upserts.remove(&lib_id).unwrap_or_default();
            let deleted_paths = scan_deletes.remove(&lib_id).unwrap_or_default();
            if let Ok(scan) = self
                .host
                .trigger_scan(HostStrmTriggerScanRequest {
                    library_id: lib_id,
                    paths,
                    deleted_paths,
                })
                .await
                && let Some(job_id) = scan.job_id
            {
                scan_job_ids.push(job_id);
            }
        }

        Ok(ReorganizeResponse {
            updated_count,
            renamed_count,
            failed,
            scan_job_ids,
        })
    }

    pub async fn delete_ledger_records(
        &self,
        req: DeleteLedgerRequest,
    ) -> Result<DeleteLedgerResponse, String> {
        let ledger = self.store.ledger_snapshot().await;
        let mut target_ids: Vec<String> = req.record_ids;
        if let Some(batch_id) = req
            .batch_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            for rec in ledger.records.values() {
                if rec.batch_id == batch_id {
                    target_ids.push(rec.record_id.clone());
                }
            }
        }
        target_ids.sort();
        target_ids.dedup();

        let mut deleted_by_lib: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut warnings = Vec::new();
        let mut deleted_ids = Vec::new();

        for id in target_ids {
            let Some(rec) = ledger.records.get(&id) else {
                continue;
            };
            if req.delete_strm_files {
                if let Err(err) = self
                    .host
                    .delete_strm(HostStrmDeleteRequest {
                        library_id: rec.library_id.clone(),
                        relative_path: rec.relative_path.clone(),
                    })
                    .await
                {
                    warnings.push(format!("删除 STRM {} 失败: {err}", rec.relative_path));
                } else {
                    deleted_by_lib
                        .entry(rec.library_id.clone())
                        .or_default()
                        .push(rec.relative_path.clone());
                }
            }
            deleted_ids.push(id);
        }

        let deleted_count = deleted_ids.len();
        self.store
            .mutate_ledger(|state| {
                for id in &deleted_ids {
                    state.records.remove(id);
                    state.temp_cache.remove(id);
                }
                // Prune empty batches
                let active_batches: HashSet<String> =
                    state.records.values().map(|r| r.batch_id.clone()).collect();
                state
                    .batches
                    .retain(|batch_id, _| active_batches.contains(batch_id));
            })
            .await?;

        let mut scan_job_ids = Vec::new();
        if req.trigger_scan {
            for (lib_id, deleted_paths) in deleted_by_lib {
                for chunk in deleted_paths.chunks(MAX_SCAN_PATHS_PER_CALL) {
                    if let Ok(scan) = self
                        .host
                        .trigger_scan(HostStrmTriggerScanRequest {
                            library_id: lib_id.clone(),
                            paths: Vec::new(),
                            deleted_paths: chunk.to_vec(),
                        })
                        .await
                        && let Some(job_id) = scan.job_id
                    {
                        scan_job_ids.push(job_id);
                    }
                }
            }
        }

        Ok(DeleteLedgerResponse {
            deleted_count,
            scan_job_ids,
            warnings,
        })
    }

    pub async fn check_batch_validity(&self, batch_id: &str) -> Result<RecordStatus, String> {
        let settings = self.store.settings().await;
        let account_target = self.resolve_account_target(&settings, false).await?;
        let ledger = self.store.ledger_snapshot().await;
        let batch = ledger
            .batches
            .get(batch_id)
            .cloned()
            .ok_or_else(|| format!("未找到分享批次: {batch_id}"))?;
        let new_status = match self
            .executor
            .list_share_recursive(&account_target, &batch.share_code, &batch.receive_code, 1)
            .await
        {
            Ok(_) => RecordStatus::Active,
            Err(err) if err.is_auth_or_risk() => return Err(err.to_string()),
            Err(_) => RecordStatus::Invalid,
        };
        let now = now_unix_secs();
        self.store
            .mutate_ledger(|state| {
                if let Some(b) = state.batches.get_mut(batch_id) {
                    b.status = new_status;
                    b.last_checked_at = Some(now);
                    b.updated_at = now;
                }
                for rec in state.records.values_mut() {
                    if rec.batch_id == batch_id {
                        rec.status = new_status;
                        rec.updated_at = now;
                    }
                }
            })
            .await?;
        Ok(new_status)
    }

    pub async fn update_templates(
        &self,
        req: UpdateTemplatesRequest,
    ) -> Result<(NamingMode, NamingTemplates), String> {
        let updated = self
            .store
            .update_settings(|s| {
                if let Some(mode) = req.naming_mode {
                    s.naming_mode = mode;
                }
                s.templates = req.templates;
                Ok(())
            })
            .await?;
        Ok((updated.naming_mode, updated.templates))
    }

    pub async fn update_settings(
        &self,
        req: UpdateSettingsRequest,
    ) -> Result<MaskedPluginSettings, String> {
        let current = self.store.settings().await;
        let next_account_mode = req.account_mode.unwrap_or(current.account_mode);
        let next_host_account_name = req
            .host_account_name
            .as_deref()
            .map(str::trim)
            .map(str::to_owned)
            .unwrap_or_else(|| current.host_account_name.clone());
        let next_share_owner_name = req
            .share_owner_account_name
            .as_deref()
            .map(str::trim)
            .map(str::to_owned)
            .unwrap_or_else(|| current.share_owner_account_name.clone());

        let mut next_cookie = if req.clear_cookie {
            String::new()
        } else if let Some(raw_cookie) = req
            .cookie
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            normalize_cookie(raw_cookie).map_err(|err| err.to_string())?
        } else {
            current.cookie.clone()
        };

        let mut next_cid = req
            .temp_dir_cid
            .as_deref()
            .map(str::trim)
            .map(str::to_owned)
            .unwrap_or_else(|| current.temp_dir_cid.clone());

        if let Some(dir_name) = req
            .create_temp_dir_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let mut preview_settings = current.clone();
            preview_settings.account_mode = next_account_mode;
            preview_settings.host_account_name = next_host_account_name.clone();
            preview_settings.cookie = next_cookie.clone();
            let account_target = self
                .resolve_account_target(&preview_settings, false)
                .await?;
            next_cid = self
                .executor
                .create_dir(&account_target, "0", dir_name)
                .await
                .map_err(|err| format!("创建隔离临时目录失败: {err}"))?;
        }

        if next_cid == "0" {
            return Err("隔离临时目录 CID 禁止设置为网盘根目录 0，请使用专用子目录".to_owned());
        }

        let account_changed = current.account_mode != next_account_mode
            || current.host_account_name != next_host_account_name;

        let updated = self
            .store
            .update_settings(|s| {
                if let Some(mode) = req.naming_mode {
                    s.naming_mode = mode;
                }
                s.account_mode = next_account_mode;
                s.host_account_name = next_host_account_name;
                s.share_owner_account_name = next_share_owner_name;
                if let Some(import_mode) = req.default_import_mode {
                    s.default_import_mode = import_mode;
                }
                if let Some(batch_size) = req.self_host_batch_size {
                    s.self_host_batch_size = batch_size.clamp(1, 200);
                }
                s.cookie = std::mem::take(&mut next_cookie);
                s.temp_dir_cid = next_cid;
                if let Some(policy) = req.cleanup_policy {
                    s.cleanup_policy = policy;
                }
                if let Some(max_items) = req.lru_max_items {
                    s.lru_max_items = max_items.clamp(1, 500);
                }
                if let Some(max_gb) = req.lru_max_gb {
                    s.lru_max_gb = max_gb.min(100_000);
                }
                if let Some(mins) = req.delayed_delete_minutes {
                    s.delayed_delete_minutes = mins.clamp(1, 10_080);
                }
                if let Some(clean_rb) = req.clean_recycle_bin {
                    s.clean_recycle_bin = clean_rb;
                }
                if let Some(pwd) = req.recycle_password {
                    s.recycle_password = pwd.trim().to_owned();
                }
                if let Some(ttl) = req.url_cache_ttl_secs {
                    s.url_cache_ttl_secs = ttl.clamp(30, 3600);
                }
                Ok(())
            })
            .await?;

        if account_changed {
            let _ = self
                .store
                .mutate_ledger(|ledger| {
                    ledger.temp_cache.clear();
                })
                .await;
        }
        self.resolver.clear_url_cache().await;
        Ok(updated.to_masked())
    }

    pub async fn test_connection(&self) -> ConnectionTestResponse {
        let settings = self.store.settings().await;
        let account_target = match self.resolve_account_target(&settings, false).await {
            Ok(t) => t,
            Err(message) => {
                return ConnectionTestResponse {
                    ok: false,
                    profile: None,
                    temp_dir_readable: false,
                    temp_dir_file_count: 0,
                    message,
                };
            }
        };
        let profile = match self.executor.test_connection(&account_target).await {
            Ok(p) => p,
            Err(err) => {
                return ConnectionTestResponse {
                    ok: false,
                    profile: None,
                    temp_dir_readable: false,
                    temp_dir_file_count: 0,
                    message: format!("115 账号验证失败: {err}"),
                };
            }
        };
        let cid = settings.temp_dir_cid.trim();
        if cid.is_empty() || cid == "0" {
            return ConnectionTestResponse {
                ok: true,
                profile: Some(profile),
                temp_dir_readable: false,
                temp_dir_file_count: 0,
                message: "115 账号有效，但尚未配置隔离临时目录 CID".to_owned(),
            };
        }
        match self.executor.list_dir_files(&account_target, cid, 50).await {
            Ok(entries) => ConnectionTestResponse {
                ok: true,
                profile: Some(profile),
                temp_dir_readable: true,
                temp_dir_file_count: entries.len(),
                message: format!("连接正常，隔离临时目录可读（当前 {} 项）", entries.len()),
            },
            Err(err) => ConnectionTestResponse {
                ok: false,
                profile: Some(profile),
                temp_dir_readable: false,
                temp_dir_file_count: 0,
                message: format!("115 账号有效，但隔离临时目录不可读: {err}"),
            },
        }
    }

    pub async fn ledger_view(
        &self,
        library_id: Option<&str>,
        query: Option<&str>,
    ) -> LedgerViewResponse {
        let ledger = self.store.ledger_snapshot().await;
        let stats = self.store.stats().await;
        let q = query
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        let lib = library_id.map(str::trim).filter(|s| !s.is_empty());

        let mut batches: Vec<ShareBatchRecord> = ledger
            .batches
            .into_values()
            .filter(|b| lib.is_none_or(|l| b.library_id == l))
            .collect();
        batches.sort_by_key(|a| std::cmp::Reverse(a.updated_at));

        let mut records: Vec<VoidStrmRecord> = ledger
            .records
            .into_values()
            .filter(|r| lib.is_none_or(|l| r.library_id == l))
            .filter(|r| {
                q.is_empty()
                    || r.title.to_ascii_lowercase().contains(&q)
                    || r.relative_path.to_ascii_lowercase().contains(&q)
                    || r.file_name.to_ascii_lowercase().contains(&q)
                    || r.share_code.to_ascii_lowercase().contains(&q)
            })
            .collect();
        records.sort_by_key(|a| std::cmp::Reverse(a.updated_at));

        LedgerViewResponse {
            batches,
            records,
            stats,
        }
    }
}

fn is_valid_non_root_p115_cid(raw: &str) -> bool {
    let trimmed = raw.trim();
    !trimmed.is_empty()
        && trimmed != "0"
        && trimmed.len() <= 32
        && trimmed.bytes().all(|b| b.is_ascii_digit())
}

struct RehostSourceItem {
    key: String,
    share_code: String,
    receive_code: String,
    file_id: String,
    file_name: String,
    size: u64,
    sha1: String,
}

#[derive(Clone, Debug)]
struct RehostedMapping {
    new_share_code: String,
    new_receive_code: String,
    new_file_id: String,
    origin_share_code: String,
}

struct RehostExecutionOutcome {
    mapped: HashMap<String, RehostedMapping>,
    errors: HashMap<String, String>,
    warnings: Vec<String>,
}

fn match_chunk_temp_entries(
    entries: &[DriveFileEntry],
    chunk: &[RehostSourceItem],
) -> Vec<(usize, DriveFileEntry)> {
    let files: Vec<&DriveFileEntry> = entries
        .iter()
        .filter(|e| !e.is_dir && !e.fid.is_empty())
        .collect();
    let mut used_fids: HashSet<String> = HashSet::new();
    let mut out = Vec::new();
    for (idx, item) in chunk.iter().enumerate() {
        let matched = if !item.sha1.is_empty() {
            files
                .iter()
                .find(|e| !used_fids.contains(&e.fid) && e.sha1.eq_ignore_ascii_case(&item.sha1))
        } else {
            None
        }
        .or_else(|| {
            if item.size > 0 {
                files.iter().find(|e| {
                    !used_fids.contains(&e.fid) && e.name == item.file_name && e.size == item.size
                })
            } else {
                None
            }
        })
        .or_else(|| {
            files
                .iter()
                .find(|e| !used_fids.contains(&e.fid) && e.name == item.file_name)
        });
        if let Some(entry) = matched {
            used_fids.insert(entry.fid.clone());
            out.push((idx, (*entry).clone()));
        }
    }
    out
}

fn match_chunk_share_entries(
    entries: &[ShareFileEntry],
    chunk: &[RehostSourceItem],
) -> HashMap<usize, ShareFileEntry> {
    let mut used_ids: HashSet<String> = HashSet::new();
    let mut out = HashMap::new();
    for (idx, item) in chunk.iter().enumerate() {
        let matched = if !item.sha1.is_empty() {
            entries
                .iter()
                .find(|e| !used_ids.contains(&e.file_id) && e.sha1.eq_ignore_ascii_case(&item.sha1))
        } else {
            None
        }
        .or_else(|| {
            if item.size > 0 {
                entries.iter().find(|e| {
                    !used_ids.contains(&e.file_id)
                        && e.name == item.file_name
                        && e.size == item.size
                })
            } else {
                None
            }
        })
        .or_else(|| {
            entries
                .iter()
                .find(|e| !used_ids.contains(&e.file_id) && e.name == item.file_name)
        });
        if let Some(entry) = matched {
            used_ids.insert(entry.file_id.clone());
            out.insert(idx, entry.clone());
        }
    }
    out
}

fn pick_best_metadata_match<'a>(
    query_title: &str,
    query_year: Option<i32>,
    items: &'a [HostMetadataSearchItem],
) -> Option<&'a HostMetadataSearchItem> {
    if items.is_empty() {
        return None;
    }
    let norm_query = query_title.trim().to_ascii_lowercase();
    items.iter().max_by_key(|item| {
        let mut score = 0i32;
        let t = item.title.trim().to_ascii_lowercase();
        let orig = item
            .original_title
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        if t == norm_query || orig == norm_query {
            score += 100;
        } else if t.contains(&norm_query) || norm_query.contains(&t) {
            score += 50;
        }
        if let (Some(qy), Some(iy)) = (query_year, item.year) {
            if qy == iy {
                score += 60;
            } else if (qy - iy).abs() == 1 {
                score += 20;
            }
        }
        if !item.provider_id.trim().is_empty() {
            score += 10;
        }
        score
    })
}

pub fn render_sample_previews(templates: &NamingTemplates) -> Value {
    let movie = render_strm_relative_path(
        templates,
        &TemplateContext {
            media_kind: Some(MediaKind::Movie),
            title: "沙丘2".to_owned(),
            original_title: Some("Dune Part Two".to_owned()),
            year: Some(2024),
            tmdb_id: Some("693134".to_owned()),
            resolution: Some("2160p".to_owned()),
            edition: Some("DV".to_owned()),
            raw_stem: "Dune.Part.Two.2024.2160p.DV".to_owned(),
            ..Default::default()
        },
    )
    .unwrap_or_else(|err| format!("模板错误: {err}"));

    let series = render_strm_relative_path(
        templates,
        &TemplateContext {
            media_kind: Some(MediaKind::Series),
            title: "三体".to_owned(),
            original_title: Some("Three-Body".to_owned()),
            year: Some(2023),
            tmdb_id: Some("108296".to_owned()),
            season: Some(1),
            episode: Some(3),
            resolution: Some("1080p".to_owned()),
            raw_stem: "Three.Body.S01E03.1080p".to_owned(),
            ..Default::default()
        },
    )
    .unwrap_or_else(|err| format!("模板错误: {err}"));

    let special = render_strm_relative_path(
        templates,
        &TemplateContext {
            media_kind: Some(MediaKind::Special),
            title: "葬送的芙莉莲".to_owned(),
            year: Some(2023),
            tmdb_id: Some("209867".to_owned()),
            season: Some(0),
            episode: Some(1),
            resolution: Some("1080p".to_owned()),
            raw_stem: "Frieren.OVA.01".to_owned(),
            ..Default::default()
        },
    )
    .unwrap_or_else(|err| format!("模板错误: {err}"));

    let fallback = render_strm_relative_path(
        templates,
        &TemplateContext {
            use_fallback: true,
            share_title: "经典电影合集".to_owned(),
            rel_dir: "4K收藏".to_owned(),
            raw_stem: "Movie.Raw.Name.2160p".to_owned(),
            ..Default::default()
        },
    )
    .unwrap_or_else(|err| format!("模板错误: {err}"));

    json!({
        "movie": movie,
        "series": series,
        "special": special,
        "fallback": fallback,
    })
}
