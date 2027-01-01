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
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::application::plugin_protocol::{PluginRequest, PluginResponse, PluginRpcError};

use self::{
    host_client::{
        HostGateway, HostLibrarySummary, HostMetadataSearchItem, HostMetadataSearchRequest,
        HostStrmDeleteRequest, HostStrmTriggerScanRequest, HostStrmUpsertRequest,
    },
    p115_client::{
        AccountProfile, P115Backend, P115Client, P115Endpoints, normalize_cookie, parse_share_links,
    },
    parser::{MediaKind, parse_share_media_file},
    resolver::{ResolveOutcome, VoidStrmResolver, build_strm_target},
    store::{
        CleanupPolicy, LedgerStats, MaskedPluginSettings, RecordStatus, ShareBatchRecord,
        VoidStateStore, VoidStrmRecord, generate_record_id, now_unix_secs,
    },
    template::{
        NamingTemplates, TemplateContext, normalize_relative_strm_path, render_strm_relative_path,
    },
};

pub const PLUGIN_ID: &str = "org.lux.p115-void";
pub const PLUGIN_NAME: &str = "115 虚空库工作台";
pub const PLUGIN_VERSION: &str = "0.1.1";
pub const PLUGIN_API_VERSION: u32 = 3;
const MAX_SCAN_PATHS_PER_CALL: usize = 500;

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
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareCommitResponse {
    pub created_count: usize,
    pub updated_count: usize,
    pub failed: Vec<CommitFailure>,
    pub scan_job_ids: Vec<String>,
    pub record_ids: Vec<String>,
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
pub struct UpdateSettingsRequest {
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
    p115: Arc<dyn P115Backend>,
    host: Arc<dyn HostGateway>,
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
        let resolver = Arc::new(VoidStrmResolver::new(Arc::clone(&store), Arc::clone(&p115)));
        Ok(Self {
            store,
            p115,
            host,
            resolver,
        })
    }

    pub fn store(&self) -> &Arc<VoidStateStore> {
        &self.store
    }

    pub fn resolver(&self) -> &Arc<VoidStrmResolver> {
        &self.resolver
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
                let configured = settings.is_ready_for_playback();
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
                        "message": if configured {
                            "115 虚空库就绪"
                        } else {
                            "请在插件工作台配置 115 Cookie 与隔离临时目录 CID"
                        },
                        "details": {
                            "recordCount": stats.record_count,
                            "tempCacheCount": stats.temp_cache_count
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
        let settings = self.store.settings().await.to_masked();
        let stats = self.store.stats().await;
        BootstrapResponse {
            plugin_id: PLUGIN_ID.to_owned(),
            plugin_version: PLUGIN_VERSION.to_owned(),
            libraries,
            library_error,
            settings,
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
        let settings = self.store.settings().await;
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
                language: Some(settings.templates.language),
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
        if settings.cookie.trim().is_empty() {
            return Err("请先在「账号与策略」中配置 115 Cookie".to_owned());
        }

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
                .p115
                .list_share_recursive(
                    &settings.cookie,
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
                    &settings.templates.video_extensions,
                    settings.templates.min_size_mb,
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

        // Auto-match metadata once per distinct non-skipped group (bounded to 12 groups).
        if req.auto_match_metadata {
            for key in group_order.iter().take(12) {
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
                        language: Some(settings.templates.language.clone()),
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

        // Render target paths and detect conflicts (against existing ledger + within this batch).
        let mut batch_seen_paths: HashSet<String> = HashSet::new();
        for item in &mut items {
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
            match render_strm_relative_path(&settings.templates, &ctx) {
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
        })
    }

    pub async fn commit_shares(
        &self,
        req: ShareCommitRequest,
    ) -> Result<ShareCommitResponse, String> {
        if req.items.is_empty() {
            return Err("提交列表为空，请至少勾选 1 个条目".to_owned());
        }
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

        let now = now_unix_secs();
        let mut created_count = 0usize;
        let mut updated_count = 0usize;
        let mut failed = Vec::new();
        let mut written_paths = Vec::new();
        let mut record_ids = Vec::new();
        let mut share_batch_ids: HashMap<(String, String), String> = HashMap::new();

        for item in req.items {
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
                    let batch_key = (item.share_code.clone(), item.receive_code.clone());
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
                        share_code: item.share_code.clone(),
                        receive_code: item.receive_code.clone(),
                        file_id: item.file_id,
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
                    };

                    self.store
                        .mutate_ledger(|ledger| {
                            ledger
                                .batches
                                .entry(batch_id.clone())
                                .and_modify(|b| {
                                    b.updated_at = now;
                                    b.status = RecordStatus::Active;
                                })
                                .or_insert_with(|| ShareBatchRecord {
                                    batch_id: batch_id.clone(),
                                    share_code: item.share_code,
                                    receive_code: item.receive_code,
                                    share_title: batch_title,
                                    library_id: req.library_id.clone(),
                                    library_name: library_name.clone(),
                                    status: RecordStatus::Active,
                                    created_at: now,
                                    updated_at: now,
                                    last_checked_at: Some(now),
                                });
                            ledger.records.insert(record_id.clone(), rec);
                        })
                        .await?;

                    if res.created && existing.is_none() {
                        created_count += 1;
                    } else {
                        updated_count += 1;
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
            failed,
            scan_job_ids,
            record_ids,
        })
    }

    pub async fn reorganize_records(
        &self,
        items: Vec<ReorganizeItemInput>,
    ) -> Result<ReorganizeResponse, String> {
        let settings = self.store.settings().await;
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
                    &settings.templates,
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
        if settings.cookie.trim().is_empty() {
            return Err("请先配置 115 Cookie".to_owned());
        }
        let ledger = self.store.ledger_snapshot().await;
        let batch = ledger
            .batches
            .get(batch_id)
            .cloned()
            .ok_or_else(|| format!("未找到分享批次: {batch_id}"))?;
        let new_status = match self
            .p115
            .list_share_recursive(&settings.cookie, &batch.share_code, &batch.receive_code, 1)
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
        templates: NamingTemplates,
    ) -> Result<NamingTemplates, String> {
        let updated = self
            .store
            .update_settings(|s| {
                s.templates = templates;
                Ok(())
            })
            .await?;
        Ok(updated.templates)
    }

    pub async fn update_settings(
        &self,
        req: UpdateSettingsRequest,
    ) -> Result<MaskedPluginSettings, String> {
        let current = self.store.settings().await;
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
            if next_cookie.is_empty() {
                return Err("请先填写有效的 115 Cookie 再一键创建隔离临时目录".to_owned());
            }
            next_cid = self
                .p115
                .create_dir(&next_cookie, "0", dir_name)
                .await
                .map_err(|err| format!("创建隔离临时目录失败: {err}"))?;
        }

        if next_cid == "0" {
            return Err("隔离临时目录 CID 禁止设置为网盘根目录 0，请使用专用子目录".to_owned());
        }

        let updated = self
            .store
            .update_settings(|s| {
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

        self.resolver.clear_url_cache().await;
        Ok(updated.to_masked())
    }

    pub async fn test_connection(&self) -> ConnectionTestResponse {
        let settings = self.store.settings().await;
        if settings.cookie.trim().is_empty() {
            return ConnectionTestResponse {
                ok: false,
                profile: None,
                temp_dir_readable: false,
                temp_dir_file_count: 0,
                message: "尚未配置 115 Cookie".to_owned(),
            };
        }
        let profile = match self.p115.test_connection(&settings.cookie).await {
            Ok(p) => p,
            Err(err) => {
                return ConnectionTestResponse {
                    ok: false,
                    profile: None,
                    temp_dir_readable: false,
                    temp_dir_file_count: 0,
                    message: format!("115 Cookie 验证失败: {err}"),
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
                message: "Cookie 有效，但尚未配置隔离临时目录 CID".to_owned(),
            };
        }
        match self.p115.list_dir_files(&settings.cookie, cid, 50).await {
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
                message: format!("Cookie 有效，但隔离临时目录不可读: {err}"),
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
