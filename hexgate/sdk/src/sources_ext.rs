//! Optional `vfs.v1` Source & Downloader wire types and adapter helpers (`feature = "sources"`).

use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine as _;
use hexgate_core::{HexError, Result};
use hexgate_sources::{
    AddTorrentOptions, DownloaderClient, DownloaderFile, DownloaderLimits, DownloaderPeer,
    DownloaderQueueAction, DownloaderShareLimits, DownloaderTask, DownloaderTaskLimits,
    DownloaderTaskOptions, DownloaderTracker, SearchQuery, SourceDiagnoseResult, SourceItem,
    SourcePayload, TagUpdateMode, TrackerAction,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginSourceSearchRequest {
    #[serde(default)]
    pub query: String,
    #[serde(default)]
    pub tmdb_id: i32,
    #[serde(default)]
    pub imdb_id: String,
    #[serde(default)]
    pub douban_id: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub year: i32,
    #[serde(default)]
    pub season: i32,
    #[serde(default)]
    pub episode: i32,
    #[serde(default)]
    pub providers: Vec<String>,
    #[serde(default)]
    pub limit: i32,
}

impl PluginSourceSearchRequest {
    pub fn into_search_query(self) -> SearchQuery {
        SearchQuery {
            keyword: self.query,
            tmdb_id: (self.tmdb_id > 0).then_some(self.tmdb_id as i64),
            imdb_id: (!self.imdb_id.trim().is_empty()).then_some(self.imdb_id),
            media_type: self.kind,
            season: (self.season > 0).then_some(self.season),
            episode: (self.episode > 0).then_some(self.episode),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginSourceFeedRequest {
    #[serde(default)]
    pub limit: i32,
    #[serde(default)]
    pub since_unix: i64,
    #[serde(default)]
    pub cursor: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginSourceDetailRequest {
    #[serde(default)]
    pub external_id: String,
    #[serde(default)]
    pub detail_url: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginSourcePayloadRequest {
    #[serde(default)]
    pub external_id: String,
    #[serde(default)]
    pub download_url: String,
    #[serde(default)]
    pub allow_paid_unlock: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginSourceItemsResponse {
    #[serde(default)]
    pub items: Vec<SourceItem>,
    #[serde(default)]
    pub next_cursor: String,
    #[serde(default)]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginDownloaderStatusResponse {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub free_space_bytes: i64,
    #[serde(default)]
    pub default_save_path: String,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginDownloaderSubmitRequest {
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub payload_b64: String,
    #[serde(default)]
    pub magnet: String,
    #[serde(default)]
    pub info_hash: String,
    #[serde(default)]
    pub save_path: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub paused: bool,
    #[serde(default)]
    pub content_layout: String,
    #[serde(default)]
    pub auto_tmm: Option<bool>,
    #[serde(default)]
    pub upload_limit: i64,
    #[serde(default)]
    pub download_limit: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginDownloaderSubmitResponse {
    #[serde(default)]
    pub info_hash: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub already_exists: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginDownloaderGetRequest {
    #[serde(default)]
    pub info_hash: String,
    #[serde(default)]
    pub include_files: bool,
    #[serde(default)]
    pub include_trackers: bool,
    #[serde(default)]
    pub include_peers: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginDownloaderListRequest {
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub hashes: Vec<String>,
    #[serde(default)]
    pub include_files: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginDownloaderTask {
    #[serde(default)]
    pub info_hash: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub root_name: String,
    #[serde(default)]
    pub state: String,
    #[serde(default)]
    pub progress: f64,
    #[serde(default)]
    pub total_size: i64,
    #[serde(default)]
    pub downloaded_bytes: i64,
    #[serde(default)]
    pub uploaded_bytes: i64,
    #[serde(default)]
    pub download_speed: i64,
    #[serde(default)]
    pub upload_speed: i64,
    #[serde(default)]
    pub eta: i64,
    #[serde(default)]
    pub num_seeds: i32,
    #[serde(default)]
    pub num_leechs: i32,
    #[serde(default)]
    pub ratio: f64,
    #[serde(default)]
    pub seeding_time_sec: i64,
    #[serde(default)]
    pub save_path: String,
    #[serde(default)]
    pub content_path: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub tracker: String,
    #[serde(default)]
    pub download_limit: i64,
    #[serde(default)]
    pub upload_limit: i64,
    #[serde(default)]
    pub queue_position: i32,
    #[serde(default)]
    pub force_start: bool,
    #[serde(default)]
    pub sequential_download: bool,
    #[serde(default)]
    pub first_last_piece_prio: bool,
    #[serde(default)]
    pub super_seeding: bool,
    #[serde(default)]
    pub auto_tmm: bool,
    #[serde(default)]
    pub ratio_limit: Option<f64>,
    #[serde(default)]
    pub seeding_time_limit_min: Option<i64>,
    #[serde(default)]
    pub added_at: i64,
    #[serde(default)]
    pub completed_at: i64,
    #[serde(default)]
    pub error_message: String,
    #[serde(default)]
    pub files: Vec<DownloaderFile>,
    #[serde(default)]
    pub trackers: Vec<DownloaderTracker>,
    #[serde(default)]
    pub peers: Vec<DownloaderPeer>,
}

impl From<DownloaderTask> for PluginDownloaderTask {
    fn from(t: DownloaderTask) -> Self {
        let info_hash = if !t.info_hash.is_empty() {
            t.info_hash
        } else {
            t.hash
        };
        let downloaded_bytes = if t.downloaded_bytes > 0 {
            t.downloaded_bytes
        } else {
            t.downloaded
        };
        let download_speed = if t.download_speed > 0 {
            t.download_speed
        } else {
            t.dlspeed
        };
        let upload_speed = if t.upload_speed > 0 {
            t.upload_speed
        } else {
            t.upspeed
        };
        Self {
            info_hash,
            name: t.name,
            root_name: t.root_name,
            state: t.state,
            progress: t.progress,
            total_size: t.total_size,
            downloaded_bytes,
            uploaded_bytes: t.uploaded_bytes,
            download_speed,
            upload_speed,
            eta: t.eta,
            num_seeds: t.num_seeds,
            num_leechs: t.num_leechs,
            ratio: t.ratio,
            seeding_time_sec: t.seeding_time_sec,
            save_path: t.save_path,
            content_path: t.content_path,
            category: t.category,
            tags: t.tags,
            tracker: t.tracker,
            download_limit: t.download_limit,
            upload_limit: t.upload_limit,
            queue_position: t.queue_position,
            force_start: t.force_start,
            sequential_download: t.sequential_download,
            first_last_piece_prio: t.first_last_piece_prio,
            super_seeding: t.super_seeding,
            auto_tmm: t.auto_tmm,
            ratio_limit: t.ratio_limit,
            seeding_time_limit_min: t.seeding_time_limit_min,
            added_at: t.added_at,
            completed_at: t.completed_at,
            error_message: t.error_message,
            files: t.files,
            trackers: t.trackers,
            peers: t.peers,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginDownloaderListResponse {
    #[serde(default)]
    pub tasks: Vec<PluginDownloaderTask>,
}

/// Source domain plugin backend.
#[async_trait]
pub trait SourcePluginBackend: Send + Sync {
    async fn source_search(
        &self,
        id: &str,
        req: PluginSourceSearchRequest,
    ) -> Result<PluginSourceItemsResponse>;

    async fn source_feed(
        &self,
        id: &str,
        req: PluginSourceFeedRequest,
    ) -> Result<PluginSourceItemsResponse>;

    async fn source_detail(
        &self,
        _id: &str,
        _req: PluginSourceDetailRequest,
    ) -> Result<Option<SourceItem>> {
        Err(HexError::Unsupported("source/detail not supported".into()))
    }

    async fn source_payload(
        &self,
        _id: &str,
        _req: PluginSourcePayloadRequest,
    ) -> Result<SourcePayload> {
        Err(HexError::Unsupported("source/payload not supported".into()))
    }

    async fn source_diagnose(&self, id: &str) -> Result<SourceDiagnoseResult>;
}

/// Downloader domain plugin backend.
#[async_trait]
pub trait DownloaderPluginBackend: Send + Sync {
    async fn downloader_status(&self, id: &str) -> Result<PluginDownloaderStatusResponse>;
    async fn downloader_limits_get(&self, id: &str) -> Result<DownloaderLimits>;
    async fn downloader_limits_set(
        &self,
        id: &str,
        limits: DownloaderLimits,
    ) -> Result<DownloaderLimits>;
    async fn downloader_submit(
        &self,
        id: &str,
        req: PluginDownloaderSubmitRequest,
    ) -> Result<PluginDownloaderSubmitResponse>;
    async fn downloader_get(
        &self,
        id: &str,
        req: PluginDownloaderGetRequest,
    ) -> Result<Option<PluginDownloaderTask>>;
    async fn downloader_list(
        &self,
        id: &str,
        req: PluginDownloaderListRequest,
    ) -> Result<PluginDownloaderListResponse>;
    async fn downloader_action(&self, id: &str, endpoint: &str, payload: Value) -> Result<Value>;
}

/// Generic dispatcher mapping all `vfs.v1` downloader endpoints onto any [`DownloaderClient`].
pub async fn dispatch_downloader_submit(
    dl: &Arc<dyn DownloaderClient>,
    req: PluginDownloaderSubmitRequest,
) -> Result<PluginDownloaderSubmitResponse> {
    let opts = AddTorrentOptions {
        save_path: (!req.save_path.trim().is_empty()).then_some(req.save_path),
        category: (!req.category.trim().is_empty()).then_some(req.category),
        tags: req.tags,
        paused: req.paused,
        content_layout: (!req.content_layout.trim().is_empty()).then_some(req.content_layout),
        auto_tmm: req.auto_tmm,
        upload_limit: (req.upload_limit > 0).then_some(req.upload_limit),
        download_limit: (req.download_limit > 0).then_some(req.download_limit),
    };
    let kind = req.kind.trim().to_ascii_lowercase();
    let submitted = if kind == "torrent" || !req.payload_b64.trim().is_empty() {
        let raw = base64::engine::general_purpose::STANDARD
            .decode(req.payload_b64.trim())
            .map_err(|e| HexError::InvalidInput(format!("invalid torrent payload_b64: {e}")))?;
        dl.add_torrent_bytes(&raw, &opts).await?
    } else if !req.magnet.trim().is_empty() {
        dl.add_url_with_options(req.magnet.trim(), &opts).await?
    } else {
        return Err(HexError::InvalidInput(
            "downloader submit requires payload_b64 or magnet".into(),
        ));
    };
    Ok(PluginDownloaderSubmitResponse {
        info_hash: submitted.info_hash,
        name: submitted.name,
        already_exists: submitted.already_exists,
    })
}

/// Generic dispatcher mapping all 16 `POST /v1/instances/{id}/downloader/{endpoint}` mutations
/// onto any [`DownloaderClient`].
pub async fn dispatch_downloader_action(
    dl: &Arc<dyn DownloaderClient>,
    endpoint: &str,
    payload: Value,
) -> Result<Value> {
    let extract_hashes = |v: &Value| -> Vec<String> {
        let mut out = Vec::new();
        if let Some(arr) = v.get("hashes").and_then(Value::as_array) {
            for item in arr {
                if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    out.push(s.to_owned());
                }
            }
        }
        if out.is_empty()
            && let Some(single) = v
                .get("info_hash")
                .or_else(|| v.get("hash"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            out.push(single.to_owned());
        }
        out
    };

    match endpoint.trim().to_ascii_lowercase().as_str() {
        "pause" => {
            dl.pause(&extract_hashes(&payload)).await?;
            Ok(json!({ "ok": true }))
        }
        "resume" | "resume-batch" => {
            dl.resume(&extract_hashes(&payload)).await?;
            Ok(json!({ "ok": true }))
        }
        "delete" => {
            let delete_files = payload
                .get("delete_files")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            dl.delete(&extract_hashes(&payload), delete_files).await?;
            Ok(json!({ "ok": true }))
        }
        "recheck" => {
            dl.recheck(&extract_hashes(&payload)).await?;
            Ok(json!({ "ok": true }))
        }
        "reannounce" => {
            dl.reannounce(&extract_hashes(&payload)).await?;
            Ok(json!({ "ok": true }))
        }
        "move" => {
            let save_path = payload
                .get("save_path")
                .and_then(Value::as_str)
                .unwrap_or_default();
            dl.move_location(&extract_hashes(&payload), save_path)
                .await?;
            Ok(json!({ "ok": true }))
        }
        "select-files" => {
            let hash = payload
                .get("info_hash")
                .or_else(|| payload.get("hash"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let indices: Vec<usize> = payload
                .get("selected_indices")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_u64().map(|n| n as usize))
                        .collect()
                })
                .unwrap_or_default();
            let changed = dl.set_file_selection(hash, &indices).await?;
            Ok(json!({ "ok": true, "changed": changed }))
        }
        "category" => {
            let category = payload
                .get("category")
                .and_then(Value::as_str)
                .unwrap_or_default();
            dl.set_category(&extract_hashes(&payload), category).await?;
            Ok(json!({ "ok": true }))
        }
        "tags" => {
            let tags: Vec<String> = payload
                .get("tags")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let mode = match payload
                .get("mode")
                .and_then(Value::as_str)
                .unwrap_or("add")
                .to_ascii_lowercase()
                .as_str()
            {
                "remove" => TagUpdateMode::Remove,
                "set" => TagUpdateMode::Set,
                _ => TagUpdateMode::Add,
            };
            dl.update_tags(&extract_hashes(&payload), &tags, mode)
                .await?;
            Ok(json!({ "ok": true }))
        }
        "task-limits" => {
            let limits = DownloaderTaskLimits {
                download_bps: payload.get("download_bps").and_then(Value::as_i64),
                upload_bps: payload.get("upload_bps").and_then(Value::as_i64),
            };
            dl.set_task_limits(&extract_hashes(&payload), &limits)
                .await?;
            Ok(json!({ "ok": true }))
        }
        "task-options" => {
            let opts = DownloaderTaskOptions {
                force_start: payload.get("force_start").and_then(Value::as_bool),
                sequential_download: payload.get("sequential_download").and_then(Value::as_bool),
                first_last_piece_prio: payload
                    .get("first_last_piece_prio")
                    .and_then(Value::as_bool),
                super_seeding: payload.get("super_seeding").and_then(Value::as_bool),
                auto_tmm: payload.get("auto_tmm").and_then(Value::as_bool),
            };
            dl.set_task_options(&extract_hashes(&payload), &opts)
                .await?;
            Ok(json!({ "ok": true }))
        }
        "queue" => {
            let act = match payload
                .get("action")
                .and_then(Value::as_str)
                .unwrap_or("top")
                .to_ascii_lowercase()
                .as_str()
            {
                "up" => DownloaderQueueAction::Up,
                "down" => DownloaderQueueAction::Down,
                "bottom" => DownloaderQueueAction::Bottom,
                _ => DownloaderQueueAction::Top,
            };
            dl.queue_action(&extract_hashes(&payload), act).await?;
            Ok(json!({ "ok": true }))
        }
        "share-limits" => {
            let limits = DownloaderShareLimits {
                ratio_limit: payload.get("ratio_limit").and_then(Value::as_f64),
                seeding_time_limit_min: payload
                    .get("seeding_time_limit_min")
                    .and_then(Value::as_i64),
            };
            dl.set_share_limits(&extract_hashes(&payload), &limits)
                .await?;
            Ok(json!({ "ok": true }))
        }
        "trackers" => {
            let hash = payload
                .get("info_hash")
                .or_else(|| payload.get("hash"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let urls: Vec<String> = payload
                .get("urls")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let action = match payload
                .get("action")
                .and_then(Value::as_str)
                .unwrap_or("add")
                .to_ascii_lowercase()
                .as_str()
            {
                "remove" => TrackerAction::Remove { urls },
                "edit" => TrackerAction::Edit {
                    old_url: payload
                        .get("old_url")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    new_url: payload
                        .get("new_url")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                },
                _ => TrackerAction::Add { urls },
            };
            dl.manage_trackers(hash, &action).await?;
            Ok(json!({ "ok": true }))
        }
        "trackers-replace" => {
            let find = payload
                .get("find")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let replace = payload
                .get("replace")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let res = dl
                .replace_trackers(&extract_hashes(&payload), find, replace)
                .await?;
            Ok(json!({
                "ok": true,
                "matched_tasks": res.matched_tasks,
                "updated_trackers": res.updated_trackers,
                "updated_tracks": res.updated_trackers,
                "skipped_tasks": res.skipped_tasks,
            }))
        }
        other => Err(HexError::Unsupported(format!(
            "unsupported downloader endpoint: {other}"
        ))),
    }
}
