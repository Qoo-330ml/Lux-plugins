//! Axum UI router for `org.lux.p115-void` served under `/ui` via Lux's ADR-057 proxy.

use std::{collections::HashSet, sync::Arc};

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::{get, post, put},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    DeleteLedgerRequest, DrivePreviewRequest, DriveWashCommitRequest, P115VoidService,
    PreviewItemDto, PreviewStatus, ReorganizeItemInput, ShareCommitRequest, SharePreviewRequest,
    UpdateSettingsRequest, UpdateTemplatesRequest,
    parser::MediaKind,
    render_sample_previews,
    template::{TemplateContext, render_strm_relative_path},
};

const WORKBENCH_HTML: &str = include_str!("workbench.html");

pub fn build_ui_router(service: Arc<P115VoidService>) -> Router {
    Router::new()
        .route("/", get(serve_workbench_html))
        .route("/api/bootstrap", get(api_bootstrap))
        .route("/api/drive/dirs", get(api_drive_dirs))
        .route("/api/drive/preview", post(api_drive_preview))
        .route("/api/drive/wash-commit", post(api_drive_wash_commit))
        .route("/api/shares/preview", post(api_shares_preview))
        .route("/api/preview/render", post(api_preview_render))
        .route("/api/metadata/search", post(api_metadata_search))
        .route("/api/shares/commit", post(api_shares_commit))
        .route("/api/ledger", get(api_ledger))
        .route("/api/ledger/reorganize", post(api_ledger_reorganize))
        .route("/api/ledger/delete", post(api_ledger_delete))
        .route("/api/ledger/check", post(api_ledger_check))
        .route("/api/ledger/rehost", post(api_ledger_rehost))
        .route("/api/templates", put(api_update_templates))
        .route("/api/settings", put(api_update_settings))
        .route("/api/settings/test", post(api_test_connection))
        .route("/api/cache/purge", post(api_purge_cache))
        .with_state(service)
}

async fn serve_workbench_html(headers: HeaderMap) -> Response {
    let ui_base = headers
        .get("x-lux-plugin-ui-base")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| s.starts_with('/') && !s.contains(['"', '<', '>', '\r', '\n']))
        .unwrap_or("");
    let meta_tag = format!(r#"<meta name="lux-ui-base" content="{ui_base}">"#);
    let html = WORKBENCH_HTML.replace("<!--LUX_UI_BASE_META-->", &meta_tag);
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        Html(html),
    )
        .into_response()
}

fn api_error(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({ "error": { "message": message.into() } })),
    )
        .into_response()
}

async fn api_bootstrap(State(service): State<Arc<P115VoidService>>) -> Response {
    let boot = service.bootstrap().await;
    let samples = render_sample_previews(&boot.effective_templates);
    (
        StatusCode::OK,
        Json(json!({
            "pluginId": boot.plugin_id,
            "pluginVersion": boot.plugin_version,
            "libraries": boot.libraries,
            "libraryError": boot.library_error,
            "settings": boot.settings,
            "effectiveTemplates": boot.effective_templates,
            "usingHostNaming": boot.using_host_naming,
            "hostNaming": boot.host_naming,
            "hostAccounts": boot.host_accounts,
            "hostP115Available": boot.host_p115_available,
            "hostP115Error": boot.host_p115_error,
            "stats": boot.stats,
            "samplePreviews": samples,
        })),
    )
        .into_response()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveDirsQuery {
    #[serde(default)]
    cid: Option<String>,
    #[serde(default)]
    account_name: Option<String>,
    #[serde(default)]
    offset: Option<usize>,
    #[serde(default)]
    limit: Option<usize>,
}

async fn api_drive_dirs(
    State(service): State<Arc<P115VoidService>>,
    Query(query): Query<DriveDirsQuery>,
) -> Response {
    let cid = query.cid.as_deref().unwrap_or("0");
    let offset = query.offset.unwrap_or(0);
    let limit = query.limit.unwrap_or(200);
    match service
        .browse_drive_dirs(cid, query.account_name.as_deref(), offset, limit)
        .await
    {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_drive_preview(
    State(service): State<Arc<P115VoidService>>,
    Json(req): Json<DrivePreviewRequest>,
) -> Response {
    match service.preview_drive_folders(req).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_drive_wash_commit(
    State(service): State<Arc<P115VoidService>>,
    Json(req): Json<DriveWashCommitRequest>,
) -> Response {
    match service.wash_commit_drive_folders(req).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_shares_preview(
    State(service): State<Arc<P115VoidService>>,
    Json(req): Json<SharePreviewRequest>,
) -> Response {
    match service.preview_shares(req).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RenderPreviewRequest {
    library_id: String,
    items: Vec<PreviewItemDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RenderPreviewResponse {
    items: Vec<PreviewItemDto>,
}

async fn api_preview_render(
    State(service): State<Arc<P115VoidService>>,
    Json(mut req): Json<RenderPreviewRequest>,
) -> Response {
    let (effective_templates, _, _) = service.effective_templates().await;
    let ledger = service.store().ledger_snapshot().await;
    let existing_paths: std::collections::HashMap<String, String> = ledger
        .records
        .values()
        .filter(|r| r.library_id == req.library_id)
        .map(|r| (r.relative_path.clone(), r.record_id.clone()))
        .collect();

    let mut seen_paths: HashSet<String> = HashSet::new();
    for item in &mut req.items {
        if item.status == PreviewStatus::Skipped && !item.selected {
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
        match render_strm_relative_path(&effective_templates, &ctx) {
            Ok(rel_path) => {
                item.relative_path = rel_path.clone();
                item.conflict_record_id = None;
                if let Some(existing_id) = existing_paths.get(&rel_path) {
                    item.status = PreviewStatus::Conflict;
                    item.conflict_record_id = Some(existing_id.clone());
                    item.reason = Some("与账本中已有 STRM 路径冲突（勾选覆盖可替换）".to_owned());
                } else if item.selected && !seen_paths.insert(rel_path) {
                    item.status = PreviewStatus::Conflict;
                    item.reason = Some("与本批次内其他勾选条目路径重名".to_owned());
                } else if item.use_fallback {
                    item.status = PreviewStatus::Matched;
                    item.reason = Some("已启用「待整理」兜底模板".to_owned());
                } else if item
                    .tmdb_id
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                    && (item.media_kind == MediaKind::Movie || item.episode.is_some())
                {
                    item.status = PreviewStatus::Matched;
                    item.reason = None;
                } else {
                    item.status = PreviewStatus::NeedsConfirm;
                    item.reason = Some(
                        if item.tmdb_id.as_deref().is_none_or(|s| s.trim().is_empty()) {
                            "未绑定 TMDB ID，建议点击「搜索匹配」".to_owned()
                        } else {
                            "剧集未填写集号".to_owned()
                        },
                    );
                }
            }
            Err(err) => {
                item.status = PreviewStatus::NeedsConfirm;
                item.reason = Some(err);
            }
        }
    }

    (
        StatusCode::OK,
        Json(RenderPreviewResponse { items: req.items }),
    )
        .into_response()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MetadataSearchBody {
    query: String,
    item_type: String,
    #[serde(default)]
    year: Option<i32>,
    #[serde(default)]
    limit: Option<u32>,
}

async fn api_metadata_search(
    State(service): State<Arc<P115VoidService>>,
    Json(req): Json<MetadataSearchBody>,
) -> Response {
    if req.query.trim().is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "搜索关键词不能为空");
    }
    match service
        .search_metadata(req.query, req.item_type, req.year, req.limit)
        .await
    {
        Ok(items) => (StatusCode::OK, Json(json!({ "items": items }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_GATEWAY, err),
    }
}

async fn api_shares_commit(
    State(service): State<Arc<P115VoidService>>,
    Json(req): Json<ShareCommitRequest>,
) -> Response {
    match service.commit_shares(req).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LedgerQuery {
    #[serde(default)]
    library_id: Option<String>,
    #[serde(default)]
    q: Option<String>,
}

async fn api_ledger(
    State(service): State<Arc<P115VoidService>>,
    Query(query): Query<LedgerQuery>,
) -> Response {
    let view = service
        .ledger_view(query.library_id.as_deref(), query.q.as_deref())
        .await;
    (StatusCode::OK, Json(view)).into_response()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReorganizeBody {
    items: Vec<ReorganizeItemInput>,
}

async fn api_ledger_reorganize(
    State(service): State<Arc<P115VoidService>>,
    Json(body): Json<ReorganizeBody>,
) -> Response {
    match service.reorganize_records(body.items).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_ledger_delete(
    State(service): State<Arc<P115VoidService>>,
    Json(req): Json<DeleteLedgerRequest>,
) -> Response {
    match service.delete_ledger_records(req).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CheckBatchBody {
    batch_id: String,
}

async fn api_ledger_check(
    State(service): State<Arc<P115VoidService>>,
    Json(body): Json<CheckBatchBody>,
) -> Response {
    match service.check_batch_validity(&body.batch_id).await {
        Ok(status) => (StatusCode::OK, Json(json!({ "status": status }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_GATEWAY, err),
    }
}

async fn api_ledger_rehost(
    State(service): State<Arc<P115VoidService>>,
    Json(body): Json<CheckBatchBody>,
) -> Response {
    match service.rehost_batch(&body.batch_id).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_update_templates(
    State(service): State<Arc<P115VoidService>>,
    Json(req): Json<UpdateTemplatesRequest>,
) -> Response {
    match service.update_templates(req).await {
        Ok((naming_mode, saved)) => {
            let (effective, using_host_naming, host_naming) = service.effective_templates().await;
            let samples = render_sample_previews(&effective);
            (
                StatusCode::OK,
                Json(json!({
                    "namingMode": naming_mode,
                    "templates": saved,
                    "effectiveTemplates": effective,
                    "usingHostNaming": using_host_naming,
                    "hostNaming": host_naming,
                    "samplePreviews": samples
                })),
            )
                .into_response()
        }
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_update_settings(
    State(service): State<Arc<P115VoidService>>,
    Json(req): Json<UpdateSettingsRequest>,
) -> Response {
    match service.update_settings(req).await {
        Ok(settings) => (StatusCode::OK, Json(json!({ "settings": settings }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_test_connection(State(service): State<Arc<P115VoidService>>) -> Response {
    let result = service.test_connection().await;
    (StatusCode::OK, Json(result)).into_response()
}

async fn api_purge_cache(State(service): State<Arc<P115VoidService>>) -> Response {
    match service.resolver().purge_all_temp_cache().await {
        Ok(purged) => {
            let stats = service.store().stats().await;
            (
                StatusCode::OK,
                Json(json!({ "purgedCount": purged, "stats": stats }) as Value),
            )
                .into_response()
        }
        Err(err) => api_error(StatusCode::BAD_GATEWAY, err),
    }
}
