//! Pure-Rust `vfs.v1` Unix Domain Socket HTTP/1.1 plugin server SDK for Hexgate-merged Lux.
//!
//! Speaks the exact wire protocol consumed by `hexgate-server/src/pluginhost/{client,adapters,manager}.rs`:
//! - CLI flags: `-socket <path>`, `-state-dir <path>`, `-watch-stdin`, `-allow-standalone`
//! - Handshake guard: `HEXGATE_PLUGIN_MAGIC=hexgate.vfs.v1`
//! - System endpoints: `/v1/health`, `/v1/manifest`, `/v1/form-options`, `/v1/ui-assets/{*path}`
//! - Plugin endpoints: `/v1/auth/{flow}/start`, `/v1/auth/{flow}/status`, `/v1/actions/{action}`
//! - Instance endpoints: `PUT/DELETE /v1/instances/{id}`, `/test`, `/actions/{action}`
//! - Domain endpoints: Storage VFS (`list`, `stat-path`, `stat-id`, `mkdir`, `move`, `copy`,
//!   `rename`, `delete`, `search`, `space`, `stream/resolve`, `export-tree`, `upload`),
//!   Resource Source (`source/{search,feed,detail,payload,diagnose}`), and
//!   Downloader (`downloader/{status,limits,submit,get,list,<action>}`).

pub mod types;

#[cfg(feature = "sources")]
pub mod sources_ext;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use futures_util::StreamExt as _;
use hexgate_core::config::PluginInstanceConfig;
use hexgate_core::{HexError, Result, StorageDriver, VfsFile};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use uuid::Uuid;

pub use types::*;

/// Unified UDS HTTP protocol identifier shared across Lux and Hexgate plugins.
pub const LUX_UDS_PROTOCOL: &str = "lux-uds.v1";
/// Wire protocol version.
pub const VFS_API_VERSION: &str = "vfs.v1";
/// Environment variable injected by Hexgate's supervisor.
pub const PLUGIN_MAGIC_ENV: &str = "HEXGATE_PLUGIN_MAGIC";
/// Expected magic value for [`PLUGIN_MAGIC_ENV`].
pub const PLUGIN_MAGIC_VALUE: &str = "hexgate.vfs.v1";
/// Unified handshake environment variable injected by Lux/Hexgate supervisors.
pub const LUX_PLUGIN_MAGIC_ENV: &str = "LUX_PLUGIN_MAGIC";
/// Expected magic value for [`LUX_PLUGIN_MAGIC_ENV`].
pub const LUX_PLUGIN_MAGIC_VALUE: &str = "lux.uds.v1";
/// Edition tag declared by all Hexgate `vfs.v1` plugins.
pub const HEXGATE_EDITION_TAG: &str = "lux-hexgate";

/// Returns the catalog release version declared for `plugin_id` in `hexgate/plugins.json`,
/// falling back to `CARGO_PKG_VERSION` if the plugin ID is absent from the embedded catalog.
pub fn catalog_plugin_version(plugin_id: &str) -> &'static str {
    static VERSIONS: std::sync::OnceLock<HashMap<String, String>> = std::sync::OnceLock::new();
    let map = VERSIONS.get_or_init(|| {
        const RAW_CATALOG: &str = include_str!("../../plugins.json");
        let Ok(entries) = serde_json::from_str::<Vec<Value>>(RAW_CATALOG) else {
            return HashMap::new();
        };
        entries
            .into_iter()
            .filter_map(|entry| {
                let id = entry.get("id")?.as_str()?.trim().to_ascii_lowercase();
                let ver = entry.get("version")?.as_str()?.trim().to_owned();
                if id.is_empty() || ver.is_empty() {
                    None
                } else {
                    Some((id, ver))
                }
            })
            .collect()
    });
    let key = plugin_id.trim().to_ascii_lowercase();
    map.get(&key)
        .map(String::as_str)
        .unwrap_or(env!("CARGO_PKG_VERSION"))
}

/// Parsed command-line options for a `vfs.v1` plugin process.
#[derive(Debug, Clone)]
pub struct PluginCliArgs {
    pub socket_path: PathBuf,
    pub state_dir: PathBuf,
    pub watch_stdin: bool,
    pub allow_standalone: bool,
}

impl PluginCliArgs {
    /// Parse process CLI flags (`-socket`, `-state-dir`, `-watch-stdin`, `-allow-standalone`).
    pub fn parse_from<I, S>(args: I) -> std::result::Result<Self, String>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut iter = args.into_iter().map(Into::into).peekable();
        let _program = iter.next();

        let mut socket_path: Option<PathBuf> = None;
        let mut state_dir: Option<PathBuf> = None;
        let mut watch_stdin = false;
        let mut allow_standalone = false;

        while let Some(arg) = iter.next() {
            let trimmed = arg.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(val) = trimmed
                .strip_prefix("-socket=")
                .or_else(|| trimmed.strip_prefix("--socket="))
            {
                socket_path = Some(PathBuf::from(val));
            } else if trimmed == "-socket" || trimmed == "--socket" {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for -socket".to_owned())?;
                socket_path = Some(PathBuf::from(val));
            } else if let Some(val) = trimmed
                .strip_prefix("-state-dir=")
                .or_else(|| trimmed.strip_prefix("--state-dir="))
            {
                state_dir = Some(PathBuf::from(val));
            } else if trimmed == "-state-dir" || trimmed == "--state-dir" {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for -state-dir".to_owned())?;
                state_dir = Some(PathBuf::from(val));
            } else if trimmed == "-watch-stdin" || trimmed == "--watch-stdin" {
                watch_stdin = true;
            } else if let Some(val) = trimmed
                .strip_prefix("-watch-stdin=")
                .or_else(|| trimmed.strip_prefix("--watch-stdin="))
            {
                watch_stdin = matches!(val.to_ascii_lowercase().as_str(), "1" | "true" | "yes");
            } else if trimmed == "-allow-standalone" || trimmed == "--allow-standalone" {
                allow_standalone = true;
            } else if let Some(val) = trimmed
                .strip_prefix("-allow-standalone=")
                .or_else(|| trimmed.strip_prefix("--allow-standalone="))
            {
                allow_standalone =
                    matches!(val.to_ascii_lowercase().as_str(), "1" | "true" | "yes");
            } else if trimmed == "-h" || trimmed == "--help" {
                return Err(
                    "usage: <plugin-bin> -socket <unix-sock> [-state-dir <dir>] [-watch-stdin] [-allow-standalone]"
                        .to_owned(),
                );
            }
        }

        let socket_path = socket_path
            .filter(|p| !p.as_os_str().is_empty())
            .ok_or_else(|| "-socket <path> is required".to_owned())?;
        let state_dir = state_dir
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| {
                socket_path
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| PathBuf::from("."))
            });

        Ok(Self {
            socket_path,
            state_dir,
            watch_stdin,
            allow_standalone,
        })
    }
}

/// Validates `HEXGATE_PLUGIN_MAGIC=hexgate.vfs.v1` or `LUX_PLUGIN_MAGIC=lux.uds.v1` unless
/// `-allow-standalone` is set.
pub fn validate_magic_env(allow_standalone: bool) -> std::result::Result<(), String> {
    if allow_standalone {
        return Ok(());
    }
    let hex_ok = std::env::var(PLUGIN_MAGIC_ENV)
        .map(|val| val.trim() == PLUGIN_MAGIC_VALUE)
        .unwrap_or(false);
    let lux_ok = std::env::var(LUX_PLUGIN_MAGIC_ENV)
        .map(|val| val.trim() == LUX_PLUGIN_MAGIC_VALUE)
        .unwrap_or(false);
    if hex_ok || lux_ok {
        return Ok(());
    }
    Err(format!(
        "refusing to run outside supervisor ({PLUGIN_MAGIC_ENV}={PLUGIN_MAGIC_VALUE} or {LUX_PLUGIN_MAGIC_ENV}={LUX_PLUGIN_MAGIC_VALUE} required); pass -allow-standalone for manual debugging"
    ))
}

/// Parses a `PUT /v1/instances/{id}` JSON payload into a [`PluginInstanceConfig`].
pub fn parse_instance_config(
    id: &str,
    plugin_id: &str,
    raw: Value,
) -> Result<PluginInstanceConfig> {
    let mut cfg: PluginInstanceConfig = serde_json::from_value(raw)
        .map_err(|e| HexError::InvalidInput(format!("invalid instance config JSON: {e}")))?;
    if cfg.id.trim().is_empty() {
        cfg.id = id.to_owned();
    }
    if cfg.plugin_type.trim().is_empty() {
        cfg.plugin_type = plugin_id.to_owned();
    }
    Ok(cfg)
}

/// Helper to read a string field from `PluginInstanceConfig::extra` (falling back to unknown_fields).
pub fn extra_str(inst: &PluginInstanceConfig, key: &str) -> String {
    inst.extra
        .get(key)
        .or_else(|| inst.unknown_fields.get(key))
        .and_then(|v| match v {
            serde_yaml_ng::Value::String(s) => Some(s.trim().to_owned()),
            serde_yaml_ng::Value::Number(n) => Some(n.to_string()),
            serde_yaml_ng::Value::Bool(b) => Some(b.to_string()),
            _ => None,
        })
        .unwrap_or_default()
}

/// Helper to read a comma/newline separated string list from `PluginInstanceConfig::extra`.
pub fn extra_vec_str(inst: &PluginInstanceConfig, key: &str) -> Vec<String> {
    let Some(val) = inst.extra.get(key).or_else(|| inst.unknown_fields.get(key)) else {
        return Vec::new();
    };
    match val {
        serde_yaml_ng::Value::Sequence(seq) => seq
            .iter()
            .filter_map(|item| item.as_str().map(str::trim).filter(|s| !s.is_empty()))
            .map(str::to_owned)
            .collect(),
        serde_yaml_ng::Value::String(s) => s
            .split([',', '\n', ';', '，'])
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

/// Helper to read a boolean field from `PluginInstanceConfig::extra`.
pub fn extra_bool(inst: &PluginInstanceConfig, key: &str, default: bool) -> bool {
    let Some(val) = inst.extra.get(key).or_else(|| inst.unknown_fields.get(key)) else {
        return default;
    };
    match val {
        serde_yaml_ng::Value::Bool(b) => *b,
        serde_yaml_ng::Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => true,
            "false" | "0" | "no" | "off" => false,
            _ => default,
        },
        serde_yaml_ng::Value::Number(n) => n.as_i64().map(|v| v != 0).unwrap_or(default),
        _ => default,
    }
}

/// Helper to read a u64 field from `PluginInstanceConfig::extra`.
pub fn extra_u64(inst: &PluginInstanceConfig, key: &str, default: u64) -> u64 {
    let Some(val) = inst.extra.get(key).or_else(|| inst.unknown_fields.get(key)) else {
        return default;
    };
    match val {
        serde_yaml_ng::Value::Number(n) => n.as_u64().unwrap_or(default),
        serde_yaml_ng::Value::String(s) => s.trim().parse::<u64>().unwrap_or(default),
        _ => default,
    }
}

/// Resolves the effective proxy URL injected by Hexgate into instance JSON (`extra.proxy_url`).
pub fn effective_proxy_from_instance(inst: &PluginInstanceConfig) -> Option<String> {
    let raw = {
        let p1 = extra_str(inst, "proxy_url");
        if !p1.is_empty() {
            p1
        } else {
            extra_str(inst, "proxy")
        }
    };
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || matches!(
            trimmed.to_ascii_lowercase().as_str(),
            "direct" | "none" | "off" | "false"
        )
    {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

/// Converts a [`VfsFile`] to the wire [`PluginEntry`].
pub fn vfs_file_to_plugin_entry(file: VfsFile) -> PluginEntry {
    let entry_ref = if !file.pick_code.is_empty() {
        file.pick_code
    } else if !file.id.is_empty() {
        file.id.clone()
    } else {
        file.path.clone()
    };
    PluginEntry {
        id: file.id,
        parent_id: file.parent_id,
        name: file.name,
        path: file.path,
        size: file.size,
        is_dir: file.is_dir,
        mod_time: file.modified_at.map(|dt| dt.timestamp()).unwrap_or(0),
        create_time: 0,
        hash: file.sha1,
        entry_ref,
        thumb_url: file.thumb_url,
    }
}

/// Error helper when a requested instance is not yet registered with this plugin process.
/// Exact message `"instance not configured: ..."` triggers automatic re-upsert in Hexgate's host.
pub fn instance_not_configured(id: &str) -> HexError {
    HexError::NotFound(format!("instance not configured: {id}"))
}

/// Core trait implemented by every Hexgate `vfs.v1` plugin server.
#[async_trait]
pub trait PluginBackend: Send + Sync + 'static {
    fn plugin_id(&self) -> &str;
    fn manifest(&self) -> Value;
    fn instance_count(&self) -> usize;

    async fn upsert_instance(&self, id: &str, cfg_json: Value) -> Result<()>;
    async fn delete_instance(&self, id: &str) -> Result<()>;
    async fn test_instance(&self, id: &str) -> Result<()>;

    async fn form_options(&self, _req: Value) -> Result<Value> {
        Err(HexError::Unsupported("form-options not implemented".into()))
    }

    async fn ui_asset(&self, _path: &str) -> Result<(Vec<u8>, &'static str)> {
        Err(HexError::NotFound("ui asset not found".into()))
    }

    async fn start_auth_flow(&self, flow: &str, _params: Value) -> Result<Value> {
        Err(HexError::Unsupported(format!(
            "auth flow not supported: {flow}"
        )))
    }

    async fn poll_auth_flow(&self, flow: &str, _session_id: &str) -> Result<Value> {
        Err(HexError::Unsupported(format!(
            "auth flow not supported: {flow}"
        )))
    }

    async fn execute_plugin_action(&self, action: &str, _params: Value) -> Result<Value> {
        Err(HexError::Unsupported(format!(
            "plugin action not supported: {action}"
        )))
    }

    async fn execute_instance_action(
        &self,
        _id: &str,
        action: &str,
        _params: Value,
    ) -> Result<Value> {
        Err(HexError::Unsupported(format!(
            "instance action not supported: {action}"
        )))
    }

    /// Optional Storage VFS backend (implemented by storage driver plugins).
    fn as_storage(&self) -> Option<&dyn StoragePluginBackend> {
        None
    }

    /// Optional Resource Source backend (implemented by source plugins).
    #[cfg(feature = "sources")]
    fn as_source(&self) -> Option<&dyn sources_ext::SourcePluginBackend> {
        None
    }

    /// Optional Downloader backend (implemented by downloader plugins).
    #[cfg(feature = "sources")]
    fn as_downloader(&self) -> Option<&dyn sources_ext::DownloaderPluginBackend> {
        None
    }
}

/// Optional storage-specific lookup trait exposing a [`StorageDriver`] + stream preferences per instance.
#[async_trait]
pub trait StoragePluginBackend: Send + Sync {
    async fn get_storage_instance(&self, id: &str) -> Result<StorageInstanceHandle>;
}

/// Resolved storage instance handle returned by [`StoragePluginBackend::get_storage_instance`].
pub struct StorageInstanceHandle {
    pub driver: Arc<dyn StorageDriver>,
    pub stream_mode: String,
    pub insecure_tls: bool,
}

#[derive(Clone)]
struct ServerState {
    backend: Arc<dyn PluginBackend>,
    boot_id: String,
    state_dir: PathBuf,
    shutdown: Arc<tokio::sync::Notify>,
}

fn hex_error_to_response(err: HexError) -> Response {
    let (status, code) = match &err {
        HexError::InvalidInput(_) => (StatusCode::BAD_REQUEST, "bad_request"),
        HexError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
        HexError::Auth(_) => (StatusCode::UNAUTHORIZED, "unauthorized"),
        HexError::RiskBlocked(_) => (StatusCode::FORBIDDEN, "risk_blocked"),
        HexError::RateLimited(_) => (StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
        HexError::Unsupported(_) => (StatusCode::NOT_IMPLEMENTED, "unsupported"),
        HexError::Network(msg) if msg.to_ascii_lowercase().contains("timeout") => {
            (StatusCode::GATEWAY_TIMEOUT, "timeout")
        }
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
    };
    (
        status,
        Json(json!({
            "error": {
                "code": code,
                "message": err.to_string(),
            }
        })),
    )
        .into_response()
}

fn unwrap_params(body: Value) -> Value {
    match body.get("params") {
        Some(inner) if inner.is_object() => inner.clone(),
        Some(Value::Null) => json!({}),
        Some(other) => other.clone(),
        None => {
            if body.is_object() {
                body
            } else {
                json!({})
            }
        }
    }
}

/// Builds the full `vfs.v1` / `lux-uds.v1` Axum router for any [`PluginBackend`].
pub fn build_router(backend: Arc<dyn PluginBackend>, state_dir: PathBuf) -> Router {
    build_router_with_shutdown(backend, state_dir, Arc::new(tokio::sync::Notify::new()))
}

fn build_router_with_shutdown(
    backend: Arc<dyn PluginBackend>,
    state_dir: PathBuf,
    shutdown: Arc<tokio::sync::Notify>,
) -> Router {
    let state = ServerState {
        backend,
        boot_id: Uuid::new_v4().to_string(),
        state_dir,
        shutdown,
    };

    let router = Router::new()
        // System & unified lux-uds.v1 lifecycle endpoints
        .route("/v1/health", get(handle_health))
        .route("/v1/manifest", get(handle_manifest))
        .route("/v1/lifecycle/hello", post(handle_lifecycle_hello))
        .route("/v1/lifecycle/shutdown", post(handle_lifecycle_shutdown))
        .route("/v1/form-options", post(handle_form_options))
        .route("/v1/ui-assets/{*asset}", get(handle_ui_asset))
        .route("/v1/auth/{flow}/start", post(handle_auth_start))
        .route("/v1/auth/{flow}/status", get(handle_auth_status))
        .route("/v1/actions/{action}", post(handle_plugin_action))
        // Instance lifecycle endpoints
        .route(
            "/v1/instances/{id}",
            put(handle_upsert_instance).delete(handle_delete_instance),
        )
        .route("/v1/instances/{id}/test", post(handle_test_instance))
        .route(
            "/v1/instances/{id}/actions/{action}",
            post(handle_instance_action),
        )
        // Storage VFS endpoints
        .route("/v1/instances/{id}/list", post(handle_vfs_list))
        .route("/v1/instances/{id}/stat-path", post(handle_vfs_stat_path))
        .route("/v1/instances/{id}/stat-id", post(handle_vfs_stat_id))
        .route("/v1/instances/{id}/mkdir", post(handle_vfs_mkdir))
        .route("/v1/instances/{id}/move", post(handle_vfs_move))
        .route("/v1/instances/{id}/copy", post(handle_vfs_copy))
        .route("/v1/instances/{id}/rename", post(handle_vfs_rename))
        .route("/v1/instances/{id}/delete", post(handle_vfs_delete))
        .route("/v1/instances/{id}/search", post(handle_vfs_search))
        .route("/v1/instances/{id}/space", get(handle_vfs_space))
        .route(
            "/v1/instances/{id}/stream/resolve",
            post(handle_vfs_stream_resolve),
        )
        .route(
            "/v1/instances/{id}/export-tree",
            post(handle_vfs_export_tree),
        )
        .route(
            "/v1/instances/{id}/upload",
            put(handle_vfs_upload).layer(DefaultBodyLimit::disable()),
        );

    #[cfg(feature = "sources")]
    let router = router
        .route(
            "/v1/instances/{id}/source/search",
            post(handle_source_search),
        )
        .route("/v1/instances/{id}/source/feed", post(handle_source_feed))
        .route(
            "/v1/instances/{id}/source/detail",
            post(handle_source_detail),
        )
        .route(
            "/v1/instances/{id}/source/payload",
            post(handle_source_payload),
        )
        .route(
            "/v1/instances/{id}/source/diagnose",
            post(handle_source_diagnose),
        )
        .route(
            "/v1/instances/{id}/downloader/status",
            get(handle_downloader_status),
        )
        .route(
            "/v1/instances/{id}/downloader/limits",
            get(handle_downloader_limits_get).post(handle_downloader_limits_set),
        )
        .route(
            "/v1/instances/{id}/downloader/submit",
            post(handle_downloader_submit),
        )
        .route(
            "/v1/instances/{id}/downloader/get",
            post(handle_downloader_get),
        )
        .route(
            "/v1/instances/{id}/downloader/list",
            post(handle_downloader_list),
        )
        .route(
            "/v1/instances/{id}/downloader/{endpoint}",
            post(handle_downloader_action),
        );

    router.with_state(state)
}

/// Entrypoint helper for `main()` in every standalone `vfs.v1` plugin binary.
pub async fn run_plugin_cli<F>(build_backend: F) -> std::result::Result<(), String>
where
    F: FnOnce(PathBuf) -> Arc<dyn PluginBackend>,
{
    let args = PluginCliArgs::parse_from(std::env::args())?;
    validate_magic_env(args.allow_standalone)?;

    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .try_init();

    std::fs::create_dir_all(&args.state_dir)
        .map_err(|e| format!("create state dir {}: {e}", args.state_dir.display()))?;

    let backend = build_backend(args.state_dir.clone());
    serve_uds(
        backend,
        &args.socket_path,
        &args.state_dir,
        args.watch_stdin,
    )
    .await
}

/// Binds a Unix Domain Socket at `socket_path` and serves `vfs.v1` until SIGINT/SIGTERM or stdin EOF.
#[cfg(unix)]
pub async fn serve_uds(
    backend: Arc<dyn PluginBackend>,
    socket_path: &Path,
    state_dir: &Path,
    watch_stdin: bool,
) -> std::result::Result<(), String> {
    if let Some(parent) = socket_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("create socket parent {}: {e}", parent.display()))?;
    }
    if socket_path.exists() {
        let _ = std::fs::remove_file(socket_path);
    }

    let listener = tokio::net::UnixListener::bind(socket_path)
        .map_err(|e| format!("bind UDS {}: {e}", socket_path.display()))?;

    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(0o600));
    }

    let shutdown_notify = Arc::new(tokio::sync::Notify::new());
    let router = build_router_with_shutdown(
        backend,
        state_dir.to_path_buf(),
        Arc::clone(&shutdown_notify),
    );
    let shutdown = shutdown_signal(watch_stdin, shutdown_notify);
    let serve_result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await;

    let _ = std::fs::remove_file(socket_path);
    serve_result.map_err(|e| format!("UDS server error: {e}"))
}

#[cfg(unix)]
async fn shutdown_signal(watch_stdin: bool, notify: Arc<tokio::sync::Notify>) {
    let stdin_eof = async move {
        if !watch_stdin {
            std::future::pending::<()>().await;
            return;
        }
        let mut stdin = tokio::io::stdin();
        let mut buf = [0u8; 64];
        loop {
            match stdin.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
    };

    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    let sigterm = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                let _ = sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };

    tokio::select! {
        _ = notify.notified() => {}
        _ = stdin_eof => {}
        _ = ctrl_c => {}
        _ = sigterm => {}
    }
}

// ============================================================================
// Route Handlers
// ============================================================================

async fn handle_health(State(st): State<ServerState>) -> Json<PluginHealth> {
    Json(PluginHealth {
        status: "ok".to_owned(),
        protocol: LUX_UDS_PROTOCOL.to_owned(),
        plugin_id: st.backend.plugin_id().to_owned(),
        api_version: VFS_API_VERSION.to_owned(),
        boot_id: st.boot_id.clone(),
        instances: st.backend.instance_count(),
    })
}

async fn handle_lifecycle_hello(State(st): State<ServerState>) -> Json<Value> {
    let manifest = st.backend.manifest();
    Json(json!({
        "result": {
            "id": st.backend.plugin_id(),
            "protocol": LUX_UDS_PROTOCOL,
            "apiVersion": VFS_API_VERSION,
            "bootId": st.boot_id,
            "manifest": manifest,
        }
    }))
}

async fn handle_lifecycle_shutdown(State(st): State<ServerState>) -> Json<Value> {
    st.shutdown.notify_waiters();
    Json(json!({
        "result": {
            "accepted": true
        }
    }))
}

async fn handle_manifest(State(st): State<ServerState>) -> Json<Value> {
    let mut manifest = st.backend.manifest();
    if let Some(obj) = manifest.as_object_mut() {
        obj.entry("id")
            .or_insert_with(|| json!(st.backend.plugin_id()));
        obj.entry("api_version")
            .or_insert_with(|| json!(VFS_API_VERSION));
        obj.entry("compatibleEditions")
            .or_insert_with(|| json!([HEXGATE_EDITION_TAG]));
    }
    Json(manifest)
}

async fn handle_form_options(State(st): State<ServerState>, Json(req): Json<Value>) -> Response {
    match st.backend.form_options(req).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_ui_asset(
    State(st): State<ServerState>,
    AxumPath(asset): AxumPath<String>,
) -> Response {
    match st.backend.ui_asset(&asset).await {
        Ok((bytes, content_type)) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, content_type)],
            bytes,
        )
            .into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_auth_start(
    State(st): State<ServerState>,
    AxumPath(flow): AxumPath<String>,
    Json(body): Json<Value>,
) -> Response {
    match st.backend.start_auth_flow(&flow, unwrap_params(body)).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[derive(Deserialize)]
struct AuthStatusQuery {
    #[serde(default)]
    session_id: String,
}

async fn handle_auth_status(
    State(st): State<ServerState>,
    AxumPath(flow): AxumPath<String>,
    Query(q): Query<AuthStatusQuery>,
) -> Response {
    match st.backend.poll_auth_flow(&flow, q.session_id.trim()).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_plugin_action(
    State(st): State<ServerState>,
    AxumPath(action): AxumPath<String>,
    Json(body): Json<Value>,
) -> Response {
    match st
        .backend
        .execute_plugin_action(&action, unwrap_params(body))
        .await
    {
        Ok(v) => Json(v).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_upsert_instance(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(cfg): Json<Value>,
) -> Response {
    match st.backend.upsert_instance(&id, cfg).await {
        Ok(()) => Json(json!({ "ok": true, "instance_id": id })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_delete_instance(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match st.backend.delete_instance(&id).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_test_instance(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match st.backend.test_instance(&id).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_instance_action(
    State(st): State<ServerState>,
    AxumPath((id, action)): AxumPath<(String, String)>,
    Json(body): Json<Value>,
) -> Response {
    match st
        .backend
        .execute_instance_action(&id, &action, unwrap_params(body))
        .await
    {
        Ok(v) => Json(v).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

// ============================================================================
// Storage VFS Route Handlers
// ============================================================================

async fn require_storage(
    st: &ServerState,
    id: &str,
) -> std::result::Result<StorageInstanceHandle, Response> {
    let Some(storage) = st.backend.as_storage() else {
        return Err(hex_error_to_response(HexError::Unsupported(
            "storage VFS endpoints are not supported by this plugin".into(),
        )));
    };
    storage
        .get_storage_instance(id)
        .await
        .map_err(hex_error_to_response)
}

#[derive(Deserialize)]
struct DirRefBody {
    #[serde(default)]
    dir_ref: String,
}

async fn handle_vfs_list(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<DirRefBody>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    let dir_ref = if req.dir_ref.trim().is_empty() {
        "/"
    } else {
        req.dir_ref.trim()
    };
    match handle.driver.list_dir(dir_ref).await {
        Ok(entries) => {
            let mapped: Vec<PluginEntry> =
                entries.into_iter().map(vfs_file_to_plugin_entry).collect();
            Json(json!({ "entries": mapped })).into_response()
        }
        Err(e) => hex_error_to_response(e),
    }
}

#[derive(Deserialize)]
struct PathBody {
    #[serde(default)]
    path: String,
}

async fn handle_vfs_stat_path(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<PathBody>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    let path = if req.path.trim().is_empty() {
        "/"
    } else {
        req.path.trim()
    };
    match handle.driver.get_dir_by_path(path).await {
        Ok(file) => Json(json!({ "entry": vfs_file_to_plugin_entry(file) })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_vfs_stat_id(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<DirRefBody>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    let dir_ref = req.dir_ref.trim();
    if dir_ref.is_empty() {
        return hex_error_to_response(HexError::InvalidInput("dir_ref is required".into()));
    }
    if dir_ref.starts_with('/') {
        match handle.driver.get_dir_by_path(dir_ref).await {
            Ok(file) => Json(json!({ "entry": vfs_file_to_plugin_entry(file) })).into_response(),
            Err(e) => hex_error_to_response(e),
        }
    } else {
        // Fallback: synthesize a directory entry if list_dir succeeds on opaque ID
        match handle.driver.list_dir(dir_ref).await {
            Ok(_) => Json(json!({
                "entry": PluginEntry {
                    id: dir_ref.to_owned(),
                    entry_ref: dir_ref.to_owned(),
                    is_dir: true,
                    ..Default::default()
                }
            }))
            .into_response(),
            Err(e) => hex_error_to_response(e),
        }
    }
}

#[derive(Deserialize)]
struct MkdirBody {
    #[serde(default)]
    parent_ref: String,
    #[serde(default)]
    dir_name: String,
}

async fn handle_vfs_mkdir(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<MkdirBody>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    match handle.driver.mkdir(&req.parent_ref, &req.dir_name).await {
        Ok(new_id) => Json(json!({
            "entry": PluginEntry {
                id: new_id.clone(),
                parent_id: req.parent_ref,
                name: req.dir_name,
                is_dir: true,
                entry_ref: new_id,
                ..Default::default()
            }
        }))
        .into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[derive(Deserialize)]
struct MoveCopyBody {
    #[serde(default)]
    dst_dir_ref: String,
    #[serde(default)]
    refs: Vec<String>,
}

async fn handle_vfs_move(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<MoveCopyBody>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    match handle.driver.move_files(&req.dst_dir_ref, &req.refs).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_vfs_copy(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<MoveCopyBody>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    match handle.driver.copy_files(&req.dst_dir_ref, &req.refs).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[derive(Deserialize)]
struct RenameBody {
    #[serde(default, rename = "ref")]
    entry_ref: String,
    #[serde(default)]
    new_name: String,
}

async fn handle_vfs_rename(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<RenameBody>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    let mut map = HashMap::with_capacity(1);
    map.insert(req.entry_ref, req.new_name);
    match handle.driver.batch_rename(&map).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[derive(Deserialize)]
struct DeleteBody {
    #[serde(default)]
    refs: Vec<String>,
}

async fn handle_vfs_delete(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<DeleteBody>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    match handle.driver.delete_files(&req.refs).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[derive(Deserialize)]
struct SearchBody {
    #[serde(default)]
    keyword: String,
    #[serde(default)]
    dir_ref: String,
}

async fn handle_vfs_search(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<SearchBody>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    let dir_ref = if req.dir_ref.trim().is_empty() {
        "/"
    } else {
        req.dir_ref.trim()
    };
    match handle
        .driver
        .search_file_in_dir(dir_ref, req.keyword.trim())
        .await
    {
        Ok(Some(file)) => {
            Json(json!({ "entries": [vfs_file_to_plugin_entry(file)] })).into_response()
        }
        Ok(None) => Json(json!({ "entries": [] })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_vfs_space(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    match handle.driver.space_info().await {
        Ok(sp) => Json(PluginSpaceInfo {
            total_size: sp.total_bytes as i64,
            used_size: sp.used_bytes as i64,
        })
        .into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

async fn handle_vfs_stream_resolve(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<PluginStreamRequest>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    let pick_code = if !req.pick_code.trim().is_empty() {
        req.pick_code.trim()
    } else {
        req.entry_ref.trim()
    };
    match handle
        .driver
        .resolve_download(pick_code, req.user_agent.trim())
        .await
    {
        Ok(info) => {
            let needs_proxy = info.requires_proxy_for_client_ua(&req.user_agent);
            let mode = match handle.stream_mode.trim().to_ascii_lowercase().as_str() {
                "proxy" => "proxy",
                "redirect" if !needs_proxy => "redirect",
                "redirect" => "proxy",
                _ => {
                    if needs_proxy {
                        "proxy"
                    } else {
                        "redirect"
                    }
                }
            };
            let header = info
                .headers
                .into_iter()
                .map(|(k, v)| (k, vec![v]))
                .collect();
            Json(PluginStreamResolution {
                url: info.url,
                file_name: info.file_name,
                file_size: info.file_size,
                entry_ref: if !info.pick_code.is_empty() {
                    info.pick_code
                } else {
                    pick_code.to_owned()
                },
                header,
                mode: mode.to_owned(),
                insecure_tls: handle.insecure_tls,
                cache_ttl_sec: 0,
                lease_id: String::new(),
                account: handle.driver.account_name().to_owned(),
                driver_type: handle.driver.kind().as_str().to_owned(),
                cache_hit: false,
                trace: String::new(),
                disabled_instances: Vec::new(),
            })
            .into_response()
        }
        Err(e) => hex_error_to_response(e),
    }
}

#[derive(Deserialize)]
struct ExportTreeBody {
    #[serde(default)]
    dir_ref: String,
    #[serde(default)]
    root_path: String,
    #[serde(default)]
    #[allow(dead_code)]
    timeout_ms: i64,
}

async fn handle_vfs_export_tree(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<ExportTreeBody>,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    let dir_ref = if req.dir_ref.trim().is_empty() {
        "/"
    } else {
        req.dir_ref.trim()
    };
    let root_path = if req.root_path.trim().is_empty() {
        "/"
    } else {
        req.root_path.trim()
    };
    match handle.driver.list_flat_tree(dir_ref, root_path, None).await {
        Ok(files) => {
            let mut out = String::with_capacity(files.len() * 160);
            for file in files {
                let entry = vfs_file_to_plugin_entry(file);
                if let Ok(line) = serde_json::to_string(&json!({ "entry": entry })) {
                    out.push_str(&line);
                    out.push('\n');
                }
            }
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
                out,
            )
                .into_response()
        }
        Err(e) => hex_error_to_response(e),
    }
}

#[derive(Deserialize)]
struct UploadQuery {
    #[serde(default)]
    dir_ref: String,
    #[serde(default)]
    file_name: String,
    #[serde(default)]
    #[allow(dead_code)]
    file_size: u64,
}

async fn handle_vfs_upload(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<UploadQuery>,
    body: Body,
) -> Response {
    let handle = match require_storage(&st, &id).await {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    if q.file_name.trim().is_empty() {
        return hex_error_to_response(HexError::InvalidInput("file_name is required".into()));
    }

    let upload_dir = st.state_dir.join(".uploads");
    if let Err(e) = tokio::fs::create_dir_all(&upload_dir).await {
        return hex_error_to_response(HexError::Other(format!("create upload temp dir: {e}")));
    }
    let tmp_path = upload_dir.join(format!("upload-{}.bin", Uuid::new_v4().simple()));
    let mut file = match tokio::fs::File::create(&tmp_path).await {
        Ok(f) => f,
        Err(e) => {
            return hex_error_to_response(HexError::Other(format!("create upload temp file: {e}")));
        }
    };

    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(bytes) => {
                if let Err(e) = file.write_all(&bytes).await {
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return hex_error_to_response(HexError::Other(format!(
                        "write upload chunk: {e}"
                    )));
                }
            }
            Err(e) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return hex_error_to_response(HexError::Network(format!(
                    "read upload stream: {e}"
                )));
            }
        }
    }
    if let Err(e) = file.flush().await {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return hex_error_to_response(HexError::Other(format!("flush upload file: {e}")));
    }
    drop(file);

    let res = handle
        .driver
        .upload_file(&tmp_path, q.dir_ref.trim(), q.file_name.trim())
        .await;
    let _ = tokio::fs::remove_file(&tmp_path).await;

    match res {
        Ok(outcome) => Json(json!({
            "ok": true,
            "rapid": outcome.rapid,
            "file_name": outcome.file_name,
            "file_size": outcome.file_size,
            "sha1": outcome.sha1,
            "pick_code": outcome.pick_code,
        }))
        .into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

// ============================================================================
// Source & Downloader Route Handlers (feature = "sources")
// ============================================================================

#[cfg(feature = "sources")]
async fn handle_source_search(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<sources_ext::PluginSourceSearchRequest>,
) -> Response {
    let Some(src) = st.backend.as_source() else {
        return hex_error_to_response(HexError::Unsupported(
            "source endpoints are not supported by this plugin".into(),
        ));
    };
    match src.source_search(&id, req).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_source_feed(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<sources_ext::PluginSourceFeedRequest>,
) -> Response {
    let Some(src) = st.backend.as_source() else {
        return hex_error_to_response(HexError::Unsupported(
            "source endpoints are not supported by this plugin".into(),
        ));
    };
    match src.source_feed(&id, req).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_source_detail(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<sources_ext::PluginSourceDetailRequest>,
) -> Response {
    let Some(src) = st.backend.as_source() else {
        return hex_error_to_response(HexError::Unsupported(
            "source endpoints are not supported by this plugin".into(),
        ));
    };
    match src.source_detail(&id, req).await {
        Ok(item) => Json(json!({ "item": item })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_source_payload(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<sources_ext::PluginSourcePayloadRequest>,
) -> Response {
    let Some(src) = st.backend.as_source() else {
        return hex_error_to_response(HexError::Unsupported(
            "source endpoints are not supported by this plugin".into(),
        ));
    };
    match src.source_payload(&id, req).await {
        Ok(payload) => Json(payload).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_source_diagnose(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let Some(src) = st.backend.as_source() else {
        return hex_error_to_response(HexError::Unsupported(
            "source endpoints are not supported by this plugin".into(),
        ));
    };
    match src.source_diagnose(&id).await {
        Ok(diag) => Json(diag).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_downloader_status(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let Some(dl) = st.backend.as_downloader() else {
        return hex_error_to_response(HexError::Unsupported(
            "downloader endpoints are not supported by this plugin".into(),
        ));
    };
    match dl.downloader_status(&id).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_downloader_limits_get(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let Some(dl) = st.backend.as_downloader() else {
        return hex_error_to_response(HexError::Unsupported(
            "downloader endpoints are not supported by this plugin".into(),
        ));
    };
    match dl.downloader_limits_get(&id).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_downloader_limits_set(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(limits): Json<hexgate_sources::DownloaderLimits>,
) -> Response {
    let Some(dl) = st.backend.as_downloader() else {
        return hex_error_to_response(HexError::Unsupported(
            "downloader endpoints are not supported by this plugin".into(),
        ));
    };
    match dl.downloader_limits_set(&id, limits).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_downloader_submit(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<sources_ext::PluginDownloaderSubmitRequest>,
) -> Response {
    let Some(dl) = st.backend.as_downloader() else {
        return hex_error_to_response(HexError::Unsupported(
            "downloader endpoints are not supported by this plugin".into(),
        ));
    };
    match dl.downloader_submit(&id, req).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_downloader_get(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<sources_ext::PluginDownloaderGetRequest>,
) -> Response {
    let Some(dl) = st.backend.as_downloader() else {
        return hex_error_to_response(HexError::Unsupported(
            "downloader endpoints are not supported by this plugin".into(),
        ));
    };
    match dl.downloader_get(&id, req).await {
        Ok(task) => Json(json!({ "task": task })).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_downloader_list(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<sources_ext::PluginDownloaderListRequest>,
) -> Response {
    let Some(dl) = st.backend.as_downloader() else {
        return hex_error_to_response(HexError::Unsupported(
            "downloader endpoints are not supported by this plugin".into(),
        ));
    };
    match dl.downloader_list(&id, req).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(feature = "sources")]
async fn handle_downloader_action(
    State(st): State<ServerState>,
    AxumPath((id, endpoint)): AxumPath<(String, String)>,
    Json(payload): Json<Value>,
) -> Response {
    let Some(dl) = st.backend.as_downloader() else {
        return hex_error_to_response(HexError::Unsupported(
            "downloader endpoints are not supported by this plugin".into(),
        ));
    };
    match dl.downloader_action(&id, &endpoint, payload).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => hex_error_to_response(e),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use dashmap::DashMap;
    use hexgate_core::{BehaviorEvent, DownloadInfo, SpaceInfo, UploadOutcome, VfsKind};

    struct MemoryDriver {
        name: String,
    }

    #[async_trait]
    impl StorageDriver for MemoryDriver {
        fn kind(&self) -> VfsKind {
            VfsKind::WebDav
        }
        fn account_name(&self) -> &str {
            &self.name
        }
        async fn get_dir_by_path(&self, path: &str) -> Result<VfsFile> {
            Ok(VfsFile {
                id: path.to_owned(),
                parent_id: "/".to_owned(),
                name: path.trim_start_matches('/').to_owned(),
                path: path.to_owned(),
                is_dir: true,
                pick_code: path.to_owned(),
                ..Default::default()
            })
        }
        async fn list_dir(&self, _dir_id: &str) -> Result<Vec<VfsFile>> {
            Ok(vec![VfsFile {
                id: "f1".into(),
                parent_id: "/".into(),
                name: "Demo.mkv".into(),
                path: "/Demo.mkv".into(),
                size: 4096,
                is_dir: false,
                pick_code: "pc_demo".into(),
                ..Default::default()
            }])
        }
        async fn list_flat_tree(
            &self,
            dir_id: &str,
            _root_path: &str,
            _file_type: Option<u8>,
        ) -> Result<Vec<VfsFile>> {
            self.list_dir(dir_id).await
        }
        async fn resolve_download(&self, pick_code: &str, _ua: &str) -> Result<DownloadInfo> {
            Ok(DownloadInfo {
                url: format!("https://cdn.example.com/{pick_code}"),
                file_name: "Demo.mkv".into(),
                file_size: 4096,
                pick_code: pick_code.to_owned(),
                headers: HashMap::new(),
            })
        }
        async fn mkdir(&self, _parent_id: &str, name: &str) -> Result<String> {
            Ok(format!("/{name}"))
        }
        async fn move_files(&self, _dst: &str, _ids: &[String]) -> Result<()> {
            Ok(())
        }
        async fn batch_rename(&self, _renames: &HashMap<String, String>) -> Result<()> {
            Ok(())
        }
        async fn delete_files(&self, _ids: &[String]) -> Result<()> {
            Ok(())
        }
        async fn upload_file(
            &self,
            local_path: &Path,
            remote_dir_id: &str,
            remote_name: &str,
        ) -> Result<UploadOutcome> {
            let meta = tokio::fs::metadata(local_path).await?;
            Ok(UploadOutcome {
                rapid: false,
                file_name: remote_name.to_owned(),
                file_size: meta.len() as i64,
                sha1: String::new(),
                remote_dir_id: remote_dir_id.to_owned(),
                pick_code: None,
            })
        }
        async fn list_changes(&self, _offset: usize, _limit: usize) -> Result<Vec<BehaviorEvent>> {
            Err(HexError::Unsupported("not supported".into()))
        }
        async fn space_info(&self) -> Result<SpaceInfo> {
            Ok(SpaceInfo {
                total_bytes: 1000,
                used_bytes: 250,
                free_bytes: 750,
            })
        }
    }

    struct DummyPlugin {
        instances: DashMap<String, Arc<dyn StorageDriver>>,
    }

    #[async_trait]
    impl StoragePluginBackend for DummyPlugin {
        async fn get_storage_instance(&self, id: &str) -> Result<StorageInstanceHandle> {
            let drv = self
                .instances
                .get(id)
                .map(|e| e.value().clone())
                .ok_or_else(|| instance_not_configured(id))?;
            Ok(StorageInstanceHandle {
                driver: drv,
                stream_mode: "auto".into(),
                insecure_tls: false,
            })
        }
    }

    #[async_trait]
    impl PluginBackend for DummyPlugin {
        fn plugin_id(&self) -> &str {
            "dummy"
        }
        fn manifest(&self) -> Value {
            json!({
                "id": "dummy",
                "category": "storage",
                "display_name": "Dummy Storage",
                "version": "0.1.0",
                "api_version": "vfs.v1",
                "compatibleEditions": ["lux-hexgate"]
            })
        }
        fn instance_count(&self) -> usize {
            self.instances.len()
        }
        async fn upsert_instance(&self, id: &str, _cfg_json: Value) -> Result<()> {
            self.instances.insert(
                id.to_owned(),
                Arc::new(MemoryDriver {
                    name: id.to_owned(),
                }),
            );
            Ok(())
        }
        async fn delete_instance(&self, id: &str) -> Result<()> {
            self.instances.remove(id);
            Ok(())
        }
        async fn test_instance(&self, id: &str) -> Result<()> {
            let _ = self.get_storage_instance(id).await?;
            Ok(())
        }
        fn as_storage(&self) -> Option<&dyn StoragePluginBackend> {
            Some(self)
        }
    }

    #[test]
    fn cli_args_parse_flags_and_defaults() {
        let parsed = PluginCliArgs::parse_from([
            "hexgate-driver-webdav",
            "-socket",
            "/tmp/plugin.sock",
            "-watch-stdin",
            "--allow-standalone",
        ])
        .expect("parse cli");
        assert_eq!(parsed.socket_path, PathBuf::from("/tmp/plugin.sock"));
        assert_eq!(parsed.state_dir, PathBuf::from("/tmp"));
        assert!(parsed.watch_stdin);
        assert!(parsed.allow_standalone);
    }

    #[tokio::test]
    async fn uds_roundtrip_health_manifest_vfs_and_upload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock_path = dir.path().join("dummy.sock");
        let backend: Arc<dyn PluginBackend> = Arc::new(DummyPlugin {
            instances: DashMap::new(),
        });

        let listener = tokio::net::UnixListener::bind(&sock_path).expect("bind uds");
        let router = build_router(backend, dir.path().to_path_buf());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let client = reqwest::Client::builder()
            .unix_socket(sock_path.clone())
            .no_proxy()
            .build()
            .expect("client");

        let health: PluginHealth = client
            .get("http://localhost/v1/health")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(health.status, "ok");
        assert_eq!(health.protocol, "lux-uds.v1");
        assert_eq!(health.plugin_id, "dummy");
        assert_eq!(health.api_version, "vfs.v1");

        let hello: Value = client
            .post("http://localhost/v1/lifecycle/hello")
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(hello["result"]["protocol"], "lux-uds.v1");
        assert_eq!(hello["result"]["id"], "dummy");

        let manifest: Value = client
            .get("http://localhost/v1/manifest")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(manifest["compatibleEditions"], json!(["lux-hexgate"]));

        // Missing instance returns 404 with "instance not configured"
        let missing = client
            .post("http://localhost/v1/instances/inst1/list")
            .json(&json!({ "dir_ref": "/" }))
            .send()
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        let missing_json: Value = missing.json().await.unwrap();
        assert_eq!(missing_json["error"]["code"], "not_found");
        assert!(
            missing_json["error"]["message"]
                .as_str()
                .unwrap()
                .contains("instance not configured")
        );

        // Upsert instance & list/space/stream/export-tree/upload
        let up = client
            .put("http://localhost/v1/instances/inst1")
            .json(&json!({ "id": "inst1", "type": "dummy", "name": "Demo" }))
            .send()
            .await
            .unwrap();
        assert_eq!(up.status(), StatusCode::OK);

        let list: Value = client
            .post("http://localhost/v1/instances/inst1/list")
            .json(&json!({ "dir_ref": "/" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list["entries"][0]["name"], "Demo.mkv");

        let ndjson = client
            .post("http://localhost/v1/instances/inst1/export-tree")
            .json(&json!({ "dir_ref": "/", "root_path": "/" }))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let first_line: Value = serde_json::from_str(ndjson.lines().next().unwrap()).unwrap();
        assert_eq!(first_line["entry"]["ref"], "pc_demo");

        let upload = client
            .put("http://localhost/v1/instances/inst1/upload?dir_ref=/&file_name=hello.txt&file_size=5")
            .body("hello")
            .send()
            .await
            .unwrap();
        assert_eq!(upload.status(), StatusCode::OK);

        server.abort();
    }

    #[test]
    fn catalog_plugin_version_reads_real_versions_from_plugins_json() {
        let hdhaven_ver = catalog_plugin_version("hdhaven");
        assert_ne!(hdhaven_ver, "0.1.0");
        assert!(!hdhaven_ver.is_empty());
        assert_eq!(
            catalog_plugin_version("HDHAVEN"),
            hdhaven_ver,
            "lookup should be case-insensitive"
        );
        assert_ne!(catalog_plugin_version("dian115"), "0.1.0");
        assert_ne!(catalog_plugin_version("webdav"), "0.1.0");
        assert_ne!(catalog_plugin_version("transmission"), "0.1.0");
        assert_eq!(
            catalog_plugin_version("nonexistent-plugin-id"),
            env!("CARGO_PKG_VERSION")
        );
    }
}
