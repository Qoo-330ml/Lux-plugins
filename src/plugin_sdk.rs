//! Unified dual-mode (`lux-uds.v1` UDS HTTP/1.1 + legacy stdio JSON-RPC) SDK for `org.lux.*`
//! plugins.
//!
//! When invoked with `--socket <path>` (or `-socket <path>`), the plugin serves the unified
//! `lux-uds.v1` HTTP/1.1 protocol over a Unix Domain Socket (`0600`) with concurrent Axum request
//! handling, graceful `/v1/lifecycle/shutdown`, and optional `--watch-stdin` orphan prevention.
//!
//! When invoked without `--socket`, callers fall back to their existing stdin/stdout JSON-RPC loop
//! so older Lux hosts and legacy integration tests continue to work without interruption.

use std::{
    future::Future,
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path as AxumPath, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use tokio::{io::AsyncReadExt as _, sync::Notify};

use crate::application::plugin_protocol::{PluginRequest, PluginResponse, PluginRpcError};

/// Unified UDS HTTP wire protocol identifier.
pub const LUX_UDS_PROTOCOL: &str = "lux-uds.v1";
/// Handshake environment variable injected by Lux's unified plugin supervisor.
pub const LUX_PLUGIN_MAGIC_ENV: &str = "LUX_PLUGIN_MAGIC";
/// Expected value for [`LUX_PLUGIN_MAGIC_ENV`].
pub const LUX_PLUGIN_MAGIC_VALUE: &str = "lux.uds.v1";
/// Alternative handshake environment variable injected by Hexgate's supervisor.
pub const HEXGATE_PLUGIN_MAGIC_ENV: &str = "HEXGATE_PLUGIN_MAGIC";
/// Expected value for [`HEXGATE_PLUGIN_MAGIC_ENV`].
pub const HEXGATE_PLUGIN_MAGIC_VALUE: &str = "hexgate.vfs.v1";
/// Environment variable carrying the per-plugin Bearer token for reverse host callbacks.
pub const LUX_HOST_CALLBACK_TOKEN_ENV: &str = "LUX_HOST_CALLBACK_TOKEN";

/// Maximum request body accepted over UDS HTTP (16 MiB).
const MAX_UDS_REQUEST_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Parsed command-line arguments when a plugin is launched in `lux-uds.v1` UDS HTTP mode.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UdsCliArgs {
    pub socket_path: PathBuf,
    pub state_dir: PathBuf,
    pub watch_stdin: bool,
    pub allow_standalone: bool,
    pub host_socket: Option<PathBuf>,
}

impl UdsCliArgs {
    /// Parses CLI arguments from [`std::env::args`]. Returns `Ok(None)` if `--socket` / `-socket`
    /// is not provided (meaning the caller should run in legacy stdio JSON-RPC mode).
    pub fn from_env() -> Result<Option<Self>, String> {
        Self::parse_from(std::env::args())
    }

    /// Parses CLI arguments from an iterator (first element is program name).
    pub fn parse_from<I, S>(args: I) -> Result<Option<Self>, String>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut iter = args.into_iter().map(Into::into);
        let _program = iter.next();

        let mut socket_path: Option<PathBuf> = None;
        let mut state_dir: Option<PathBuf> = None;
        let mut host_socket: Option<PathBuf> = None;
        let mut watch_stdin = false;
        let mut allow_standalone = false;

        while let Some(arg) = iter.next() {
            let trimmed = arg.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(val) = trimmed
                .strip_prefix("--socket=")
                .or_else(|| trimmed.strip_prefix("-socket="))
            {
                socket_path = Some(PathBuf::from(val));
            } else if trimmed == "--socket" || trimmed == "-socket" {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --socket".to_owned())?;
                socket_path = Some(PathBuf::from(val));
            } else if let Some(val) = trimmed
                .strip_prefix("--state-dir=")
                .or_else(|| trimmed.strip_prefix("-state-dir="))
            {
                state_dir = Some(PathBuf::from(val));
            } else if trimmed == "--state-dir" || trimmed == "-state-dir" {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --state-dir".to_owned())?;
                state_dir = Some(PathBuf::from(val));
            } else if let Some(val) = trimmed
                .strip_prefix("--host-socket=")
                .or_else(|| trimmed.strip_prefix("-host-socket="))
            {
                if !val.trim().is_empty() {
                    host_socket = Some(PathBuf::from(val));
                }
            } else if trimmed == "--host-socket" || trimmed == "-host-socket" {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --host-socket".to_owned())?;
                if !val.trim().is_empty() {
                    host_socket = Some(PathBuf::from(val));
                }
            } else if trimmed == "--watch-stdin" || trimmed == "-watch-stdin" {
                watch_stdin = true;
            } else if let Some(val) = trimmed
                .strip_prefix("--watch-stdin=")
                .or_else(|| trimmed.strip_prefix("-watch-stdin="))
            {
                watch_stdin = parse_bool_flag(val);
            } else if trimmed == "--allow-standalone" || trimmed == "-allow-standalone" {
                allow_standalone = true;
            } else if let Some(val) = trimmed
                .strip_prefix("--allow-standalone=")
                .or_else(|| trimmed.strip_prefix("-allow-standalone="))
            {
                allow_standalone = parse_bool_flag(val);
            }
        }

        let Some(socket_path) = socket_path.filter(|p| !p.as_os_str().is_empty()) else {
            return Ok(None);
        };
        let state_dir = state_dir
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| {
                socket_path
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| PathBuf::from("."))
            });

        Ok(Some(Self {
            socket_path,
            state_dir,
            watch_stdin,
            allow_standalone,
            host_socket,
        }))
    }
}

fn parse_bool_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// Validates that the process was launched by a Lux or Hexgate supervisor unless
/// `--allow-standalone` is explicitly passed.
pub fn validate_magic_env(allow_standalone: bool) -> Result<(), String> {
    if allow_standalone {
        return Ok(());
    }
    let lux_ok = std::env::var(LUX_PLUGIN_MAGIC_ENV)
        .map(|val| val.trim() == LUX_PLUGIN_MAGIC_VALUE)
        .unwrap_or(false);
    let hex_ok = std::env::var(HEXGATE_PLUGIN_MAGIC_ENV)
        .map(|val| val.trim() == HEXGATE_PLUGIN_MAGIC_VALUE)
        .unwrap_or(false);
    if lux_ok || hex_ok {
        return Ok(());
    }
    Err(format!(
        "refusing to run outside supervisor ({LUX_PLUGIN_MAGIC_ENV}={LUX_PLUGIN_MAGIC_VALUE} or {HEXGATE_PLUGIN_MAGIC_ENV}={HEXGATE_PLUGIN_MAGIC_VALUE} required; pass --allow-standalone for manual debugging)"
    ))
}

/// Client for reverse `host.*` callbacks over `--host-socket` authenticated by
/// `LUX_HOST_CALLBACK_TOKEN`.
#[derive(Clone)]
pub struct HostRpcClient {
    http: reqwest::Client,
    token: String,
}

impl HostRpcClient {
    /// Constructs a [`HostRpcClient`] from `--host-socket` and `LUX_HOST_CALLBACK_TOKEN`.
    #[cfg(unix)]
    pub fn from_args(args: &UdsCliArgs) -> Result<Option<Self>, String> {
        let Some(socket) = args.host_socket.as_ref() else {
            return Ok(None);
        };
        let token = std::env::var(LUX_HOST_CALLBACK_TOKEN_ENV)
            .map(|v| v.trim().to_owned())
            .unwrap_or_default();
        if token.is_empty() {
            return Err(format!(
                "{LUX_HOST_CALLBACK_TOKEN_ENV} is required when --host-socket is provided"
            ));
        }
        Self::new(socket, token).map(Some)
    }

    #[cfg(unix)]
    pub fn new(socket_path: &Path, token: impl Into<String>) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .unix_socket(socket_path.to_path_buf())
            .no_proxy()
            .build()
            .map_err(|err| format!("failed to construct host callback client: {err}"))?;
        Ok(Self {
            http,
            token: token.into(),
        })
    }

    /// Calls `POST /v1/host/{method}` with Bearer authentication and unwraps `{ "result": ... }`.
    pub async fn call(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, PluginRpcError> {
        let trimmed = method.trim();
        let url = format!("http://localhost/v1/host/{trimmed}");
        let resp = self
            .http
            .post(&url)
            .bearer_auth(&self.token)
            .json(&params)
            .timeout(timeout)
            .send()
            .await
            .map_err(|err| PluginRpcError {
                code: "HOST_CALLBACK_TRANSPORT".to_owned(),
                message: err.to_string(),
            })?;
        let status = resp.status();
        let body: Value = resp.json().await.unwrap_or_else(|_| json!({}));
        if !status.is_success() {
            let code = body
                .get("error")
                .and_then(|e| e.get("code"))
                .and_then(Value::as_str)
                .unwrap_or("HOST_CALLBACK_FAILED")
                .to_owned();
            let message = body
                .get("error")
                .and_then(|e| e.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("host callback failed")
                .to_owned();
            return Err(PluginRpcError { code, message });
        }
        if let Some(result) = body.get("result") {
            return Ok(result.clone());
        }
        Ok(body)
    }
}

type BoxRpcFuture = std::pin::Pin<Box<dyn Future<Output = PluginResponse> + Send>>;
type RpcHandlerFn = Arc<dyn Fn(PluginRequest) -> BoxRpcFuture + Send + Sync>;

#[derive(Clone)]
struct UdsServerState {
    handler: RpcHandlerFn,
    boot_id: String,
    shutdown: Arc<Notify>,
}

fn generate_boot_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{:x}-{:x}", std::process::id(), nanos)
}

fn request_id_from_headers(headers: &HeaderMap) -> String {
    headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| "uds-req".to_owned())
}

fn error_status_for_code(code: &str) -> (StatusCode, bool) {
    let upper = code.trim().to_ascii_uppercase();
    match upper.as_str() {
        "PLUGIN_INVALID_REQUEST"
        | "INVALID_REQUEST"
        | "BAD_REQUEST"
        | "INVALID_INPUT"
        | "INVALID_CONFIG"
        | "INVALID_IP" => (StatusCode::BAD_REQUEST, false),
        "UNAUTHORIZED" | "AUTH_REQUIRED" => (StatusCode::UNAUTHORIZED, false),
        "FORBIDDEN" | "PERMISSION_DENIED" => (StatusCode::FORBIDDEN, false),
        "NOT_FOUND" => (StatusCode::NOT_FOUND, false),
        "RATE_LIMITED" | "TOO_MANY_REQUESTS" => (StatusCode::TOO_MANY_REQUESTS, true),
        "METHOD_NOT_FOUND"
        | "UNKNOWN_METHOD"
        | "UNSUPPORTED_METHOD"
        | "PLUGIN_UNSUPPORTED_METHOD"
        | "NOT_IMPLEMENTED"
        | "UNSUPPORTED" => (StatusCode::NOT_IMPLEMENTED, false),
        "TIMEOUT" | "UPSTREAM_TIMEOUT" => (StatusCode::GATEWAY_TIMEOUT, true),
        "UPSTREAM_ERROR" | "PROVIDER_UNAVAILABLE" | "RETRYABLE" => (StatusCode::BAD_GATEWAY, true),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, false),
    }
}

fn plugin_response_to_http(response: PluginResponse) -> Response {
    if let Some(error) = response.error {
        let (status, retryable) = error_status_for_code(&error.code);
        return (
            status,
            Json(json!({
                "error": {
                    "code": error.code,
                    "message": error.message,
                    "retryable": retryable,
                }
            })),
        )
            .into_response();
    }
    let result = response.result.unwrap_or(Value::Null);
    (StatusCode::OK, Json(json!({ "result": result }))).into_response()
}

fn build_uds_router(
    state: UdsServerState,
    ui_router: Option<Router>,
    webhook_router: Option<Router>,
) -> Router {
    let mut router = Router::new()
        .route("/v1/health", get(handle_health))
        .route("/v1/manifest", get(handle_manifest))
        .route("/v1/lifecycle/hello", post(handle_lifecycle_hello))
        .route(
            "/v1/lifecycle/config-changed",
            post(handle_lifecycle_config_changed),
        )
        .route("/v1/lifecycle/shutdown", post(handle_lifecycle_shutdown))
        .route("/v1/rpc/{method}", post(handle_rpc))
        .with_state(state);
    if let Some(ui) = ui_router {
        router = router.nest_service("/ui", ui);
    }
    if let Some(webhook) = webhook_router {
        router = router.nest_service("/webhook", webhook);
    }
    router.layer(DefaultBodyLimit::max(MAX_UDS_REQUEST_BODY_BYTES))
}

async fn handle_health(State(st): State<UdsServerState>, headers: HeaderMap) -> Response {
    let req_id = request_id_from_headers(&headers);
    let hello_resp = (st.handler)(PluginRequest::new(
        format!("{req_id}-hello"),
        "plugin.hello",
        json!({}),
    ))
    .await;
    let health_resp = (st.handler)(PluginRequest::new(req_id, "plugin.health", json!({}))).await;

    let plugin_id = hello_resp
        .result
        .as_ref()
        .and_then(|v| v.get("id"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let api_version = hello_resp
        .result
        .as_ref()
        .and_then(|v| v.get("apiVersion"))
        .and_then(Value::as_u64)
        .map(|v| v.to_string())
        .unwrap_or_else(|| "1".to_owned());

    let mut payload = match health_resp.result {
        Some(Value::Object(map)) => map,
        _ => serde_json::Map::new(),
    };
    let status = payload
        .get("status")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| {
            if payload.get("available").and_then(Value::as_bool) == Some(false) {
                "degraded".to_owned()
            } else {
                "ok".to_owned()
            }
        });
    payload.insert("status".to_owned(), Value::String(status));
    payload.insert(
        "protocol".to_owned(),
        Value::String(LUX_UDS_PROTOCOL.to_owned()),
    );
    if !plugin_id.is_empty() {
        payload
            .entry("plugin_id".to_owned())
            .or_insert_with(|| Value::String(plugin_id));
    }
    payload
        .entry("api_version".to_owned())
        .or_insert_with(|| Value::String(api_version));
    payload.insert("boot_id".to_owned(), Value::String(st.boot_id.clone()));

    (StatusCode::OK, Json(Value::Object(payload))).into_response()
}

async fn handle_manifest(State(st): State<UdsServerState>, headers: HeaderMap) -> Response {
    let req_id = request_id_from_headers(&headers);
    let resp = (st.handler)(PluginRequest::new(req_id, "plugin.hello", json!({}))).await;
    if let Some(result) = resp.result {
        (StatusCode::OK, Json(result)).into_response()
    } else {
        plugin_response_to_http(resp)
    }
}

async fn handle_lifecycle_hello(
    State(st): State<UdsServerState>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Response {
    let req_id = request_id_from_headers(&headers);
    let params = body.map(|Json(v)| v).unwrap_or_else(|| json!({}));
    let resp = (st.handler)(PluginRequest::new(req_id, "plugin.hello", params)).await;
    plugin_response_to_http(resp)
}

async fn handle_lifecycle_config_changed(
    State(st): State<UdsServerState>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Response {
    let req_id = request_id_from_headers(&headers);
    let params = body.map(|Json(v)| v).unwrap_or_else(|| json!({}));
    let resp = (st.handler)(PluginRequest::new(req_id, "plugin.config_changed", params)).await;
    plugin_response_to_http(resp)
}

async fn handle_lifecycle_shutdown(
    State(st): State<UdsServerState>,
    headers: HeaderMap,
) -> Response {
    let req_id = request_id_from_headers(&headers);
    let resp = (st.handler)(PluginRequest::new(req_id, "plugin.shutdown", json!({}))).await;
    st.shutdown.notify_waiters();
    if resp.error.is_some() {
        return (
            StatusCode::OK,
            Json(json!({ "result": { "accepted": true } })),
        )
            .into_response();
    }
    plugin_response_to_http(resp)
}

async fn handle_rpc(
    State(st): State<UdsServerState>,
    AxumPath(method): AxumPath<String>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Response {
    let req_id = request_id_from_headers(&headers);
    let params = body.map(|Json(v)| v).unwrap_or_else(|| json!({}));
    let resp = (st.handler)(PluginRequest::new(req_id, method, params)).await;
    plugin_response_to_http(resp)
}

/// Starts the unified `lux-uds.v1` HTTP/1.1 server over Unix Domain Socket using `handler` to
/// serve every [`PluginRequest`].
#[cfg(unix)]
pub async fn serve_uds_rpc<F, Fut>(args: UdsCliArgs, handler: F) -> io::Result<()>
where
    F: Fn(PluginRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = PluginResponse> + Send + 'static,
{
    serve_uds_rpc_inner(args, handler, None, None).await
}

/// Starts the unified `lux-uds.v1` HTTP/1.1 server over Unix Domain Socket, mounting `ui_router`
/// under `/ui` for plugins declaring the `ui.panel` capability (ADR-057).
#[cfg(unix)]
pub async fn serve_uds_rpc_with_ui<F, Fut>(
    args: UdsCliArgs,
    handler: F,
    ui_router: Router,
) -> io::Result<()>
where
    F: Fn(PluginRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = PluginResponse> + Send + 'static,
{
    serve_uds_rpc_inner(args, handler, Some(ui_router), None).await
}

/// Starts the unified `lux-uds.v1` HTTP/1.1 server over Unix Domain Socket, mounting `ui_router`
/// under `/ui` and `webhook_router` under `/webhook` for plugins declaring `ui.panel` and
/// `http.public_webhook` (ADR-059).
#[cfg(unix)]
pub async fn serve_uds_rpc_with_ui_and_webhook<F, Fut>(
    args: UdsCliArgs,
    handler: F,
    ui_router: Router,
    webhook_router: Router,
) -> io::Result<()>
where
    F: Fn(PluginRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = PluginResponse> + Send + 'static,
{
    serve_uds_rpc_inner(args, handler, Some(ui_router), Some(webhook_router)).await
}

#[cfg(unix)]
async fn serve_uds_rpc_inner<F, Fut>(
    args: UdsCliArgs,
    handler: F,
    ui_router: Option<Router>,
    webhook_router: Option<Router>,
) -> io::Result<()>
where
    F: Fn(PluginRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = PluginResponse> + Send + 'static,
{
    validate_magic_env(args.allow_standalone).map_err(io::Error::other)?;
    if let Some(parent) = args.socket_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::create_dir_all(&args.state_dir)?;
    if args.socket_path.exists() {
        let _ = std::fs::remove_file(&args.socket_path);
    }

    let listener = tokio::net::UnixListener::bind(&args.socket_path)?;
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&args.socket_path, std::fs::Permissions::from_mode(0o600));
    }

    let shutdown = Arc::new(Notify::new());
    let wrapped: RpcHandlerFn = Arc::new(move |req| Box::pin(handler(req)));
    let state = UdsServerState {
        handler: wrapped,
        boot_id: generate_boot_id(),
        shutdown: Arc::clone(&shutdown),
    };
    let router = build_uds_router(state, ui_router, webhook_router);
    let shutdown_fut = wait_for_shutdown(args.watch_stdin, shutdown);
    let serve_result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_fut)
        .await;
    let _ = std::fs::remove_file(&args.socket_path);
    serve_result
}

#[cfg(unix)]
async fn wait_for_shutdown(watch_stdin: bool, notify: Arc<Notify>) {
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn cli_args_return_none_without_socket_and_parse_flags_with_socket() {
        let none = UdsCliArgs::parse_from(["lux-plugin-tmdb"]).expect("parse empty");
        assert!(none.is_none());

        let parsed = UdsCliArgs::parse_from([
            "lux-plugin-tmdb",
            "--socket",
            "/tmp/test-tmdb.sock",
            "--state-dir=/tmp/test-state",
            "--watch-stdin",
            "--host-socket",
            "/tmp/host-rpc.sock",
            "--allow-standalone",
        ])
        .expect("parse uds flags")
        .expect("expected Some");
        assert_eq!(parsed.socket_path, PathBuf::from("/tmp/test-tmdb.sock"));
        assert_eq!(parsed.state_dir, PathBuf::from("/tmp/test-state"));
        assert!(parsed.watch_stdin);
        assert!(parsed.allow_standalone);
        assert_eq!(
            parsed.host_socket,
            Some(PathBuf::from("/tmp/host-rpc.sock"))
        );
    }

    #[tokio::test]
    async fn uds_rpc_server_roundtrip_health_hello_rpc_error_and_shutdown() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock_path = dir.path().join("sdk-test.sock");
        let args = UdsCliArgs {
            socket_path: sock_path.clone(),
            state_dir: dir.path().join("state"),
            watch_stdin: false,
            allow_standalone: true,
            host_socket: None,
        };

        let server = tokio::spawn(serve_uds_rpc(args, |req: PluginRequest| async move {
            match req.method.as_str() {
                "plugin.hello" => PluginResponse {
                    id: req.id,
                    result: Some(json!({
                        "id": "org.lux.sdk-test",
                        "name": "SDK Test",
                        "version": "0.1.0",
                        "apiVersion": 1,
                        "capabilities": ["test.echo"]
                    })),
                    error: None,
                },
                "plugin.health" => PluginResponse {
                    id: req.id,
                    result: Some(json!({ "available": true, "configured": true })),
                    error: None,
                },
                "plugin.shutdown" => PluginResponse {
                    id: req.id,
                    result: Some(json!({ "accepted": true })),
                    error: None,
                },
                "test.echo" => PluginResponse {
                    id: req.id,
                    result: Some(json!({ "echo": req.params })),
                    error: None,
                },
                _ => PluginResponse {
                    id: req.id,
                    result: None,
                    error: Some(PluginRpcError {
                        code: "PLUGIN_UNSUPPORTED_METHOD".to_owned(),
                        message: format!("unsupported: {}", req.method),
                    }),
                },
            }
        }));

        // Wait briefly for the UDS socket file to appear.
        for _ in 0..50 {
            if sock_path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let client = reqwest::Client::builder()
            .unix_socket(sock_path.clone())
            .no_proxy()
            .build()
            .expect("client");

        let health: Value = client
            .get("http://localhost/v1/health")
            .send()
            .await
            .expect("health")
            .json()
            .await
            .expect("health json");
        assert_eq!(health["status"], "ok");
        assert_eq!(health["protocol"], "lux-uds.v1");
        assert_eq!(health["plugin_id"], "org.lux.sdk-test");

        let hello: Value = client
            .post("http://localhost/v1/lifecycle/hello")
            .json(&json!({}))
            .send()
            .await
            .expect("hello")
            .json()
            .await
            .expect("hello json");
        assert_eq!(hello["result"]["id"], "org.lux.sdk-test");

        let echo: Value = client
            .post("http://localhost/v1/rpc/test.echo")
            .json(&json!({ "msg": "hi" }))
            .send()
            .await
            .expect("echo")
            .json()
            .await
            .expect("echo json");
        assert_eq!(echo["result"]["echo"]["msg"], "hi");

        let unsupported = client
            .post("http://localhost/v1/rpc/no.such.method")
            .json(&json!({}))
            .send()
            .await
            .expect("unsupported");
        assert_eq!(unsupported.status(), StatusCode::NOT_IMPLEMENTED);
        let err_json: Value = unsupported.json().await.expect("err json");
        assert_eq!(err_json["error"]["code"], "PLUGIN_UNSUPPORTED_METHOD");

        let shut = client
            .post("http://localhost/v1/lifecycle/shutdown")
            .json(&json!({}))
            .send()
            .await
            .expect("shutdown");
        assert_eq!(shut.status(), StatusCode::OK);

        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .expect("server exited promptly")
            .expect("join ok")
            .expect("serve ok");
        assert!(!sock_path.exists());
    }

    #[tokio::test]
    async fn uds_rpc_server_with_ui_routes_root_and_subpaths() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock_path = dir.path().join("sdk-ui-test.sock");
        let args = UdsCliArgs {
            socket_path: sock_path.clone(),
            state_dir: dir.path().join("state"),
            watch_stdin: false,
            allow_standalone: true,
            host_socket: None,
        };
        let ui_router = Router::new()
            .route("/", get(|| async { "ui-root" }))
            .route("/api/ping", get(|| async { Json(json!({ "pong": true })) }));

        let server = tokio::spawn(serve_uds_rpc_with_ui(
            args,
            |req: PluginRequest| async move {
                PluginResponse {
                    id: req.id,
                    result: Some(json!({ "accepted": true })),
                    error: None,
                }
            },
            ui_router,
        ));

        for _ in 0..50 {
            if sock_path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let client = reqwest::Client::builder()
            .unix_socket(sock_path.clone())
            .no_proxy()
            .build()
            .expect("client");

        let bare = client
            .get("http://localhost/ui")
            .send()
            .await
            .expect("bare ui");
        assert_eq!(bare.status(), StatusCode::OK);
        assert_eq!(bare.text().await.expect("bare text"), "ui-root");

        let slash = client
            .get("http://localhost/ui/")
            .send()
            .await
            .expect("slash ui");
        assert_eq!(slash.status(), StatusCode::OK);
        assert_eq!(slash.text().await.expect("slash text"), "ui-root");

        let ping: Value = client
            .get("http://localhost/ui/api/ping")
            .send()
            .await
            .expect("ping")
            .json()
            .await
            .expect("ping json");
        assert_eq!(ping["pong"], true);

        let _ = client
            .post("http://localhost/v1/lifecycle/shutdown")
            .json(&json!({}))
            .send()
            .await;
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .expect("server exited")
            .expect("join ok")
            .expect("serve ok");
    }
}
