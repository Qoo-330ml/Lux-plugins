use std::{
    collections::HashMap,
    future::Future,
    io,
    net::IpAddr,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use luxd::application::plugin_protocol::{
    IP_LOCATION_CAPABILITY, IpLocationRpcRequest, IpLocationRpcResult, PluginRequest,
    PluginResponse, PluginRpcError,
};
use reqwest::{Client, redirect::Policy};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};

const MAX_CONCURRENT_LOOKUPS: usize = 8;
const MAX_STDIN_LINE_BYTES: usize = 128 * 1024;
const MAX_CACHE_ENTRIES: usize = 512;
const SUCCESS_CACHE_TTL: Duration = Duration::from_secs(60 * 60);
const FAILURE_CACHE_TTL: Duration = Duration::from_secs(3 * 60);
const DEFAULT_COOLDOWN_SECONDS: u64 = 15;
const MAX_COOLDOWN_SECONDS: u64 = 60;
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub struct IpLocationProviderIdentity {
    pub id: &'static str,
    pub name: &'static str,
}

#[derive(Clone)]
struct CacheEntry {
    result: Result<IpLocationRpcResult, PluginRpcError>,
    expires_at: Instant,
}

#[derive(Default)]
struct ProviderRuntimeState {
    cache: Mutex<HashMap<IpAddr, CacheEntry>>,
    inflight_locks: Mutex<HashMap<IpAddr, Arc<tokio::sync::Mutex<()>>>>,
    cooldown_until: Mutex<Option<Instant>>,
}

impl ProviderRuntimeState {
    fn get_cached(
        &self,
        ip: IpAddr,
        now: Instant,
    ) -> Option<Result<IpLocationRpcResult, PluginRpcError>> {
        let guard = self.cache.lock().ok()?;
        let entry = guard.get(&ip)?;
        (entry.expires_at > now).then(|| entry.result.clone())
    }

    fn put_cached(
        &self,
        ip: IpAddr,
        result: Result<IpLocationRpcResult, PluginRpcError>,
        now: Instant,
    ) {
        let ttl = if result.is_ok() {
            SUCCESS_CACHE_TTL
        } else {
            FAILURE_CACHE_TTL
        };
        if let Ok(mut guard) = self.cache.lock() {
            if guard.len() >= MAX_CACHE_ENTRIES && !guard.contains_key(&ip) {
                guard.retain(|_, entry| entry.expires_at > now);
                if guard.len() >= MAX_CACHE_ENTRIES {
                    // Evict an expired or arbitrary oldest entry while keeping cache bounded.
                    if let Some(evict_key) = guard
                        .iter()
                        .min_by_key(|(_, entry)| entry.expires_at)
                        .map(|(key, _)| *key)
                    {
                        guard.remove(&evict_key);
                    }
                }
            }
            guard.insert(
                ip,
                CacheEntry {
                    result,
                    expires_at: now + ttl,
                },
            );
        }
    }

    fn lock_for_ip(&self, ip: IpAddr) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self
            .inflight_locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if locks.len() >= MAX_CACHE_ENTRIES && !locks.contains_key(&ip) {
            locks.retain(|_, lock| Arc::strong_count(lock) > 1);
        }
        Arc::clone(
            locks
                .entry(ip)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    fn is_in_cooldown(&self, now: Instant) -> bool {
        self.cooldown_until
            .lock()
            .ok()
            .and_then(|guard| *guard)
            .is_some_and(|until| until > now)
    }

    fn record_cooldown(&self, duration: Duration) {
        let clamped = duration.min(Duration::from_secs(MAX_COOLDOWN_SECONDS));
        let target = Instant::now() + clamped;
        if let Ok(mut guard) = self.cooldown_until.lock() {
            let next = match *guard {
                Some(existing) if existing > target => existing,
                _ => target,
            };
            *guard = Some(next);
        }
    }
}

fn runtime_state() -> &'static ProviderRuntimeState {
    static STATE: OnceLock<ProviderRuntimeState> = OnceLock::new();
    STATE.get_or_init(ProviderRuntimeState::default)
}

/// Records an upstream rate-limit or server-error cooldown so subsequent calls fail fast without
/// hammering a degraded IP provider.
pub fn record_upstream_cooldown(headers: &reqwest::header::HeaderMap) {
    let seconds = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(|seconds| seconds.clamp(1, MAX_COOLDOWN_SECONDS))
        .unwrap_or(DEFAULT_COOLDOWN_SECONDS);
    runtime_state().record_cooldown(Duration::from_secs(seconds));
}

/// Builds or reuses a process-wide pooled HTTP client with redirects disabled (`Policy::none()`),
/// connect/request timeouts, and `LUX_PROXY_URL` support.
pub fn shared_http_client() -> Result<&'static Client, PluginRpcError> {
    static CLIENT: OnceLock<Result<Client, ()>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            luxd::network::client_builder_from_env()
                .map_err(|_| ())?
                .redirect(Policy::none())
                .connect_timeout(HTTP_CONNECT_TIMEOUT)
                .timeout(HTTP_REQUEST_TIMEOUT)
                .pool_idle_timeout(Duration::from_secs(60))
                .user_agent("Lux IP location plugin")
                .build()
                .map_err(|_| ())
        })
        .as_ref()
        .map_err(|_| upstream_error())
}

/// Runs an IP location plugin over stdin/stdout with bounded concurrency, instant lifecycle
/// handling (`plugin.hello`/`plugin.health`/`plugin.shutdown`), bounded line framing, single-flight
/// deduplication, and in-process TTL caching.
pub async fn run_provider<F, Fut>(
    identity: IpLocationProviderIdentity,
    lookup_fn: F,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    F: Fn(IpAddr) -> Fut + Copy + Send + Sync + 'static,
    Fut: Future<Output = Result<IpLocationRpcResult, PluginRpcError>> + Send + 'static,
{
    #[cfg(unix)]
    if let Some(uds_args) =
        luxd::plugin_sdk::UdsCliArgs::from_env().map_err(io::Error::other)?
    {
        let id_str = identity.id;
        let name_str = identity.name;
        let permits = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_LOOKUPS));
        luxd::plugin_sdk::serve_uds_rpc(uds_args, move |request| {
            let permits = Arc::clone(&permits);
            async move {
                match request.method.as_str() {
                    "plugin.hello" => PluginResponse {
                        id: request.id,
                        result: Some(json!({
                            "id": id_str,
                            "name": name_str,
                            "version": env!("CARGO_PKG_VERSION"),
                            "apiVersion": 1,
                            "capabilities": [IP_LOCATION_CAPABILITY]
                        })),
                        error: None,
                    },
                    "plugin.health" => {
                        let available = luxd::network::proxy_url_from_env().is_ok();
                        PluginResponse {
                            id: request.id,
                            result: Some(json!({
                                "status": if available { "ok" } else { "error" },
                                "available": available,
                                "configured": available
                            })),
                            error: None,
                        }
                    }
                    "plugin.shutdown" => PluginResponse {
                        id: request.id,
                        result: Some(json!({"ok": true, "accepted": true})),
                        error: None,
                    },
                    "ip.location" => {
                        let _permit = match permits.acquire_owned().await {
                            Ok(permit) => permit,
                            Err(_) => {
                                return error_response(
                                    &request.id,
                                    "PLUGIN_INTERNAL_ERROR",
                                    "lookup concurrency limiter closed",
                                );
                            }
                        };
                        match lookup_cached(request.params, lookup_fn).await {
                            Ok(result) => PluginResponse {
                                id: request.id,
                                result: Some(result),
                                error: None,
                            },
                            Err(error) => PluginResponse {
                                id: request.id,
                                result: None,
                                error: Some(error),
                            },
                        }
                    }
                    _ => error_response(
                        &request.id,
                        "PLUGIN_UNSUPPORTED_METHOD",
                        "unsupported plugin method",
                    ),
                }
            }
        })
        .await?;
        return Ok(());
    }

    let mut reader = BufReader::new(tokio::io::stdin());
    let mut output = BufWriter::new(tokio::io::stdout());
    let mut line_buf = Vec::with_capacity(4096);
    let mut inflight: Vec<Pin<Box<dyn Future<Output = PluginResponse> + Send>>> = Vec::new();
    let mut stdin_eof = false;

    loop {
        if stdin_eof && inflight.is_empty() {
            break;
        }
        tokio::select! {
            biased;
            response = poll_next_ready(&mut inflight), if !inflight.is_empty() => {
                write_response(&mut output, &response).await?;
            }
            read_result = read_bounded_line(&mut reader, &mut line_buf, MAX_STDIN_LINE_BYTES), if !stdin_eof && inflight.len() < MAX_CONCURRENT_LOOKUPS => {
                match read_result {
                    Ok(0) => {
                        stdin_eof = true;
                    }
                    Ok(_) => {
                        let line = match std::str::from_utf8(&line_buf) {
                            Ok(line) => line.trim(),
                            Err(_) => {
                                let response = error_response(
                                    "",
                                    "PLUGIN_INVALID_REQUEST",
                                    "invalid plugin request encoding",
                                );
                                write_response(&mut output, &response).await?;
                                continue;
                            }
                        };
                        if line.is_empty() {
                            continue;
                        }
                        let request: PluginRequest = match serde_json::from_str(line) {
                            Ok(request) => request,
                            Err(_) => {
                                let response = error_response(
                                    "",
                                    "PLUGIN_INVALID_REQUEST",
                                    "invalid plugin request",
                                );
                                write_response(&mut output, &response).await?;
                                continue;
                            }
                        };
                        match request.method.as_str() {
                            "plugin.hello" => {
                                let response = PluginResponse {
                                    id: request.id,
                                    result: Some(json!({
                                        "id": identity.id,
                                        "name": identity.name,
                                        "version": env!("CARGO_PKG_VERSION"),
                                        "apiVersion": 1,
                                        "capabilities": [IP_LOCATION_CAPABILITY]
                                    })),
                                    error: None,
                                };
                                write_response(&mut output, &response).await?;
                            }
                            "plugin.health" => {
                                let available = luxd::network::proxy_url_from_env().is_ok();
                                let response = PluginResponse {
                                    id: request.id,
                                    result: Some(json!({
                                        "status": if available { "ok" } else { "error" },
                                        "available": available,
                                        "configured": available
                                    })),
                                    error: None,
                                };
                                write_response(&mut output, &response).await?;
                            }
                            "plugin.shutdown" => {
                                let response = PluginResponse {
                                    id: request.id,
                                    result: Some(json!({"ok": true, "accepted": true})),
                                    error: None,
                                };
                                write_response(&mut output, &response).await?;
                                inflight.clear();
                                break;
                            }
                            "ip.location" => {
                                let request_id = request.id;
                                let params = request.params;
                                inflight.push(Box::pin(async move {
                                    match lookup_cached(params, lookup_fn).await {
                                        Ok(result) => PluginResponse {
                                            id: request_id,
                                            result: Some(result),
                                            error: None,
                                        },
                                        Err(error) => PluginResponse {
                                            id: request_id,
                                            result: None,
                                            error: Some(error),
                                        },
                                    }
                                }));
                            }
                            _ => {
                                let response = error_response(
                                    &request.id,
                                    "PLUGIN_UNSUPPORTED_METHOD",
                                    "unsupported plugin method",
                                );
                                write_response(&mut output, &response).await?;
                            }
                        }
                    }
                    Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                        let response = error_response(
                            "",
                            "PLUGIN_INVALID_REQUEST",
                            "plugin request line exceeds maximum length",
                        );
                        write_response(&mut output, &response).await?;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
    }
    Ok(())
}

async fn lookup_cached<F, Fut>(params: Value, lookup_fn: F) -> Result<Value, PluginRpcError>
where
    F: Fn(IpAddr) -> Fut,
    Fut: Future<Output = Result<IpLocationRpcResult, PluginRpcError>>,
{
    let request: IpLocationRpcRequest = serde_json::from_value(params).map_err(|_| invalid_ip())?;
    let ip = is_public_ip(&request.ip).ok_or_else(invalid_ip)?;
    let state = runtime_state();
    let now = Instant::now();
    if let Some(cached) = state.get_cached(ip, now) {
        let result = cached?;
        return serde_json::to_value(result).map_err(|_| invalid_response());
    }
    let ip_lock = state.lock_for_ip(ip);
    let _guard = ip_lock.lock().await;
    let now = Instant::now();
    if let Some(cached) = state.get_cached(ip, now) {
        let result = cached?;
        return serde_json::to_value(result).map_err(|_| invalid_response());
    }
    if state.is_in_cooldown(now) {
        return Err(upstream_error());
    }
    let outcome = lookup_fn(ip).await;
    // Cache successes and invalid-response errors; transient cooldowns are tracked separately so
    // an upstream blip doesn't pin unrelated IPs in the negative cache for 3 minutes.
    if outcome.is_ok() || !state.is_in_cooldown(Instant::now()) {
        state.put_cached(ip, outcome.clone(), Instant::now());
    }
    let result = outcome?;
    serde_json::to_value(result).map_err(|_| invalid_response())
}

async fn poll_next_ready(
    inflight: &mut Vec<Pin<Box<dyn Future<Output = PluginResponse> + Send>>>,
) -> PluginResponse {
    std::future::poll_fn(|cx: &mut Context<'_>| {
        for index in 0..inflight.len() {
            if let Poll::Ready(response) = inflight[index].as_mut().poll(cx) {
                drop(inflight.swap_remove(index));
                return Poll::Ready(response);
            }
        }
        Poll::Pending
    })
    .await
}

async fn read_bounded_line<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    output: &mut Vec<u8>,
    max_bytes: usize,
) -> io::Result<usize> {
    output.clear();
    let mut total = 0usize;
    let mut exceeded = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            break;
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let consume = newline.map_or(available.len(), |pos| pos + 1);
        total = total.saturating_add(consume);
        if total > max_bytes {
            exceeded = true;
        } else {
            output.extend_from_slice(&available[..consume]);
        }
        reader.consume(consume);
        if newline.is_some() {
            break;
        }
    }
    if exceeded {
        output.clear();
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "stdin line exceeds limit",
        ));
    }
    Ok(total)
}

fn error_response(id: &str, code: &str, message: &str) -> PluginResponse {
    PluginResponse {
        id: id.to_owned(),
        result: None,
        error: Some(PluginRpcError {
            code: code.to_owned(),
            message: message.to_owned(),
        }),
    }
}

async fn write_response<W: tokio::io::AsyncWrite + Unpin>(
    output: &mut BufWriter<W>,
    response: &PluginResponse,
) -> io::Result<()> {
    let mut serialized = serde_json::to_vec(response).map_err(io::Error::other)?;
    serialized.push(b'\n');
    output.write_all(&serialized).await?;
    output.flush().await
}

pub fn invalid_ip() -> PluginRpcError {
    PluginRpcError {
        code: "IP_LOCATION_INVALID_REQUEST".to_owned(),
        message: "ip location request is invalid".to_owned(),
    }
}

pub fn upstream_error() -> PluginRpcError {
    PluginRpcError {
        code: "IP_LOCATION_UPSTREAM_ERROR".to_owned(),
        message: "ip location provider is unavailable".to_owned(),
    }
}

pub fn invalid_response() -> PluginRpcError {
    PluginRpcError {
        code: "IP_LOCATION_INVALID_RESPONSE".to_owned(),
        message: "ip location provider returned invalid data".to_owned(),
    }
}

pub async fn read_limited_body(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, PluginRpcError> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(invalid_response());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| upstream_error())? {
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(invalid_response());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Canonicalizes IPv4-mapped IPv6 (`::ffff:x.x.x.x`) into plain IPv4 so URL paths and provider
/// echo checks stay consistent.
pub fn canonicalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
    }
}

pub fn is_public_ip(raw_ip: &str) -> Option<IpAddr> {
    let ip: IpAddr = raw_ip.trim().parse().ok()?;
    let canonical = canonicalize_ip(ip);
    luxd::network::is_public_address(canonical).then_some(canonical)
}

#[allow(dead_code)]
pub fn text_field(value: &Value, key: &str) -> Option<String> {
    let text = match value.get(key)? {
        Value::String(value) => value.trim().to_owned(),
        Value::Number(value) => value.to_string(),
        _ => return None,
    };
    (!text.is_empty() && text.chars().count() <= 256 && !text.chars().any(char::is_control))
        .then_some(text)
}

#[allow(dead_code)]
pub fn value_as_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(value) => value.trim().parse().ok(),
        _ => None,
    }
}
