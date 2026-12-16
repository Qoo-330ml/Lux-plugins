use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use luxd::application::{
    plugin_protocol::{
        MediaProbeRpcResult, MediaProbeRpcStream, MediaProbeRpcStreamType, PluginEmbyRouteRequest,
        PluginMediaInfoChapter, PluginMediaInfoImport, PluginMediaInfoTarget, PluginRequest,
        PluginResponse, PluginRpcError,
    },
    probe::{MediaProbeResult, ProbeError, StreamType, parse_probe_json},
    strm_probe_policy::validate_remote_media_url,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    process::Command,
    time::timeout,
};

const PLUGIN_ID: &str = "org.lux.strm-media-info";
const PLUGIN_NAME: &str = "strm媒体信息提取";
const FFPROBE_TIMEOUT: Duration = Duration::from_secs(30);
const FFMPEG_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
const MAX_THUMBNAIL_BYTES: usize = 8 * 1024 * 1024;
const MAX_ERROR_BYTES: usize = 8 * 1024;
const TICKS_PER_SECOND: i64 = 10_000_000;
const DEFAULT_STRM_THUMBNAIL_POSITION_PERCENT: i64 = 30;
/// Same identity the host uses for STRM playback, so servers that gate on it treat both alike.
const HTTP_USER_AGENT: &str = "Lux/strm-playback";
/// Per-read/connect stall limit (microseconds) so a hung server ends the child on its own even if
/// the host has to kill this plugin without running destructors.
const HTTP_RW_TIMEOUT_MICROS: &str = "15000000";

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MediaProbeRequest {
    url: String,
    #[serde(default = "default_media_info_enabled")]
    include_media_info: bool,
    #[serde(default)]
    include_thumbnail: bool,
    #[serde(default = "default_thumbnail_position_percent")]
    thumbnail_position_percent: i64,
    /// Exact User-Agent the client used to obtain the target, forwarded by the host for
    /// playback-triggered probes. Providers may bind a short-lived link to that UA.
    #[serde(default)]
    user_agent: Option<String>,
}

fn default_media_info_enabled() -> bool {
    true
}

fn default_thumbnail_position_percent() -> i64 {
    DEFAULT_STRM_THUMBNAIL_POSITION_PERCENT
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let stdin = tokio::io::stdin();
    let stdout = tokio::io::stdout();
    let mut lines = BufReader::new(stdin).lines();
    let mut output = stdout;

    while let Some(line) = lines.next_line().await? {
        let response = match serde_json::from_str::<PluginRequest>(&line) {
            Ok(request) => handle_request(request).await,
            Err(_) => PluginResponse {
                id: "invalid-request".to_owned(),
                result: None,
                error: Some(PluginRpcError {
                    code: "PLUGIN_INVALID_REQUEST".to_owned(),
                    message: "invalid plugin request".to_owned(),
                }),
            },
        };
        let mut serialized = serde_json::to_vec(&response)?;
        serialized.push(b'\n');
        output.write_all(&serialized).await?;
        output.flush().await?;
    }
    Ok(())
}

async fn handle_request(request: PluginRequest) -> PluginResponse {
    let id = request.id.clone();
    match handle_method(&request.method, request.params).await {
        Ok(result) => PluginResponse {
            id,
            result: Some(result),
            error: None,
        },
        Err(error) => PluginResponse {
            id,
            result: None,
            error: Some(error),
        },
    }
}

async fn handle_method(method: &str, params: Value) -> Result<Value, PluginRpcError> {
    match method {
        "plugin.hello" => Ok(json!({
            "id": PLUGIN_ID,
            "name": PLUGIN_NAME,
            "apiVersion": 1,
            "capabilities": ["media.probe", "emby.route", "media.info.import"],
            "supportedItemTypes": []
        })),
        "plugin.health" => Ok(json!({
            "available": ffprobe_binary().is_ok() && ffmpeg_binary().is_ok(),
            "configured": true
        })),
        "media.probe" => probe(params).await,
        "emby.sync_media_info" => sync_media_info(params),
        "plugin.shutdown" => Ok(json!({"accepted": true})),
        _ => Err(PluginRpcError {
            code: "PLUGIN_UNSUPPORTED_METHOD".to_owned(),
            message: "unsupported plugin method".to_owned(),
        }),
    }
}

fn sync_media_info(params: Value) -> Result<Value, PluginRpcError> {
    let request: PluginEmbyRouteRequest =
        serde_json::from_value(params).map_err(|_| PluginRpcError {
            code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
            message: "Emby route request is invalid".to_owned(),
        })?;
    let body_base64 = request.body_base64;
    if body_base64.is_empty() {
        let is_compatibility_probe = request
            .query
            .as_deref()
            .and_then(|query| {
                reqwest::Url::parse(&format!("http://lux.invalid/?{query}"))
                    .ok()?
                    .query_pairs()
                    .find(|(key, _)| key.eq_ignore_ascii_case("path"))
                    .map(|(_, value)| value == "/__mediatidy_probe_sync_media_info__.strm")
            })
            .unwrap_or(false);
        return Ok(json!({
            "statusCode": if is_compatibility_probe { 400 } else { 200 },
            "headers": {},
            "bodyBase64": ""
        }));
    }
    let supports_import = request
        .host_capabilities
        .iter()
        .any(|capability| capability == "media.info.import");
    if !supports_import {
        return Ok(json!({
            "statusCode": 501,
            "headers": {},
            "bodyBase64": ""
        }));
    }
    let body = BASE64.decode(&body_base64).map_err(|_| PluginRpcError {
        code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
        message: "Emby route body is not valid base64".to_owned(),
    })?;
    let document: Value = serde_json::from_slice(&body).map_err(|_| PluginRpcError {
        code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
        message: "Emby media info body is invalid".to_owned(),
    })?;
    let bundles = document
        .as_array()
        .filter(|bundles| {
            !bundles.is_empty()
                && bundles.iter().all(|bundle| {
                    bundle
                        .as_object()
                        .and_then(|value| value.get("MediaSourceInfo"))
                        .and_then(Value::as_object)
                        .is_some()
                })
        })
        .ok_or_else(|| PluginRpcError {
            code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
            message: "Emby media info body is invalid".to_owned(),
        })?;
    if bundles.len() != 1 {
        return Err(invalid_restore(
            "Emby media info body must contain one bundle",
        ));
    }
    let bundle = bundles.first().ok_or_else(|| PluginRpcError {
        code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
        message: "Emby media info body is empty".to_owned(),
    })?;
    let probe = parse_emby_bundle(bundle)?;
    let operation = PluginMediaInfoImport {
        target: restore_target(&request.query)?,
        media: rpc_result(probe, None),
        chapters: parse_restore_chapters(bundle)?,
    };
    Ok(json!({
        "statusCode": 200,
        "headers": {"content-type": "application/json; charset=utf-8"},
        "bodyBase64": body_base64,
        "mediaInfoImport": operation
    }))
}

fn parse_emby_bundle(bundle: &Value) -> Result<MediaProbeResult, PluginRpcError> {
    let source = bundle
        .get("MediaSourceInfo")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid_restore("media source is invalid"))?;
    let values = source
        .get("MediaStreams")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid_restore("media streams are invalid"))?;
    if values.len() > 128 {
        return Err(invalid_restore("media streams are too large"));
    }
    let streams = values
        .iter()
        .enumerate()
        .map(|(ordinal, value)| {
            let stream = value
                .as_object()
                .ok_or_else(|| invalid_restore("media stream is invalid"))?;
            let stream_type = match stream
                .get("Type")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_ascii_uppercase()
                .as_str()
            {
                "VIDEO" => StreamType::Video,
                "AUDIO" => StreamType::Audio,
                "SUBTITLE" => StreamType::Subtitle,
                _ => return Err(invalid_restore("media stream type is invalid")),
            };
            let stream_index = stream
                .get("Index")
                .and_then(Value::as_i64)
                .unwrap_or(ordinal as i64);
            Ok(luxd::application::probe::MediaStreamResult {
                stream_index,
                stream_type,
                codec: string_field(stream, "Codec"),
                language: string_field(stream, "Language"),
                title: string_field(stream, "DisplayTitle"),
                is_default: bool_field(stream, "IsDefault"),
                is_forced: bool_field(stream, "IsForced"),
                details: emby_stream_details(stream),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(MediaProbeResult {
        container: string_field(source, "Container"),
        source_size: integer_field(source, "Size"),
        duration_ticks: integer_field(source, "RunTimeTicks"),
        bitrate: integer_field(source, "Bitrate"),
        streams,
    })
}

fn invalid_restore(message: &str) -> PluginRpcError {
    PluginRpcError {
        code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
        message: message.to_owned(),
    }
}

fn string_field(object: &serde_json::Map<String, Value>, key: &str) -> Option<String> {
    object.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn integer_field(object: &serde_json::Map<String, Value>, key: &str) -> Option<i64> {
    object
        .get(key)
        .and_then(|value| value.as_i64().or_else(|| value.as_str()?.parse().ok()))
}

fn bool_field(object: &serde_json::Map<String, Value>, key: &str) -> bool {
    object
        .get(key)
        .and_then(|value| value.as_bool().or_else(|| value.as_i64().map(|v| v != 0)))
        .unwrap_or(false)
}

fn emby_stream_details(stream: &serde_json::Map<String, Value>) -> BTreeMap<String, Value> {
    const FIELDS: [&str; 27] = [
        "DisplayLanguage",
        "TimeBase",
        "VideoRange",
        "VideoRangeType",
        "IsInterlaced",
        "BitRate",
        "BitDepth",
        "RefFrames",
        "Height",
        "Width",
        "AverageFrameRate",
        "RealFrameRate",
        "Profile",
        "AspectRatio",
        "PixelFormat",
        "Level",
        "ChannelLayout",
        "Channels",
        "SampleRate",
        "IsHearingImpaired",
        "ColorSpace",
        "ColorTransfer",
        "ColorPrimaries",
        "ExtendedVideoType",
        "ExtendedVideoSubType",
        "ExtendedVideoSubTypeDescription",
        "IsTextSubtitleStream",
    ];
    FIELDS
        .iter()
        .filter_map(|key| {
            stream
                .get(*key)
                .map(|value| ((*key).to_owned(), value.clone()))
        })
        .collect()
}

fn restore_target(query: &Option<String>) -> Result<PluginMediaInfoTarget, PluginRpcError> {
    let query = query.as_deref().ok_or_else(|| PluginRpcError {
        code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
        message: "Emby media info target is missing".to_owned(),
    })?;
    let url = reqwest::Url::parse(&format!("http://lux.invalid/?{query}")).map_err(|_| {
        PluginRpcError {
            code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
            message: "Emby media info target is invalid".to_owned(),
        }
    })?;
    let path = url
        .query_pairs()
        .find(|(key, _)| key.eq_ignore_ascii_case("path"));
    let id = url
        .query_pairs()
        .find(|(key, _)| key.eq_ignore_ascii_case("id"));
    if let Some((_, value)) = id.filter(|(_, value)| !value.is_empty()) {
        return Ok(PluginMediaInfoTarget {
            item_id: Some(value.into_owned()),
            ..Default::default()
        });
    }
    if let Some((_, value)) = path.filter(|(_, value)| !value.is_empty()) {
        return Ok(PluginMediaInfoTarget {
            path: Some(value.into_owned()),
            ..Default::default()
        });
    }
    Err(PluginRpcError {
        code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
        message: "Emby media info target is missing".to_owned(),
    })
}

fn parse_restore_chapters(bundle: &Value) -> Result<Vec<PluginMediaInfoChapter>, PluginRpcError> {
    let values = bundle
        .get("Chapters")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if values.len() > 512 {
        return Err(PluginRpcError {
            code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
            message: "Emby media info chapters are too large".to_owned(),
        });
    }
    values
        .iter()
        .map(|value| {
            let object = value.as_object().ok_or_else(|| PluginRpcError {
                code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
                message: "Emby chapter is invalid".to_owned(),
            })?;
            Ok(PluginMediaInfoChapter {
                start_position_ticks: object
                    .get("StartPositionTicks")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| PluginRpcError {
                        code: "EMBY_ROUTE_INVALID_REQUEST".to_owned(),
                        message: "Emby chapter start is invalid".to_owned(),
                    })?,
                chapter_index: object
                    .get("ChapterIndex")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| invalid_restore("Emby chapter index is invalid"))?,
                name: object
                    .get("Name")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            })
        })
        .collect()
}

async fn probe(params: Value) -> Result<Value, PluginRpcError> {
    let request: MediaProbeRequest =
        serde_json::from_value(params).map_err(|_| PluginRpcError {
            code: "MEDIA_PROBE_INVALID_REQUEST".to_owned(),
            message: "media probe request is invalid".to_owned(),
        })?;
    if !validate_remote_media_url(&request.url) {
        return Err(invalid_url());
    }
    if !(1..=99).contains(&request.thumbnail_position_percent) {
        return Err(PluginRpcError {
            code: "MEDIA_PROBE_INVALID_REQUEST".to_owned(),
            message: "thumbnail position percent is invalid".to_owned(),
        });
    }
    if let Some(user_agent) = request.user_agent.as_deref()
        && !valid_user_agent(user_agent)
    {
        return Err(PluginRpcError {
            code: "MEDIA_PROBE_INVALID_REQUEST".to_owned(),
            message: "user agent is invalid".to_owned(),
        });
    }
    // Byte-for-byte the client's value when the host forwarded one; the default only covers
    // scheduled and incremental probes that have no client request behind them.
    let user_agent = request.user_agent.as_deref().unwrap_or(HTTP_USER_AGENT);
    let result = if request.include_media_info {
        run_ffprobe(&request.url, user_agent).await?
    } else {
        empty_media_result()
    };
    let duration_ticks = if request.include_thumbnail {
        match result.duration_ticks {
            Some(duration_ticks) => Some(duration_ticks),
            // A full probe already read `format.duration`; asking again cannot find it.
            None if request.include_media_info => None,
            None => Some(run_ffprobe_duration(&request.url, user_agent).await?),
        }
    } else {
        None
    };
    let thumbnail = if request.include_thumbnail {
        let duration_ticks = duration_ticks.ok_or_else(duration_error)?;
        Some(
            run_ffmpeg_thumbnail(
                &request.url,
                &thumbnail_timestamp(duration_ticks, request.thumbnail_position_percent)
                    .ok_or_else(duration_error)?,
                user_agent,
            )
            .await?,
        )
    } else {
        None
    };
    let result = rpc_result(result, thumbnail);
    serde_json::to_value(result).map_err(|_| PluginRpcError {
        code: "MEDIA_PROBE_INVALID_OUTPUT".to_owned(),
        message: "media probe result could not be serialized".to_owned(),
    })
}

/// Input options that make `ffprobe`/`ffmpeg` behave like a player against HTTP(S) targets.
fn network_args(target: &str, user_agent: &str) -> Vec<String> {
    let lower = target.get(..8).unwrap_or(target).to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        vec![
            "-user_agent".to_owned(),
            user_agent.to_owned(),
            "-rw_timeout".to_owned(),
            HTTP_RW_TIMEOUT_MICROS.to_owned(),
            "-reconnect".to_owned(),
            "1".to_owned(),
            "-reconnect_streamed".to_owned(),
            "1".to_owned(),
            "-reconnect_delay_max".to_owned(),
            "2".to_owned(),
        ]
    } else {
        Vec::new()
    }
}

/// Maximum length of a forwarded client User-Agent.
const MAX_USER_AGENT_LEN: usize = 1024;

/// Whether the host-provided User-Agent can be passed to ffprobe/ffmpeg verbatim.
///
/// The value must stay byte-identical to what the client sent, so nothing is trimmed or
/// normalized; only control characters (unsafe as an argv entry) and oversized values are
/// rejected.
fn valid_user_agent(user_agent: &str) -> bool {
    !user_agent.is_empty()
        && user_agent.len() <= MAX_USER_AGENT_LEN
        && !user_agent.chars().any(char::is_control)
}

async fn run_ffprobe(url: &str, user_agent: &str) -> Result<MediaProbeResult, PluginRpcError> {
    let binary = ffprobe_binary()?;
    let mut child = Command::new(binary)
        .args([
            "-v",
            "error",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
        ])
        .args(network_args(url, user_agent))
        .arg(url)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| process_error())?;
    let mut stdout = child.stdout.take().ok_or_else(process_error)?;
    let mut stderr = child.stderr.take().ok_or_else(process_error)?;
    let output = timeout(FFPROBE_TIMEOUT, async {
        let (stdout_read, stderr_read, status) = tokio::try_join!(
            read_limited(&mut stdout, MAX_OUTPUT_BYTES, process_error, output_error),
            read_limited(&mut stderr, MAX_ERROR_BYTES, process_error, output_error),
            async { child.wait().await.map_err(|_| process_error()) },
        )?;
        Ok::<_, PluginRpcError>((status, stdout_read, stderr_read))
    })
    .await
    .map_err(|_| timeout_error())??;
    if !output.0.success() {
        return Err(classify_failure(&output.2, process_error));
    }
    parse_probe_json(&output.1).map_err(map_probe_error)
}

async fn run_ffprobe_duration(url: &str, user_agent: &str) -> Result<i64, PluginRpcError> {
    let binary = ffprobe_binary()?;
    let mut child = Command::new(binary)
        .args([
            "-v",
            "error",
            "-print_format",
            "json",
            "-show_entries",
            "format=duration",
        ])
        .args(network_args(url, user_agent))
        .arg(url)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| duration_process_error())?;
    let mut stdout = child.stdout.take().ok_or_else(duration_process_error)?;
    let mut stderr = child.stderr.take().ok_or_else(duration_process_error)?;
    let output = timeout(FFPROBE_TIMEOUT, async {
        let (stdout_read, stderr_read, status) = tokio::try_join!(
            read_limited(
                &mut stdout,
                64 * 1024,
                duration_process_error,
                duration_output_error,
            ),
            read_limited(
                &mut stderr,
                MAX_ERROR_BYTES,
                duration_process_error,
                duration_output_error,
            ),
            async { child.wait().await.map_err(|_| duration_process_error()) },
        )?;
        Ok::<_, PluginRpcError>((status, stdout_read, stderr_read))
    })
    .await
    .map_err(|_| timeout_error())??;
    if !output.0.success() {
        return Err(classify_failure(&output.2, duration_process_error));
    }
    parse_duration_probe(&output.1).ok_or_else(duration_error)
}

async fn run_ffmpeg_thumbnail(
    url: &str,
    timestamp: &str,
    user_agent: &str,
) -> Result<Vec<u8>, PluginRpcError> {
    let binary = ffmpeg_binary()?;
    let mut child = Command::new(binary)
        .args(["-hide_banner", "-loglevel", "error", "-nostdin"])
        .args(network_args(url, user_agent))
        .args([
            "-ss",
            timestamp,
            "-i",
            url,
            "-map",
            "0:v:0",
            "-frames:v",
            "1",
            "-an",
            "-vf",
            "scale='min(1024,iw)':-2",
            "-f",
            "image2pipe",
            "-vcodec",
            "mjpeg",
            "pipe:1",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| thumbnail_process_error())?;
    let mut stdout = child.stdout.take().ok_or_else(thumbnail_process_error)?;
    let mut stderr = child.stderr.take().ok_or_else(thumbnail_process_error)?;
    let output = timeout(FFMPEG_TIMEOUT, async {
        let (stdout_read, stderr_read, status) = tokio::try_join!(
            read_limited(
                &mut stdout,
                MAX_THUMBNAIL_BYTES,
                thumbnail_process_error,
                thumbnail_size_error,
            ),
            read_limited(
                &mut stderr,
                MAX_ERROR_BYTES,
                thumbnail_process_error,
                thumbnail_size_error,
            ),
            async { child.wait().await.map_err(|_| thumbnail_process_error()) },
        )?;
        Ok::<_, PluginRpcError>((status, stdout_read, stderr_read))
    })
    .await
    .map_err(|_| thumbnail_timeout_error())??;
    if !output.0.success() {
        return Err(classify_failure(&output.2, thumbnail_process_error));
    }
    if !is_valid_jpeg(&output.1) {
        return Err(thumbnail_output_error());
    }
    Ok(output.1)
}

async fn read_limited<R>(
    reader: &mut R,
    limit: usize,
    process_error: fn() -> PluginRpcError,
    output_error: fn() -> PluginRpcError,
) -> Result<Vec<u8>, PluginRpcError>
where
    R: AsyncRead + Unpin,
{
    let mut output = Vec::with_capacity(limit.min(64 * 1024));
    let mut limited = reader.take((limit as u64).saturating_add(1));
    limited
        .read_to_end(&mut output)
        .await
        .map_err(|_| process_error())?;
    if output.len() > limit {
        return Err(output_error());
    }
    Ok(output)
}

/// Maps ffprobe/ffmpeg stderr to a stable, URL-free error so operators can tell an
/// authorization problem from a missing file or a network failure.
fn classify_failure(stderr: &[u8], fallback: fn() -> PluginRpcError) -> PluginRpcError {
    let text = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    let (code, message) = if text.contains("401") || text.contains("unauthorized") {
        (
            "MEDIA_PROBE_HTTP_401",
            "media source rejected the request (HTTP 401)",
        )
    } else if text.contains("403") || text.contains("forbidden") {
        (
            "MEDIA_PROBE_HTTP_403",
            "media source rejected the request (HTTP 403)",
        )
    } else if text.contains("404") || text.contains("not found") {
        (
            "MEDIA_PROBE_HTTP_404",
            "media source was not found (HTTP 404)",
        )
    } else if text.contains("429") || text.contains("too many requests") {
        (
            "MEDIA_PROBE_HTTP_429",
            "media source is rate limiting requests (HTTP 429)",
        )
    } else if text.contains("protocol not found") || text.contains("unknown url scheme") {
        (
            "MEDIA_PROBE_UNSUPPORTED_PROTOCOL",
            "ffprobe does not support this protocol",
        )
    } else if text.contains("connection refused")
        || text.contains("connection timed out")
        || text.contains("name or service not known")
        || text.contains("could not resolve")
        || text.contains("failed to resolve")
        || text.contains("network is unreachable")
        || text.contains("input/output error")
    {
        (
            "MEDIA_PROBE_CONNECT_FAILED",
            "could not connect to the media source",
        )
    } else if text.contains("invalid data found") || text.contains("moov atom not found") {
        (
            "MEDIA_PROBE_INVALID_MEDIA",
            "media source is not a readable media file",
        )
    } else {
        return fallback();
    };
    PluginRpcError {
        code: code.to_owned(),
        message: message.to_owned(),
    }
}

fn ffprobe_binary() -> Result<PathBuf, PluginRpcError> {
    Ok(std::env::var_os("LUX_FFPROBE_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("ffprobe")))
}

fn ffmpeg_binary() -> Result<PathBuf, PluginRpcError> {
    Ok(std::env::var_os("LUX_FFMPEG_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("ffmpeg")))
}

fn invalid_url() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_PROBE_INVALID_URL".to_owned(),
        message: "media source URL is not allowed".to_owned(),
    }
}

fn process_error() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_PROBE_PROCESS_FAILED".to_owned(),
        message: "ffprobe could not inspect the media source".to_owned(),
    }
}

fn duration_process_error() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_PROBE_DURATION_FAILED".to_owned(),
        message: "ffprobe could not read media duration".to_owned(),
    }
}

fn duration_output_error() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_PROBE_DURATION_TOO_LARGE".to_owned(),
        message: "ffprobe duration output is too large".to_owned(),
    }
}

fn thumbnail_process_error() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_THUMBNAIL_PROCESS_FAILED".to_owned(),
        message: "ffmpeg could not create a thumbnail".to_owned(),
    }
}

fn thumbnail_timeout_error() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_THUMBNAIL_TIMEOUT".to_owned(),
        message: "thumbnail extraction timed out".to_owned(),
    }
}

fn thumbnail_size_error() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_THUMBNAIL_OUTPUT_TOO_LARGE".to_owned(),
        message: "thumbnail output is too large".to_owned(),
    }
}

fn thumbnail_output_error() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_THUMBNAIL_INVALID_OUTPUT".to_owned(),
        message: "ffmpeg returned an invalid JPEG thumbnail".to_owned(),
    }
}

fn duration_error() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_THUMBNAIL_DURATION_INVALID".to_owned(),
        message: "media duration is unavailable for thumbnail extraction".to_owned(),
    }
}

fn timeout_error() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_PROBE_TIMEOUT".to_owned(),
        message: "media probe timed out".to_owned(),
    }
}

fn output_error() -> PluginRpcError {
    PluginRpcError {
        code: "MEDIA_PROBE_OUTPUT_TOO_LARGE".to_owned(),
        message: "media probe output is too large".to_owned(),
    }
}

fn empty_media_result() -> MediaProbeResult {
    MediaProbeResult {
        container: None,
        source_size: None,
        duration_ticks: None,
        bitrate: None,
        streams: Vec::new(),
    }
}

fn parse_duration_probe(bytes: &[u8]) -> Option<i64> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    let duration = value.get("format")?.get("duration")?;
    if let Some(value) = duration.as_str() {
        parse_duration_ticks(value)
    } else {
        duration
            .as_f64()
            .and_then(|value| parse_duration_ticks(&value.to_string()))
    }
}

fn parse_duration_ticks(value: &str) -> Option<i64> {
    let value = value.trim();
    let (seconds, fraction) = value.split_once('.').unwrap_or((value, ""));
    if seconds.is_empty() || seconds.starts_with('-') {
        return None;
    }
    let seconds = seconds.parse::<i64>().ok()?;
    let fraction = fraction.chars().take(7).collect::<String>();
    if !fraction.chars().all(|value| value.is_ascii_digit()) {
        return None;
    }
    let fraction = format!("{fraction:0<7}").parse::<i64>().ok()?;
    seconds.checked_mul(TICKS_PER_SECOND)?.checked_add(fraction)
}

fn thumbnail_timestamp(duration_ticks: i64, position_percent: i64) -> Option<String> {
    if duration_ticks < 0 {
        return None;
    }
    let target = duration_ticks
        .checked_mul(position_percent)?
        .checked_div(100)?;
    let seconds = target / TICKS_PER_SECOND;
    let millis = (target % TICKS_PER_SECOND) / 10_000;
    Some(format!("{seconds}.{millis:03}"))
}

fn is_valid_jpeg(bytes: &[u8]) -> bool {
    bytes.len() >= 4
        && bytes.len() <= MAX_THUMBNAIL_BYTES
        && bytes.starts_with(&[0xff, 0xd8])
        && bytes.ends_with(&[0xff, 0xd9])
}

fn map_probe_error(error: ProbeError) -> PluginRpcError {
    let code = match error {
        ProbeError::OutputTooLarge => "MEDIA_PROBE_OUTPUT_TOO_LARGE",
        ProbeError::InvalidOutput(_) => "MEDIA_PROBE_INVALID_OUTPUT",
        ProbeError::Timeout => "MEDIA_PROBE_TIMEOUT",
        ProbeError::Io(_) | ProbeError::Exit { .. } => "MEDIA_PROBE_PROCESS_FAILED",
    };
    PluginRpcError {
        code: code.to_owned(),
        message: match code {
            "MEDIA_PROBE_OUTPUT_TOO_LARGE" => "media probe output is too large",
            "MEDIA_PROBE_INVALID_OUTPUT" => "ffprobe returned invalid media information",
            "MEDIA_PROBE_TIMEOUT" => "media probe timed out",
            _ => "ffprobe could not inspect the media source",
        }
        .to_owned(),
    }
}

fn rpc_result(result: MediaProbeResult, thumbnail: Option<Vec<u8>>) -> MediaProbeRpcResult {
    MediaProbeRpcResult {
        container: result.container,
        source_size: result.source_size,
        duration_ticks: result.duration_ticks,
        bitrate: result.bitrate,
        streams: result.streams.into_iter().map(rpc_stream).collect(),
        thumbnail_jpeg_base64: thumbnail.map(|value| BASE64.encode(value)),
    }
}

fn rpc_stream(stream: luxd::application::probe::MediaStreamResult) -> MediaProbeRpcStream {
    MediaProbeRpcStream {
        stream_index: stream.stream_index,
        stream_type: match stream.stream_type {
            StreamType::Video => MediaProbeRpcStreamType::Video,
            StreamType::Audio => MediaProbeRpcStreamType::Audio,
            StreamType::Subtitle => MediaProbeRpcStreamType::Subtitle,
        },
        codec: stream.codec,
        language: stream.language,
        title: stream.title,
        is_default: stream.is_default,
        is_forced: stream.is_forced,
        details: stream.details,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BASE64, HTTP_USER_AGENT, classify_failure, handle_method, network_args, process_error,
        valid_user_agent,
    };
    use base64::Engine as _;
    use serde_json::json;

    #[tokio::test]
    async fn emby_sync_media_info_returns_the_compatibility_probe_status() {
        let result = handle_method(
            "emby.sync_media_info",
            json!({
                "method": "POST",
                "path": "/Items/SyncMediaInfo",
                "query": "Path=%2F__mediatidy_probe_sync_media_info__.strm",
                "headers": {},
                "bodyBase64": ""
            }),
        )
        .await
        .expect("compatibility RPC should return a response");

        assert_eq!(result["statusCode"], 400);
        assert_eq!(result["headers"], json!({}));
        assert_eq!(result["bodyBase64"], "");
    }

    #[test]
    fn emby_sync_media_info_accepts_an_empty_real_media_query() {
        let result = super::sync_media_info(json!({
            "method": "POST",
            "path": "/Items/SyncMediaInfo",
            "query": "Path=%2Fmedia%2Fmovie.strm",
            "headers": {},
            "bodyBase64": ""
        }))
        .expect("real media query should return a response");

        assert_eq!(result["statusCode"], 200);
        assert_eq!(result["bodyBase64"], "");
    }

    #[test]
    fn emby_sync_media_info_accepts_a_valid_restore_bundle() {
        let body = json!([{
            "MediaSourceInfo": {
                "Container": "mkv",
                "RunTimeTicks": 120000000,
                "MediaStreams": [{"Type": "Video", "Index": 0, "Codec": "hevc"}]
            },
            "Chapters": [{"StartPositionTicks": 0, "Name": "Chapter 1", "MarkerType": "Chapter", "ChapterIndex": 0}]
        }]);
        let body_base64 = BASE64.encode(serde_json::to_vec(&body).expect("bundle JSON"));
        let result = super::sync_media_info(json!({
            "method": "POST",
            "path": "/Items/SyncMediaInfo",
            "query": "Path=%2Fmedia.strm",
            "hostCapabilities": ["media.info.import"],
            "headers": {},
            "bodyBase64": body_base64
        }))
        .expect("restore bundle should be accepted");

        assert_eq!(result["statusCode"], 200);
        assert_eq!(result["bodyBase64"], body_base64);
        assert_eq!(result["mediaInfoImport"]["target"]["path"], "/media.strm");
        assert_eq!(result["mediaInfoImport"]["media"]["container"], "mkv");
        assert_eq!(result["mediaInfoImport"]["chapters"][0]["chapterIndex"], 0);
    }

    #[test]
    fn emby_sync_media_info_prefers_id_when_path_is_also_present() {
        let body = json!([{
            "MediaSourceInfo": {
                "Container": "mkv",
                "RunTimeTicks": 120000000,
                "MediaStreams": [{"Type": "Video", "Index": 0, "Codec": "hevc"}]
            },
            "Chapters": []
        }]);
        let body_base64 = BASE64.encode(serde_json::to_vec(&body).expect("bundle JSON"));
        let result = super::sync_media_info(json!({
            "method": "POST",
            "path": "/Items/SyncMediaInfo",
            "query": "Id=media-id&Path=%2Fmedia.strm",
            "hostCapabilities": ["media.info.import"],
            "headers": {},
            "bodyBase64": body_base64
        }))
        .expect("Id takes precedence over Path per the Shenyi contract");

        assert_eq!(result["statusCode"], 200);
        assert_eq!(result["mediaInfoImport"]["target"]["itemId"], "media-id");
        assert!(result["mediaInfoImport"]["target"].get("path").is_none());
    }

    #[test]
    fn http_targets_get_player_like_network_options_and_others_do_not() {
        let args = network_args("HTTPS://cdn.example/v.mkv", HTTP_USER_AGENT);
        assert!(
            args.windows(2)
                .any(|pair| pair[0] == "-user_agent" && pair[1] == HTTP_USER_AGENT)
        );
        assert!(args.iter().any(|arg| arg == "-rw_timeout"));
        assert!(network_args("/mnt/media/v.mkv", HTTP_USER_AGENT).is_empty());
        assert!(network_args("ftp://nas/v.mkv", HTTP_USER_AGENT).is_empty());
    }

    #[test]
    fn client_user_agent_is_forwarded_byte_for_byte() {
        let user_agent =
            "Mozilla/5.0  (iPhone; CPU iPhone OS 17_0 like Mac OS X)  AppleWebKit/605.1.15";
        let args = network_args("http://cdn.example/v.mkv", user_agent);
        assert!(
            args.windows(2)
                .any(|pair| pair[0] == "-user_agent" && pair[1] == user_agent),
            "{args:?}"
        );
        assert!(valid_user_agent(user_agent));
        assert!(!valid_user_agent(""));
        assert!(!valid_user_agent("bad\nua"));
        assert!(!valid_user_agent(&"a".repeat(1025)));
    }

    #[test]
    fn stderr_is_classified_without_leaking_the_target() {
        let forbidden = classify_failure(
            b"https://secret.example/v?token=abc: Server returned 403 Forbidden",
            process_error,
        );
        assert_eq!(forbidden.code, "MEDIA_PROBE_HTTP_403");
        assert!(!forbidden.message.contains("secret"));
        assert_eq!(
            classify_failure(b"Connection refused", process_error).code,
            "MEDIA_PROBE_CONNECT_FAILED"
        );
        assert_eq!(
            classify_failure(b"something odd", process_error).code,
            "MEDIA_PROBE_PROCESS_FAILED"
        );
    }

    #[tokio::test]
    async fn hello_matches_manifest_capabilities_and_unknown_method_reports_unsupported() {
        let hello = super::handle_method("plugin.hello", serde_json::Value::Null)
            .await
            .expect("plugin.hello should succeed");
        assert_eq!(hello["id"], super::PLUGIN_ID);
        assert_eq!(
            hello["capabilities"],
            serde_json::json!(["media.probe", "emby.route", "media.info.import"])
        );

        let err = super::handle_method("unknown.method", serde_json::Value::Null)
            .await
            .expect_err("unknown method should fail");
        assert_eq!(err.code, "PLUGIN_UNSUPPORTED_METHOD");
    }
}
