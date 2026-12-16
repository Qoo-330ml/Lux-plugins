//! Bark push notification plugin (`org.lux.notifier.bark`).
//!
//! The Lux host owns the delivery queue, retries, persistence and logs; this process only turns one
//! `notification.send` request into one Bark `/push` call. The Bark device key is the per-destination
//! credential: it arrives exclusively through the RPC `secret` field and is never logged, never
//! returned in a result and never placed in a URL (Bark pushes carry it in the JSON body).
//!
//! Classification follows the host contract: `2xx` with `code == 200` is `DELIVERED`, a network
//! failure, a timeout (including one while reading the response body), `429` and `5xx` are
//! `RETRYABLE` (with `Retry-After` when Bark sends it), and every other `4xx`, an invalid
//! configuration, a rejected destination and an upstream business error are `FAILED`.
//!
//! The destination passes the shared SDK guard first: the host's `target.allowPrivateNetwork`
//! approval is forwarded unchanged, a private/loopback destination without that approval is
//! rejected, and the validated address is pinned into the request client against DNS rebinding.

use std::process::ExitCode;

use luxd::application::{
    notifier_plugin_sdk::{
        BoundedBodyError, DestinationGuardError, NOTIFIER_HTTP_TIMEOUT, NotifierIdentity,
        delivered, failed, guard_destination, outbound_http_client_from_env, parse_retry_after,
        pinned_http_client_from_env, read_bounded_body, render_event_text, result_from_http_status,
        retryable, run_notifier_with_identity,
    },
    plugin_protocol::{NotificationSendRpcRequest, NotificationSendRpcResult},
};
use reqwest::Url;
use serde_json::{Map, Value, json};

const PLUGIN_IDENTITY: NotifierIdentity = NotifierIdentity {
    id: "org.lux.notifier.bark",
    name: "Bark 推送",
};
/// Bark's public push server; used when a destination does not configure `serverUrl`.
const DEFAULT_SERVER_URL: &str = "https://api.day.app";
/// Upper bound of a Bark device key, matching the format Bark issues.
const MAX_DEVICE_KEY_CHARS: usize = 128;
/// Upper bound of the configured base URL and of an icon URL.
const MAX_URL_CHARS: usize = 2_048;
/// Upper bound of the short text settings (group, level, sound).
const MAX_TEXT_CHARS: usize = 64;
/// Upper bound of a Bark response body; the plugin only needs the small JSON status envelope.
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
/// Safe UTF-8 byte budget for Bark `title + body` so the full APNs payload stays under 4,096 bytes.
const MAX_APNS_TEXT_BYTES: usize = 3_200;
/// Maximum UTF-8 bytes allocated to the Bark `title` when enforcing [`MAX_APNS_TEXT_BYTES`].
const MAX_APNS_TITLE_BYTES: usize = 512;
/// The provider request identifier is informational and must stay bounded.
const MAX_PROVIDER_REQUEST_ID_CHARS: usize = 128;
/// The `level` values Bark accepts.
const BARK_LEVELS: [&str; 3] = ["active", "timeSensitive", "passive"];
/// The Bark success code inside a `2xx` response body.
const BARK_SUCCESS_CODE: i64 = 200;

#[tokio::main]
async fn main() -> ExitCode {
    if outbound_http_client_from_env().is_err() {
        // A broken proxy configuration is a process-level failure: refuse to serve deliveries with a
        // client that ignores the host proxy policy, and let the host report the plugin unavailable.
        eprintln!("bark notifier: outbound HTTP client is unavailable");
        return ExitCode::FAILURE;
    }
    match run_notifier_with_identity(PLUGIN_IDENTITY, deliver).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => {
            // The protocol loop failed on stdin/stdout. No request data is included on purpose.
            eprintln!("bark notifier: plugin protocol loop failed");
            ExitCode::FAILURE
        }
    }
}

/// Handles one `notification.send` request.
async fn deliver(request: NotificationSendRpcRequest) -> NotificationSendRpcResult {
    let device_key = match validate_device_key(request.secret.as_deref()) {
        Ok(device_key) => device_key,
        Err(code) => return rejected(code),
    };
    let target = match parse_target(&request.config) {
        Ok(target) => target,
        Err(error) => return rejected(error.code()),
    };
    // The host decides whether the destination may be private; the plugin never widens it.
    let guarded =
        match guard_destination(&target.push_url, allowed_private_network(&request.target)).await {
            Ok(guarded) => guarded,
            Err(error) => return guard_failure(error),
        };
    let client = match pinned_http_client_from_env(&guarded, NOTIFIER_HTTP_TIMEOUT) {
        Ok(client) => client,
        Err(_) => return retryable("provider_unavailable"),
    };

    let (title, body) = render_event_text(&request.event);
    let payload = push_payload(device_key, &target, title, body);

    let response = match client
        .post(guarded.url().clone())
        .json(&payload)
        .send()
        .await
    {
        Ok(response) => response,
        // A connection error or the client timeout is always worth another host attempt.
        Err(_) => return retryable("provider_unavailable"),
    };
    let status = response.status().as_u16();
    if !(200..300).contains(&status) {
        let retry_after = parse_retry_after(response.headers());
        eprintln!("bark notifier: upstream status {status}");
        return result_from_http_status(status, retry_after);
    }
    match read_bounded_body(response, MAX_RESPONSE_BYTES).await {
        Ok(body) => classify_push_body(&body),
        // A transport error or timeout while reading the body is transient, unlike an oversized or
        // unparsable body produced by a reachable server.
        Err(BoundedBodyError::Timeout | BoundedBodyError::Transport) => {
            retryable("provider_unavailable")
        }
        Err(BoundedBodyError::TooLarge) => rejected("provider_response_too_large"),
    }
}

/// Reads the host `allowPrivateNetwork` approval; an absent or non-boolean value means "not allowed".
fn allowed_private_network(target: &Value) -> bool {
    target
        .get("allowPrivateNetwork")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// Maps a destination guard rejection onto the delivery classification.
fn guard_failure(error: DestinationGuardError) -> NotificationSendRpcResult {
    eprintln!("bark notifier: destination rejected ({})", error.code());
    if error.is_retryable() {
        retryable(error.code())
    } else {
        failed(error.code())
    }
}

/// A validated Bark destination.
#[derive(Clone, Debug, Eq, PartialEq)]
struct BarkTarget {
    push_url: Url,
    group: Option<String>,
    level: &'static str,
    icon: Option<String>,
    sound: Option<String>,
}

/// A destination configuration the host must reject instead of retrying.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BarkConfigError {
    InvalidServerUrl,
    InvalidConfig,
}

impl BarkConfigError {
    fn code(self) -> &'static str {
        match self {
            Self::InvalidServerUrl => "invalid_server_url",
            Self::InvalidConfig => "invalid_config",
        }
    }
}

/// Validates the Bark device key without ever echoing it.
fn validate_device_key(secret: Option<&str>) -> Result<&str, &'static str> {
    let Some(key) = secret else {
        return Err("missing_secret");
    };
    let key = key.trim();
    if key.is_empty() {
        return Err("missing_secret");
    }
    let valid = key.chars().count() <= MAX_DEVICE_KEY_CHARS
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
    if !valid {
        return Err("invalid_secret");
    }
    Ok(key)
}

/// Reads the non-secret destination settings from the host `providerConfig`.
fn parse_target(config: &Value) -> Result<BarkTarget, BarkConfigError> {
    let config = config.as_object().ok_or(BarkConfigError::InvalidConfig)?;
    let server_url = match config.get("serverUrl") {
        None | Some(Value::Null) => DEFAULT_SERVER_URL.to_owned(),
        Some(Value::String(value)) => value.trim().to_owned(),
        Some(_) => return Err(BarkConfigError::InvalidServerUrl),
    };
    let base_url = if server_url.is_empty() {
        DEFAULT_SERVER_URL.to_owned()
    } else {
        server_url
    };
    let base_url = validate_base_url(&base_url)?;
    let group = bounded_text(config, "group", MAX_TEXT_CHARS)?;
    let level = match bounded_text(config, "level", MAX_TEXT_CHARS)? {
        None => "active",
        Some(level) => BARK_LEVELS
            .into_iter()
            .find(|candidate| *candidate == level)
            .ok_or(BarkConfigError::InvalidConfig)?,
    };
    let icon = bounded_text(config, "icon", MAX_URL_CHARS)?
        .map(|icon| validate_icon_url(&icon))
        .transpose()?;
    let sound = bounded_text(config, "sound", MAX_TEXT_CHARS)?;
    let push_url =
        Url::parse(&format!("{base_url}/push")).map_err(|_| BarkConfigError::InvalidServerUrl)?;
    Ok(BarkTarget {
        push_url,
        group,
        level,
        icon,
        sound,
    })
}

/// Reads one optional plain-text setting and bounds it.
fn bounded_text(
    config: &Map<String, Value>,
    key: &str,
    max_chars: usize,
) -> Result<Option<String>, BarkConfigError> {
    let value = match config.get(key) {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::String(value)) => value.trim(),
        Some(_) => return Err(BarkConfigError::InvalidConfig),
    };
    if value.is_empty() {
        return Ok(None);
    }
    if value.chars().count() > max_chars || value.chars().any(char::is_control) {
        return Err(BarkConfigError::InvalidConfig);
    }
    Ok(Some(value.to_owned()))
}

/// Validates the configured base URL and drops a trailing slash.
fn validate_base_url(raw: &str) -> Result<String, BarkConfigError> {
    if raw.chars().count() > MAX_URL_CHARS || raw.chars().any(char::is_control) {
        return Err(BarkConfigError::InvalidServerUrl);
    }
    let url = Url::parse(raw).map_err(|_| BarkConfigError::InvalidServerUrl)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(BarkConfigError::InvalidServerUrl);
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

/// Validates an optional Bark icon URL.
fn validate_icon_url(raw: &str) -> Result<String, BarkConfigError> {
    if raw.chars().count() > MAX_URL_CHARS || raw.chars().any(char::is_control) {
        return Err(BarkConfigError::InvalidConfig);
    }
    let url = Url::parse(raw).map_err(|_| BarkConfigError::InvalidConfig)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(BarkConfigError::InvalidConfig);
    }
    Ok(url.as_str().to_owned())
}

fn truncate_utf8_with_ellipsis(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    const ELLIPSIS: &str = "…";
    let budget = max_bytes.saturating_sub(ELLIPSIS.len());
    let mut end = budget.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut truncated = text[..end].to_owned();
    truncated.push_str(ELLIPSIS);
    truncated
}

/// Builds the Bark `/push` JSON body. The device key travels here, never in the URL.
fn push_payload(device_key: &str, target: &BarkTarget, title: String, body: String) -> Value {
    let title = truncate_utf8_with_ellipsis(&title, MAX_APNS_TITLE_BYTES);
    let remaining_body_bytes = MAX_APNS_TEXT_BYTES.saturating_sub(title.len());
    let body = truncate_utf8_with_ellipsis(&body, remaining_body_bytes);
    let mut payload = Map::new();
    payload.insert("device_key".to_owned(), json!(device_key));
    payload.insert("title".to_owned(), json!(title));
    payload.insert("body".to_owned(), json!(body));
    payload.insert("level".to_owned(), json!(target.level));
    if let Some(group) = target.group.as_deref() {
        payload.insert("group".to_owned(), json!(group));
    }
    if let Some(icon) = target.icon.as_deref() {
        payload.insert("icon".to_owned(), json!(icon));
    }
    if let Some(sound) = target.sound.as_deref() {
        payload.insert("sound".to_owned(), json!(sound));
    }
    Value::Object(payload)
}

/// Maps the Bark JSON envelope onto a delivery classification.
fn classify_push_body(body: &[u8]) -> NotificationSendRpcResult {
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return rejected("invalid_response");
    };
    let Some(code) = value.get("code").and_then(Value::as_i64) else {
        return rejected("invalid_response");
    };
    if code != BARK_SUCCESS_CODE {
        // Only the numeric code is propagated: the upstream message is untrusted free text.
        let code_str = format!("bark_code_{code}");
        if matches!(code, 408 | 425 | 429 | 500..=599) {
            eprintln!("bark notifier: transient upstream business code ({code_str})");
            return retryable(&code_str);
        }
        return rejected(&code_str);
    }
    let mut result = delivered();
    result.provider_request_id = value
        .get("timestamp")
        .and_then(json_text)
        .filter(|timestamp| timestamp.chars().count() <= MAX_PROVIDER_REQUEST_ID_CHARS);
    result
}

/// Reads a short JSON scalar as text without trusting it as a number.
fn json_text(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        _ => None,
    }
}

/// Logs a rejection with its stable code only.
fn rejected(code: &str) -> NotificationSendRpcResult {
    eprintln!("bark notifier: delivery rejected ({code})");
    failed(code)
}

#[cfg(test)]
mod tests {
    use luxd::application::plugin_protocol::NotificationSendStatus;
    use serde_json::json;

    use super::{
        BarkConfigError, DEFAULT_SERVER_URL, MAX_APNS_TEXT_BYTES, classify_push_body,
        parse_retry_after, parse_target, push_payload, validate_device_key,
    };

    #[test]
    fn normalizes_the_bark_base_url_and_defaults() {
        let target = parse_target(&json!({})).expect("the default target must be valid");
        assert_eq!(
            target.push_url.as_str(),
            format!("{DEFAULT_SERVER_URL}/push")
        );
        assert_eq!(target.level, "active");
        assert_eq!(target.group, None);

        let target = parse_target(&json!({"serverUrl": " http://127.0.0.1:8080/bark/ "}))
            .expect("a trailing slash must be dropped");
        assert_eq!(target.push_url.as_str(), "http://127.0.0.1:8080/bark/push");

        let target = parse_target(&json!({"serverUrl": "", "level": "passive"}))
            .expect("an empty serverUrl must fall back to the public server");
        assert_eq!(
            target.push_url.as_str(),
            format!("{DEFAULT_SERVER_URL}/push")
        );
        assert_eq!(target.level, "passive");
    }

    #[test]
    fn rejects_unsafe_or_unknown_target_settings() {
        for config in [
            json!({"serverUrl": "ftp://example.invalid"}),
            json!({"serverUrl": "https://user:secret@example.invalid"}),
            json!({"serverUrl": "https://example.invalid/?token=abc"}),
            json!({"serverUrl": "https://example.invalid/#fragment"}),
            json!({"serverUrl": 42}),
        ] {
            assert_eq!(
                parse_target(&config),
                Err(BarkConfigError::InvalidServerUrl),
                "unexpected classification for {config}"
            );
        }
        for config in [
            json!({"level": "loud"}),
            json!({"group": "g".repeat(65)}),
            json!({"icon": "javascript:alert(1)"}),
            json!({"icon": "ftp://example.invalid/icon.png"}),
            json!({"sound": {"name": "bell"}}),
        ] {
            assert_eq!(
                parse_target(&config),
                Err(BarkConfigError::InvalidConfig),
                "unexpected classification for {config}"
            );
        }
    }

    #[test]
    fn validates_the_device_key_format() {
        assert_eq!(validate_device_key(None), Err("missing_secret"));
        assert_eq!(validate_device_key(Some("  ")), Err("missing_secret"));
        assert_eq!(
            validate_device_key(Some("device key")),
            Err("invalid_secret")
        );
        assert_eq!(
            validate_device_key(Some("device/key")),
            Err("invalid_secret")
        );
        assert_eq!(
            validate_device_key(Some(&"a".repeat(129))),
            Err("invalid_secret")
        );
        assert_eq!(
            validate_device_key(Some("device_key-1")),
            Ok("device_key-1")
        );
    }

    #[test]
    fn parses_retry_after_headers_and_rejects_negative_or_past_values() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static(" 30 "),
        );
        assert_eq!(parse_retry_after(&headers), Some(30));

        headers.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static("-10"),
        );
        assert_eq!(parse_retry_after(&headers), None);

        headers.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static("Wed, 21 Oct 2015 07:28:00 GMT"),
        );
        assert_eq!(parse_retry_after(&headers), None);
    }

    #[test]
    fn transient_bark_business_codes_are_retryable_and_long_chinese_body_stays_under_apns_budget() {
        let rate_limited = classify_push_body(br#"{"code":429,"message":"slow down"}"#);
        assert_eq!(rate_limited.status, NotificationSendStatus::Retryable);
        assert_eq!(rate_limited.error_code.as_deref(), Some("bark_code_429"));

        let bad_req = classify_push_body(br#"{"code":400,"message":"bad key"}"#);
        assert_eq!(bad_req.status, NotificationSendStatus::Failed);
        assert_eq!(bad_req.error_code.as_deref(), Some("bark_code_400"));

        let target = parse_target(&json!({})).expect("default target");
        let payload = push_payload(
            "device-key-1",
            &target,
            "标".repeat(300),
            "正".repeat(2_000),
        );
        let title_bytes = payload["title"].as_str().expect("title").len();
        let body_bytes = payload["body"].as_str().expect("body").len();
        assert!(title_bytes + body_bytes <= MAX_APNS_TEXT_BYTES);
        assert!(payload["body"].as_str().expect("body").ends_with('…'));
    }
}
