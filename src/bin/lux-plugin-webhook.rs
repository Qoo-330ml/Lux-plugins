use std::{
    net::IpAddr,
    time::{SystemTime, UNIX_EPOCH},
};

use hmac::{Hmac, Mac};
use luxd::application::{
    ip_policy,
    notifier_plugin_sdk::{
        DestinationGuardError, NOTIFIER_HTTP_TIMEOUT, NotifierIdentity, classify_transport_error,
        failed, guard_destination, parse_retry_after, pinned_http_client_from_env,
        read_bounded_body, result_from_http_status, retryable, run_notifier_with_identity,
    },
    plugin_protocol::{
        NotificationSendRpcRequest, NotificationSendRpcResult, NotificationSendStatus,
    },
    remote_url_policy,
};
use reqwest::{StatusCode, Url, header::HeaderValue};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::Sha256;

const PLUGIN_ID: &str = "org.lux.webhook";
const PLUGIN_NAME: &str = "Webhook 通知器";
const PLUGIN_IDENTITY: NotifierIdentity = NotifierIdentity {
    id: PLUGIN_ID,
    name: PLUGIN_NAME,
};
const MAX_URL_LENGTH: usize = 2048;
const MAX_SECRET_LENGTH: usize = 256;
const MAX_PAYLOAD_BYTES: usize = 256 * 1024;
const MAX_RESPONSE_DRAIN_BYTES: usize = 4 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PayloadFormat {
    Lux,
    Emby,
}

impl PayloadFormat {
    fn parse(value: Option<&str>) -> Result<Self, &'static str> {
        match value.unwrap_or("LUX").trim().to_ascii_uppercase().as_str() {
            "LUX" => Ok(Self::Lux),
            "EMBY" => Ok(Self::Emby),
            _ => Err("invalid_config"),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WebhookConfig {
    #[serde(default)]
    payload_format: Option<String>,
    #[serde(default)]
    url: Option<String>,
    #[serde(rename = "bodyTemplate", default)]
    _body_template: Option<String>,
}

#[derive(Debug)]
enum WebhookUrlError {
    Invalid,
    Scheme,
    Credentials,
    Fragment,
    MissingHost,
    PrivateNetwork,
    DangerousAddress,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_notifier_with_identity(PLUGIN_IDENTITY, deliver).await?;
    Ok(())
}

async fn deliver(request: NotificationSendRpcRequest) -> NotificationSendRpcResult {
    let secret = match validate_secret(request.secret.as_deref()) {
        Ok(secret) => secret,
        Err(code) => return failed(code),
    };
    let config: WebhookConfig = match serde_json::from_value(request.config.clone()) {
        Ok(config) => config,
        Err(_) => return failed("invalid_config"),
    };
    let format = match PayloadFormat::parse(config.payload_format.as_deref()) {
        Ok(format) => format,
        Err(code) => return failed(code),
    };
    let payload = match build_payload(&request.event, format) {
        Ok(payload) => payload,
        Err(code) => return failed(code),
    };
    let body = match serde_json::to_vec(&payload) {
        Ok(body) => body,
        Err(_) => return failed("invalid_payload"),
    };
    if body.len() > MAX_PAYLOAD_BYTES {
        return failed("payload_too_large");
    }
    let event_id = match event_header_value(&request.event, "eventId") {
        Ok(value) => value,
        Err(code) => return failed(code),
    };
    let event_type = match event_header_value(&request.event, "eventType") {
        Ok(value) => value,
        Err(code) => return failed(code),
    };

    let allow_private_network = request
        .target
        .get("allowPrivateNetwork")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    // Prefer the host-approved `target.url` so legacy `config.url` can never silently hijack
    // `target.allowPrivateNetwork` approval.
    let target_url = request
        .target
        .get("url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| {
            config
                .url
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
        });
    let Some(target_url) = target_url else {
        return failed("invalid_destination_url");
    };
    let template_values = match build_payload(&request.event, PayloadFormat::Lux) {
        Ok(values) => values,
        Err(code) => return failed(code),
    };
    let rendered_url = match render_url_template(target_url, &template_values) {
        Ok(url) => url,
        Err(code) => return failed(code),
    };
    let url = match validate_webhook_url(&rendered_url, allow_private_network) {
        Ok(url) => url,
        Err(WebhookUrlError::PrivateNetwork | WebhookUrlError::DangerousAddress) => {
            return failed("destination_not_allowed");
        }
        Err(_) => return failed("invalid_destination_url"),
    };
    let guarded = match guard_destination(&url, allow_private_network).await {
        Ok(guarded) => guarded,
        Err(error) => return guard_failure(error),
    };
    let client = match pinned_http_client_from_env(&guarded, NOTIFIER_HTTP_TIMEOUT) {
        Ok(client) => client,
        Err(_) => return retryable("provider_unavailable"),
    };

    let timestamp = unix_now().to_string();
    let response = match client
        .post(guarded.url().clone())
        .header("Content-Type", "application/json")
        .header("X-Lux-Event-Id", event_id)
        .header("X-Lux-Event-Type", event_type)
        .header("X-Lux-Timestamp", &timestamp)
        .header(
            "X-Lux-Signature",
            canonical_signature(secret, &timestamp, &body),
        )
        .body(body)
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) => return retryable(classify_transport_error(&error)),
    };
    let status = response.status();
    let retry_after = parse_retry_after(response.headers());
    let provider_request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| value.len() <= 256 && !value.chars().any(char::is_control))
        .map(str::to_owned);
    // Drain a small response body so HTTP/1.1 keep-alive connections can be reused cleanly.
    let _ = read_bounded_body(response, MAX_RESPONSE_DRAIN_BYTES).await;

    let mut result = notification_result(status, retry_after);
    if result.status == NotificationSendStatus::Delivered {
        result.provider_request_id = provider_request_id;
    }
    result
}

fn guard_failure(error: DestinationGuardError) -> NotificationSendRpcResult {
    if error.is_retryable() {
        retryable(error.code())
    } else {
        failed(error.code())
    }
}

fn build_payload(event: &Value, format: PayloadFormat) -> Result<Value, &'static str> {
    let object = event.as_object().ok_or("invalid_event")?;
    let event_type = event_string(event, "eventType")?;
    let data = object
        .get("data")
        .and_then(Value::as_object)
        .ok_or("invalid_event")?;
    if format == PayloadFormat::Lux {
        let mut payload = Map::new();
        for key in [
            "schemaVersion",
            "eventId",
            "eventType",
            "occurredAt",
            "serverId",
        ] {
            let value = object.get(key).ok_or("invalid_event")?;
            payload.insert(key.to_owned(), value.clone());
        }
        for (key, value) in data {
            if event_field_allowed(event_type, key) {
                payload.insert(key.clone(), value.clone());
            }
        }
        return Ok(Value::Object(payload));
    }
    // The host builds the Emby object once for every Emby-compatible target; forward it unchanged so
    // the plugin never re-renders payload text. The mapping below is only a fallback for older hosts.
    if let Some(emby) = data.get("emby").filter(|value| value.is_object()) {
        return Ok(emby.clone());
    }
    let mut payload = Map::from_iter([
        ("Event".to_owned(), json!(emby_event_name(event_type))),
        (
            "EventId".to_owned(),
            object.get("eventId").cloned().ok_or("invalid_event")?,
        ),
        (
            "Timestamp".to_owned(),
            object.get("occurredAt").cloned().ok_or("invalid_event")?,
        ),
        (
            "Server".to_owned(),
            json!({"Id": object.get("serverId").cloned().ok_or("invalid_event")?}),
        ),
    ]);
    let mappings = [
        ("source", "Source", false),
        ("title", "Title", false),
        ("content", "Content", false),
        ("body", "Body", false),
        ("timestamp", "NotificationTimestamp", false),
        ("itemId", "Item", true),
        ("playSessionId", "PlaySessionId", false),
        ("mediaSourceId", "MediaSourceId", false),
        ("positionTicks", "PositionTicks", false),
        ("durationTicks", "RunTimeTicks", false),
        ("isPaused", "IsPaused", false),
        ("client", "Client", false),
        ("deviceName", "DeviceName", false),
        ("deviceType", "DeviceType", false),
        ("clientVersion", "ApplicationVersion", false),
        ("state", "PlaybackState", false),
        ("libraryId", "LibraryId", false),
        ("jobId", "JobId", false),
        ("status", "Status", false),
        ("errorCode", "ErrorCode", false),
    ];
    for (source, target, is_item) in mappings {
        if let Some(value) = data
            .get(source)
            .filter(|_| event_field_allowed(event_type, source))
        {
            if is_item {
                payload.insert(target.to_owned(), json!({"Id": value}));
            } else {
                payload.insert(target.to_owned(), value.clone());
            }
        }
    }
    Ok(Value::Object(payload))
}

/// Template placeholders that carry free-form notification text and may safely be truncated on
/// UTF-8 character boundaries when percent-encoding would push a rendered URL past `MAX_URL_LENGTH`.
/// Ordered from highest preservation priority (`title`) to lowest (`body`).
const LONG_TEXT_TEMPLATE_KEYS: &[&str] = &["title", "overview", "content", "body"];

fn render_url_template(template: &str, readable: &Value) -> Result<String, &'static str> {
    let object = readable.as_object().ok_or("invalid_event")?;
    let mut rendered = template.to_owned();

    // 1. Replace all fixed / short fields first so only free-form long text placeholders remain.
    for (key, value) in object {
        if LONG_TEXT_TEMPLATE_KEYS.contains(&key.as_str()) {
            continue;
        }
        let raw = value_to_template_string(value);
        for placeholder in [format!("{{{{{key}}}}}"), format!("{{{key}}}")] {
            if rendered.contains(&placeholder) {
                let encoded = encode_template_value(&raw);
                rendered = rendered.replace(&placeholder, &encoded);
            }
        }
    }

    // 2. Collect active long-text fields present in the template.
    let mut active_long: Vec<(&str, String, Vec<String>, usize)> = Vec::new();
    for &key in LONG_TEXT_TEMPLATE_KEYS {
        let Some(value) = object.get(key) else {
            continue;
        };
        let placeholders: Vec<String> = [format!("{{{{{key}}}}}"), format!("{{{key}}}")]
            .into_iter()
            .filter(|placeholder| rendered.contains(placeholder.as_str()))
            .collect();
        if placeholders.is_empty() {
            continue;
        }
        let occurrences: usize = placeholders
            .iter()
            .map(|placeholder| rendered.matches(placeholder.as_str()).count())
            .sum();
        active_long.push((
            key,
            value_to_template_string(value),
            placeholders,
            occurrences,
        ));
    }

    if !active_long.is_empty() {
        let placeholder_bytes: usize = active_long
            .iter()
            .flat_map(|(_, _, placeholders, _)| placeholders.iter())
            .map(|placeholder| rendered.matches(placeholder.as_str()).count() * placeholder.len())
            .sum();
        let static_len = rendered.len().saturating_sub(placeholder_bytes);
        if static_len > MAX_URL_LENGTH {
            return Err("invalid_destination_url");
        }
        let mut remaining_budget = MAX_URL_LENGTH - static_len;

        // Fast path: if every long-text value fits verbatim, substitute without truncation.
        let encoded_values: Vec<String> = active_long
            .iter()
            .map(|(_, raw, _, _)| encode_template_value(raw))
            .collect();
        let total_encoded_bytes: usize = active_long
            .iter()
            .zip(&encoded_values)
            .map(|((_, _, _, occurrences), encoded)| occurrences.saturating_mul(encoded.len()))
            .sum();

        if total_encoded_bytes <= remaining_budget {
            for ((_, _, placeholders, _), encoded) in active_long.iter().zip(&encoded_values) {
                for placeholder in placeholders {
                    rendered = rendered.replace(placeholder.as_str(), encoded);
                }
            }
        } else {
            let active_count = active_long.len();
            for (index, ((_, raw, placeholders, occurrences), full_encoded)) in
                active_long.iter().zip(&encoded_values).enumerate()
            {
                let remaining_fields = active_count - index;
                let max_for_field = if remaining_fields == 1 {
                    remaining_budget
                } else {
                    // Protect earlier high-priority fields (e.g. `title`) while reserving at least
                    // half of the remaining budget for subsequent long fields (e.g. `body`).
                    let fair_share = remaining_budget / 2;
                    let needed = occurrences.saturating_mul(full_encoded.len());
                    needed.min(fair_share)
                };
                let per_occurrence = max_for_field / (*occurrences).max(1);
                let encoded = if full_encoded.len() <= per_occurrence {
                    full_encoded.clone()
                } else {
                    encode_template_value_truncated(raw, per_occurrence)
                };
                remaining_budget =
                    remaining_budget.saturating_sub(occurrences.saturating_mul(encoded.len()));
                for placeholder in placeholders {
                    rendered = rendered.replace(placeholder.as_str(), &encoded);
                }
            }
        }
    }

    if rendered.len() > MAX_URL_LENGTH {
        return Err("invalid_destination_url");
    }
    Ok(rendered)
}

fn value_to_template_string(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

fn encode_template_value(value: &str) -> String {
    if value == "." || value == ".." {
        value.replace('.', "%2E")
    } else {
        percent_encode(value)
    }
}

fn encode_template_value_truncated(value: &str, max_encoded_bytes: usize) -> String {
    if value == "." || value == ".." {
        let encoded = value.replace('.', "%2E");
        return if encoded.len() <= max_encoded_bytes {
            encoded
        } else {
            String::new()
        };
    }
    let full = percent_encode(value);
    if full.len() <= max_encoded_bytes {
        return full;
    }
    const UNICODE_ELLIPSIS: &str = "%E2%80%A6";
    const ASCII_ELLIPSIS: &str = "...";
    let ellipsis = if max_encoded_bytes >= UNICODE_ELLIPSIS.len() {
        UNICODE_ELLIPSIS
    } else if max_encoded_bytes >= ASCII_ELLIPSIS.len() {
        ASCII_ELLIPSIS
    } else {
        ""
    };
    let prefix_budget = max_encoded_bytes.saturating_sub(ellipsis.len());
    let mut encoded = String::with_capacity(max_encoded_bytes);
    for ch in value.chars() {
        let mut buf = [0_u8; 4];
        let ch_bytes = ch.encode_utf8(&mut buf).as_bytes();
        let ch_encoded_len: usize = ch_bytes
            .iter()
            .map(|byte| if is_unreserved_url_byte(*byte) { 1 } else { 3 })
            .sum();
        if encoded.len().saturating_add(ch_encoded_len) > prefix_budget {
            break;
        }
        for &byte in ch_bytes {
            push_percent_encoded_byte(&mut encoded, byte);
        }
    }
    encoded.push_str(ellipsis);
    encoded
}

fn is_unreserved_url_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

fn push_percent_encoded_byte(output: &mut String, byte: u8) {
    if is_unreserved_url_byte(byte) {
        output.push(byte as char);
    } else {
        output.push_str(&format!("%{byte:02X}"));
    }
}

fn percent_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for &byte in value.as_bytes() {
        push_percent_encoded_byte(&mut encoded, byte);
    }
    encoded
}

fn event_string<'a>(event: &'a Value, key: &str) -> Result<&'a str, &'static str> {
    event
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= 256)
        .ok_or("invalid_event")
}

fn event_header_value(event: &Value, key: &str) -> Result<HeaderValue, &'static str> {
    let raw = event_string(event, key)?;
    HeaderValue::from_str(raw).map_err(|_| "invalid_event")
}

fn event_field_allowed(event_type: &str, key: &str) -> bool {
    match key {
        "source" | "title" | "content" | "body" | "timestamp" => true,
        "libraryId" | "libraryName" | "jobId" | "jobType" | "status" | "processedCount"
        | "totalCount" | "errorCode" => matches!(
            event_type,
            "MEDIA_ADDED"
                | "MEDIA_REMOVED"
                | "SCAN_COMPLETED"
                | "SCAN_FAILED"
                | "METADATA_UPDATED"
                | "JOB_FAILED"
        ),
        "addedCount" => event_type == "MEDIA_ADDED",
        "removedCount" | "sourceId" | "deletedFileCount" => event_type == "MEDIA_REMOVED",
        "itemId"
        | "itemName"
        | "itemNameParent"
        | "itemNameGrandparent"
        | "itemType"
        | "seriesTitle"
        | "seasonNumber"
        | "seriesSeasonCount"
        | "indexNumber"
        | "parentIndexNumber" => matches!(
            event_type,
            "MEDIA_ADDED"
                | "MEDIA_REMOVED"
                | "METADATA_UPDATED"
                | "PLAYBACK_STARTED"
                | "PLAYBACK_PAUSED"
                | "PLAYBACK_PROGRESS"
                | "PLAYBACK_STOPPED"
        ),
        "mode" | "candidateCount" => matches!(event_type, "METADATA_UPDATED" | "JOB_FAILED"),
        "test" => event_type == "JOB_FAILED",
        "itemTitle" | "userName" | "container" | "size" | "bitrate" | "overview" | "playMethod"
        | "resumed" | "mediaSourceId" | "playSessionId" | "state" | "positionTicks"
        | "durationTicks" | "durationSeconds" | "isPaused" | "client" | "deviceName"
        | "deviceType" | "clientVersion" => {
            matches!(
                event_type,
                "PLAYBACK_STARTED" | "PLAYBACK_PAUSED" | "PLAYBACK_PROGRESS" | "PLAYBACK_STOPPED"
            )
        }
        "remoteIp" => event_type == "PLAYBACK_STOPPED",
        _ => false,
    }
}

fn emby_event_name(event_type: &str) -> &'static str {
    match event_type {
        "MEDIA_ADDED" => "library.new",
        "MEDIA_REMOVED" => "library.deleted",
        "SCAN_COMPLETED" | "SCAN_FAILED" | "JOB_FAILED" => "system.notification",
        "METADATA_UPDATED" => "item.updated",
        "PLAYBACK_STARTED" => "playback.start",
        "PLAYBACK_PAUSED" => "playback.pause",
        "PLAYBACK_PROGRESS" => "playback.progress",
        "PLAYBACK_STOPPED" => "playback.stop",
        _ => "system.notification",
    }
}

fn validate_secret(secret: Option<&str>) -> Result<&str, &'static str> {
    let secret = secret
        .filter(|value| !value.is_empty())
        .ok_or("missing_secret")?;
    if !(16..=MAX_SECRET_LENGTH).contains(&secret.len()) || secret.chars().any(char::is_control) {
        return Err("invalid_secret");
    }
    Ok(secret)
}

fn canonical_signature(secret: &str, timestamp: &str, body: &[u8]) -> String {
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) else {
        return "sha256=".to_owned();
    };
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    let mut signature = String::from("sha256=");
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(signature, "{byte:02x}");
    }
    signature
}

fn validate_webhook_url(value: &str, allow_private_network: bool) -> Result<Url, WebhookUrlError> {
    let trimmed = value.trim();
    if trimmed.len() > MAX_URL_LENGTH || trimmed.chars().any(char::is_control) {
        return Err(WebhookUrlError::Invalid);
    }
    let url = Url::parse(trimmed).map_err(|_| WebhookUrlError::Invalid)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(WebhookUrlError::Scheme);
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(WebhookUrlError::Credentials);
    }
    if url.fragment().is_some() {
        return Err(WebhookUrlError::Fragment);
    }
    let raw_host = url.host_str().ok_or(WebhookUrlError::MissingHost)?;
    let bare_host = raw_host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(raw_host);
    let normalized_host = bare_host.trim_end_matches('.').to_ascii_lowercase();
    if normalized_host == "metadata.google.internal"
        || normalized_host.ends_with(".metadata.google.internal")
    {
        return Err(WebhookUrlError::DangerousAddress);
    }
    if (normalized_host == "localhost"
        || normalized_host.ends_with(".localhost")
        || normalized_host.ends_with(".local")
        || normalized_host.ends_with(".internal")
        || normalized_host.ends_with(".home.arpa"))
        && !allow_private_network
    {
        return Err(WebhookUrlError::PrivateNetwork);
    }
    if let Ok(address) = bare_host.parse::<IpAddr>() {
        if ip_policy::is_dangerous_address(address) {
            return Err(WebhookUrlError::DangerousAddress);
        }
        let private = ip_policy::is_private_address(address);
        if !private && remote_url_policy::is_private_or_reserved(address) {
            return Err(WebhookUrlError::DangerousAddress);
        }
        if private && !allow_private_network {
            return Err(WebhookUrlError::PrivateNetwork);
        }
    }
    Ok(url)
}

fn notification_result(
    status: StatusCode,
    retry_after_seconds: Option<i64>,
) -> NotificationSendRpcResult {
    result_from_http_status(status.as_u16(), retry_after_seconds)
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_secs() as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lux_payload_flattens_the_provider_neutral_event() {
        let payload = build_payload(&event(), PayloadFormat::Lux).expect("payload");

        assert_eq!(payload["schemaVersion"], 1);
        assert_eq!(payload["eventType"], "MEDIA_ADDED");
        assert_eq!(payload["data"], Value::Null);
        assert_eq!(payload["libraryId"], "library-1");
        assert!(payload.get("secret").is_none());
    }

    #[test]
    fn emby_payload_forwards_the_host_built_object() {
        let mut event = playback_event();
        event["data"]["emby"] = json!({
            "Event": "playback.start",
            "Title": "alice 在 Chrome 上开始播放 示例电影",
            "Item": {"Id": "1", "Path": "/media/movies/示例电影.mkv"}
        });
        let payload = build_payload(&event, PayloadFormat::Emby).expect("payload");
        assert_eq!(payload, event["data"]["emby"]);
    }

    #[test]
    fn lux_payload_never_carries_the_emby_object() {
        let mut event = playback_event();
        event["data"]["emby"] = json!({"Event": "playback.start"});
        let payload = build_payload(&event, PayloadFormat::Lux).expect("payload");
        assert!(payload.get("emby").is_none());
    }

    #[test]
    fn emby_payload_uses_stable_event_mapping() {
        let payload = build_payload(&event(), PayloadFormat::Emby).expect("payload");

        assert_eq!(payload["Event"], "library.new");
        assert_eq!(payload["EventId"], "event-1");
        assert_eq!(payload["LibraryId"], "library-1");
        assert!(payload.get("data").is_none());
    }

    #[test]
    fn signature_is_timestamp_bound_and_hex_encoded() {
        assert_eq!(
            canonical_signature("secret", "1700000000", b"{}"),
            "sha256=b8569b78799ff9e3cbff0fc2d63a33a2b57f3282abd07c37ae5e8e7d79a5f163"
        );
    }

    #[test]
    fn webhook_url_accepts_platform_query_parameters_but_rejects_credentials() {
        assert!(validate_webhook_url("http://127.0.0.1:8787/hook", false).is_err());
        assert!(validate_webhook_url("http://127.0.0.1:8787/hook", true).is_ok());
        assert!(validate_webhook_url("ftp://example.com/hook", true).is_err());
        // 钉钉、企业微信等平台的 webhook 地址以 access_token 等参数名承载目标校验值。
        assert!(
            validate_webhook_url(
                "https://oapi.dingtalk.com/robot/send?access_token=abc123",
                true
            )
            .is_ok()
        );
        assert!(validate_webhook_url("https://example.com/hook?token=secret", true).is_ok());
        // 明文凭据与 fragment 仍然必须拒绝。
        assert!(validate_webhook_url("https://user:pass@example.com/hook", true).is_err());
        assert!(validate_webhook_url("https://example.com/hook#fragment", true).is_err());
    }

    #[test]
    fn core_notification_fields_are_forwarded_without_plugin_rendering() {
        let mut event = playback_event();
        event["data"]["source"] = json!("lux");
        event["data"]["title"] = json!("alice恢复播放 示例电影");
        event["data"]["content"] =
            json!("●●●○○○○○○○○○○○○○○○○○17.25%\nMKV · 直接播放\n设备：Lux Prism");
        event["data"]["body"] = event["data"]["content"].clone();
        event["data"]["timestamp"] = json!("2023-11-14T22:13:20Z");

        let lux_payload = build_payload(&event, PayloadFormat::Lux).expect("Lux payload");
        assert_eq!(lux_payload["source"], "lux");
        assert_eq!(lux_payload["title"], "alice恢复播放 示例电影");
        assert_eq!(lux_payload["content"], event["data"]["content"]);
        assert_eq!(lux_payload["body"], lux_payload["content"]);
        assert_eq!(lux_payload["timestamp"], "2023-11-14T22:13:20Z");

        let emby_payload = build_payload(&event, PayloadFormat::Emby).expect("Emby payload");
        assert_eq!(emby_payload["Source"], "lux");
        assert_eq!(emby_payload["Title"], "alice恢复播放 示例电影");
        assert_eq!(emby_payload["Content"], event["data"]["content"]);
        assert_eq!(emby_payload["Body"], emby_payload["Content"]);
        assert_eq!(
            emby_payload["NotificationTimestamp"],
            "2023-11-14T22:13:20Z"
        );

        let url = render_url_template(
            "https://qmby.example.com/notify?title={title}&content={content}",
            &lux_payload,
        )
        .expect("URL template");
        assert!(url.contains(
            "title=alice%E6%81%A2%E5%A4%8D%E6%92%AD%E6%94%BE%20%E7%A4%BA%E4%BE%8B%E7%94%B5%E5%BD%B1"
        ));
        assert!(url.contains("content=%E2%97%8F"));
    }

    #[test]
    fn legacy_body_template_is_accepted_but_not_used() {
        let request = serde_json::from_value::<NotificationSendRpcRequest>(json!({
            "event": playback_event(),
            "target": {"url": "https://example.com/hook", "futureHostField": true},
            "config": {
                "url": "https://example.com/hook",
                "bodyTemplate": "{\"title\":\"overridden\"}",
                "payloadFormat": "LUX",
                "futureConfigField": 123
            },
            "secret": "1234567890123456"
        }))
        .expect("legacy bodyTemplate and future fields should remain deserializable");
        let config: WebhookConfig = serde_json::from_value(request.config).expect("webhook config");
        assert_eq!(config.payload_format.as_deref(), Some("LUX"));
        assert_eq!(
            config._body_template.as_deref(),
            Some("{\"title\":\"overridden\"}")
        );
    }

    #[test]
    fn webhook_url_handles_ipv6_loopback_tunnels_and_trailing_dots() {
        assert!(validate_webhook_url("http://[::1]:8787/hook", false).is_err());
        assert!(validate_webhook_url("http://[::1]:8787/hook", true).is_ok());
        assert!(validate_webhook_url("http://localhost.:8787/hook", false).is_err());
        assert!(validate_webhook_url("http://[64:ff9b::169.254.169.254]/hook", true).is_err());
        assert!(validate_webhook_url("http://[2002:7f00:1::]/hook", true).is_err());
        assert!(validate_webhook_url("http://metadata.google.internal./hook", true).is_err());
        assert!(validate_webhook_url("https://192.0.1.5/hook", false).is_ok());
    }

    #[test]
    fn url_template_encodes_dot_segments_to_prevent_path_traversal() {
        let rendered = render_url_template(
            "https://example.com/items/{itemTitle}",
            &json!({"itemTitle": ".."}),
        )
        .expect("rendered");
        assert_eq!(rendered, "https://example.com/items/%2E%2E");
    }

    #[test]
    fn url_template_truncates_long_chinese_body_on_utf8_boundaries_within_budget() {
        let long_body = "播放停止：示例剧集第一季第十二集进度完整描述。".repeat(30);
        assert!(long_body.chars().count() > 500);
        let rendered = render_url_template(
            "https://push.example.com/send?title={title}&body={body}",
            &json!({
                "title": "alice 停止播放 示例剧集",
                "body": long_body
            }),
        )
        .expect("long Chinese body should be truncated safely instead of failing");
        assert!(
            rendered.len() <= MAX_URL_LENGTH,
            "rendered URL length {} exceeded {}",
            rendered.len(),
            MAX_URL_LENGTH
        );
        assert!(
            rendered.contains(&format!(
                "title={}",
                percent_encode("alice 停止播放 示例剧集")
            )),
            "short title should remain intact"
        );
        assert!(
            rendered.ends_with("%E2%80%A6"),
            "truncated body should end with percent-encoded ellipsis"
        );
        // Must remain a valid HTTP URL with valid UTF-8 percent-decoded query values.
        let parsed = Url::parse(&rendered).expect("rendered URL must parse cleanly");
        let body_param = parsed
            .query_pairs()
            .find_map(|(k, v)| (k == "body").then(|| v.into_owned()))
            .expect("body query param");
        assert!(body_param.ends_with('…'));
        assert!(body_param.starts_with("播放停止："));

        // A static URL template that already exceeds MAX_URL_LENGTH is still rejected.
        let oversized_static = format!(
            "https://push.example.com/{}?body={{body}}",
            "a".repeat(2050)
        );
        assert_eq!(
            render_url_template(&oversized_static, &json!({"body": "hi"})),
            Err("invalid_destination_url")
        );
    }

    #[test]
    fn transient_http_statuses_are_retryable_and_retry_after_is_preserved() {
        let result = notification_result(StatusCode::TOO_MANY_REQUESTS, Some(30));
        assert_eq!(result.status, NotificationSendStatus::Retryable);
        assert_eq!(result.retry_after_seconds, Some(30));

        let result = notification_result(StatusCode::REQUEST_TIMEOUT, None);
        assert_eq!(result.status, NotificationSendStatus::Retryable);

        let result = notification_result(StatusCode::INTERNAL_SERVER_ERROR, None);
        assert_eq!(result.status, NotificationSendStatus::Retryable);

        let result = notification_result(StatusCode::BAD_REQUEST, None);
        assert_eq!(result.status, NotificationSendStatus::Failed);
    }

    fn event() -> Value {
        json!({
            "schemaVersion": 1,
            "eventId": "event-1",
            "eventType": "MEDIA_ADDED",
            "occurredAt": 1700000000,
            "serverId": "server-1",
            "data": {"libraryId": "library-1", "addedCount": 1}
        })
    }

    fn playback_event() -> Value {
        json!({
            "schemaVersion": 1,
            "eventId": "event-1",
            "eventType": "PLAYBACK_STARTED",
            "occurredAt": 1_700_000_000_i64,
            "serverId": "server-1",
            "data": {
                "itemTitle": "示例电影",
                "userName": "alice",
                "positionTicks": 1_725_i64,
                "durationTicks": 10_000_i64,
                "container": "mkv",
                "playMethod": "DirectPlay",
                "resumed": true,
                "client": "Lux Prism",
                "deviceName": "Lux Prism",
                "deviceType": "Lux Prism"
            }
        })
    }
}
