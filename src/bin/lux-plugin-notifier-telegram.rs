//! Lux notification plugin for Telegram Bot API.
//!
//! The process shell (UDS HTTP + stdio JSON-RPC dual-mode), outbound proxy policy, DNS-pinned
//! destination guard, HTTP status classification, and baseline event text rendering all come from
//! `luxd::application::notifier_plugin_sdk`. This binary owns Telegram Bot Token validation,
//! HTML message formatting (with expandable blockquotes for long overviews), poster photo vs.
//! compact link-preview vs. plain text delivery, inline detail-link buttons, automatic photo /
//! button fallback on Telegram 400 rejections, and 429 `retry_after` handling.
//!
//! Security boundary:
//! - The Bot Token arrives exclusively through [`NotificationSendRpcRequest::secret`]. It is
//!   never logged, echoed in RPC results, embedded in error messages, or written to disk.
//! - Because Telegram places the Bot Token in the request URL path (`/bot<token>/<method>`),
//!   plaintext `http://` `apiBase` URLs are rejected unless `allowPrivateNetwork` is approved AND
//!   every resolved IP is loopback (for local tests). Raw `reqwest::Error` strings are never
//!   logged because they contain the request URL.

use std::{
    fmt,
    net::IpAddr,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use base64::Engine as _;
use luxd::application::{
    notifier_plugin_sdk::{
        BoundedBodyError, DestinationGuardError, NotifierIdentity, delivered, failed,
        guard_destination, outbound_http_client_builder_from_env, parse_retry_after,
        pinned_http_client_from_env, read_bounded_body, render_event_text, result_from_http_status,
        retryable, run_notifier_with_identity,
    },
    plugin_protocol::{
        NotificationSendRpcRequest, NotificationSendRpcResult, NotificationSendStatus,
    },
};
use reqwest::{Client, Url, header::CONTENT_TYPE};
use serde::Deserialize;
use serde_json::{Map, Value, json};

const PLUGIN_ID: &str = "org.lux.notifier.telegram";
const DEFAULT_API_BASE: &str = "https://api.telegram.org";

/// Hard deadline for one full delivery (including any 400 fallback), kept below the host's 30 s
/// notification RPC timeout.
const TOTAL_DELIVERY_BUDGET: Duration = Duration::from_secs(25);
/// Per-request HTTP timeout so initial attempt + fallback fit comfortably inside the budget.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(8);
/// Upper bound of any Telegram API response body read by this plugin.
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
/// Upper bound of a `Retry-After` hint accepted from upstream, in seconds.
const MAX_RETRY_AFTER_SECONDS: i64 = 7_200;

/// Telegram Bot API text limits (measured in UTF-16 code units after HTML entity parsing).
const TELEGRAM_CAPTION_MAX_UTF16: usize = 1_024;
const TELEGRAM_TEXT_MAX_UTF16: usize = 4_096;
/// Minimum character count of an overview line before wrapping it in `<blockquote expandable>`.
const EXPANDABLE_OVERVIEW_MIN_CHARS: usize = 40;
/// Minimum lines / chars for a trailing detail list (e.g. failed samples) to collapse.
const EXPANDABLE_DETAIL_BLOCK_MIN_LINES: usize = 3;
const EXPANDABLE_DETAIL_BLOCK_MIN_CHARS: usize = 80;

const MAX_SECRET_CHARS: usize = 256;
const MIN_BOT_ID_DIGITS: usize = 1;
const MAX_BOT_ID_DIGITS: usize = 20;
const MIN_BOT_TOKEN_CHARS: usize = 10;
const MAX_BOT_TOKEN_CHARS: usize = 128;
const MAX_CHAT_ID_DIGITS: usize = 30;
const MIN_USERNAME_CHARS: usize = 3;
const MAX_USERNAME_CHARS: usize = 64;
const MAX_THREAD_ID: i64 = 2_147_483_647;
const MAX_URL_CHARS: usize = 2_048;
const MAX_PROVIDER_REQUEST_ID_CHARS: usize = 64;
const MAX_INLINE_IMAGE_BYTES: usize = 2 * 1024 * 1024;
const MAX_INLINE_IMAGE_BASE64_BYTES: usize = 3 * 1024 * 1024;

const DETAIL_BUTTON_LABEL: &str = "🔗 查看详情";
const FALLBACK_TITLE: &str = "Lux 通知";

const ERROR_MISSING_SECRET: &str = "missing_secret";
const ERROR_INVALID_SECRET: &str = "invalid_secret";
const ERROR_INVALID_CONFIG: &str = "invalid_config";
const ERROR_CLIENT_UNAVAILABLE: &str = "client_unavailable";
const ERROR_PROVIDER_TIMEOUT: &str = "provider_timeout";
const ERROR_PROVIDER_UNREACHABLE: &str = "provider_unreachable";
const ERROR_RESPONSE_TOO_LARGE: &str = "provider_response_too_large";
const ERROR_INVALID_RESPONSE: &str = "provider_invalid_response";
const ERROR_RATE_LIMITED: &str = "provider_rate_limited";
const ERROR_DELIVERY_TIMEOUT: &str = "delivery_timeout";
const ERROR_TIMEOUT_AFTER_SEND: &str = "timeout_after_send";
const ERROR_TELEGRAM_CHAT_NOT_FOUND: &str = "telegram_chat_not_found";
const ERROR_TELEGRAM_CHAT_IS_BOT: &str = "telegram_chat_is_bot";
const ERROR_TELEGRAM_THREAD_NOT_FOUND: &str = "telegram_thread_not_found";
const ERROR_TELEGRAM_GROUP_UPGRADED: &str = "telegram_group_upgraded";
const ERROR_TELEGRAM_BOT_BLOCKED: &str = "telegram_bot_blocked";
const ERROR_TELEGRAM_NO_PERMISSION: &str = "telegram_no_permission";
const ERROR_TELEGRAM_EMPTY_CHAT_ID: &str = "telegram_empty_chat_id";
const ERROR_TELEGRAM_EMPTY_MESSAGE: &str = "telegram_empty_message";
const ERROR_TELEGRAM_INVALID_ENTITIES: &str = "telegram_invalid_entities";
const ERROR_TELEGRAM_INVALID_BUTTON_URL: &str = "telegram_invalid_button_url";
const ERROR_TELEGRAM_MESSAGE_TOO_LONG: &str = "telegram_message_too_long";
const ERROR_TELEGRAM_PHOTO_REJECTED: &str = "telegram_photo_rejected";

const PLUGIN_IDENTITY: NotifierIdentity = NotifierIdentity {
    id: PLUGIN_ID,
    name: "Telegram Bot 通知",
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Refuse to start with an invalid host proxy configuration.
    let _ = outbound_http_client_builder_from_env()?;
    run_notifier_with_identity(PLUGIN_IDENTITY, deliver).await?;
    Ok(())
}

/// Validated Telegram Bot Token (`<bot_id>:<token>`).
#[derive(Clone)]
struct BotToken(String);

impl BotToken {
    fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for BotToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BotToken(<redacted>)")
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MessageMode {
    Auto,
    Compact,
    Text,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CaptionPosition {
    Below,
    Above,
}

impl CaptionPosition {
    fn is_above(self) -> bool {
        matches!(self, Self::Above)
    }
}

#[derive(Clone, Debug)]
struct TelegramConfig {
    chat_id: String,
    message_thread_id: Option<i64>,
    message_mode: MessageMode,
    caption_position: CaptionPosition,
    include_detail_button: bool,
    disable_notification: bool,
    api_base: Url,
}

#[derive(Clone)]
struct InlineImage {
    mime_type: &'static str,
    filename: &'static str,
    bytes: Vec<u8>,
}

impl fmt::Debug for InlineImage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InlineImage")
            .field("mime_type", &self.mime_type)
            .field("filename", &self.filename)
            .field("bytes_len", &self.bytes.len())
            .finish()
    }
}

#[derive(Clone, Debug)]
struct MessageContext {
    title: String,
    body: String,
    image_url: Option<String>,
    inline_image: Option<InlineImage>,
    detail_url: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PhotoMode {
    None,
    Url,
    Multipart,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AttemptKind {
    Photo,
    Message,
}

impl AttemptKind {
    fn method_name(self) -> &'static str {
        match self {
            Self::Photo => "sendPhoto",
            Self::Message => "sendMessage",
        }
    }
}

#[derive(Debug)]
enum OutboundBody {
    Json(Value),
    Multipart {
        content_type: String,
        bytes: Vec<u8>,
    },
}

#[derive(Debug)]
struct OutboundRequest {
    kind: AttemptKind,
    body: OutboundBody,
    has_button: bool,
    use_html: bool,
}

#[derive(Debug, Deserialize)]
struct TelegramApiResponse {
    ok: bool,
    #[serde(default)]
    result: Option<TelegramMessageResult>,
    #[serde(default)]
    error_code: Option<i64>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    parameters: Option<TelegramResponseParameters>,
}

#[derive(Debug, Deserialize)]
struct TelegramMessageResult {
    #[serde(default)]
    message_id: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct TelegramResponseParameters {
    #[serde(default)]
    retry_after: Option<i64>,
}

enum SendOutcome {
    Done(NotificationSendRpcResult),
    FallbackToText,
    FallbackWithoutButton,
    FallbackPlainText,
}

/// Delivers one `notification.send` RPC request.
async fn deliver(request: NotificationSendRpcRequest) -> NotificationSendRpcResult {
    let token = match parse_bot_token(request.secret.as_deref()) {
        Ok(token) => token,
        Err(code) => {
            log_failure(code);
            return failed(code);
        }
    };
    let Ok(config) = TelegramConfig::from_config_value(&request.config) else {
        log_failure(ERROR_INVALID_CONFIG);
        return failed(ERROR_INVALID_CONFIG);
    };
    let allow_private = allowed_private_network(&request.target);
    let (title, body) = render_event_text(&request.event);
    let context = MessageContext {
        title,
        body,
        image_url: extract_image_url(&request.event),
        inline_image: extract_inline_image(&request.target),
        detail_url: config
            .include_detail_button
            .then(|| extract_detail_url(&request.event))
            .flatten(),
    };

    let dispatched = AtomicBool::new(false);
    let result = match tokio::time::timeout(
        TOTAL_DELIVERY_BUDGET,
        run_delivery(&config, &token, &context, allow_private, &dispatched),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => budget_expiry_result(dispatched.load(Ordering::SeqCst)),
    };
    log_outcome(&result);
    result
}

async fn run_delivery(
    config: &TelegramConfig,
    token: &BotToken,
    context: &MessageContext,
    allow_private: bool,
    dispatched: &AtomicBool,
) -> NotificationSendRpcResult {
    let guarded = match guard_destination(&config.api_base, allow_private).await {
        Ok(guarded) => guarded,
        Err(error) => return guard_failure(error),
    };
    // Bot tokens travel in the URL path; plaintext HTTP is only allowed for explicitly approved
    // loopback endpoints (e.g. local mock tests).
    if config.api_base.scheme() == "http"
        && !(allow_private
            && guarded
                .addresses()
                .iter()
                .all(|address| address.ip().is_loopback()))
    {
        return failed(ERROR_INVALID_CONFIG);
    }
    let client = match pinned_http_client_from_env(&guarded, REQUEST_TIMEOUT) {
        Ok(client) => client,
        Err(_) => return retryable(ERROR_CLIENT_UNAVAILABLE),
    };

    let mut photo_mode = if config.message_mode == MessageMode::Auto {
        if context
            .image_url
            .as_deref()
            .is_some_and(is_likely_public_http_url)
        {
            PhotoMode::Url
        } else if context.inline_image.is_some() {
            PhotoMode::Multipart
        } else if context.image_url.is_some() {
            PhotoMode::Url
        } else {
            PhotoMode::None
        }
    } else {
        PhotoMode::None
    };
    let mut use_compact_preview =
        config.message_mode == MessageMode::Compact && context.image_url.is_some();
    let mut include_button = context.detail_url.is_some();
    let mut use_html = true;

    // At most 5 attempts: initial -> optional URL-to-multipart photo fallback -> optional
    // photo-to-text fallback -> optional button fallback -> optional plain-text fallback. Every
    // fallback happens strictly after an explicit Telegram 400 rejection, so a message is never
    // duplicated.
    for _ in 0..5 {
        let outbound = build_outbound_request(
            config,
            context,
            photo_mode,
            use_compact_preview,
            include_button,
            use_html,
        );
        match send_once(&client, guarded.url(), token, &outbound, dispatched).await {
            SendOutcome::Done(result) => return result,
            SendOutcome::FallbackToText if photo_mode != PhotoMode::None => {
                // Telegram confirmed rejection before sending; reset dispatched before fallback.
                dispatched.store(false, Ordering::SeqCst);
                photo_mode = match photo_mode {
                    PhotoMode::Url if context.inline_image.is_some() => PhotoMode::Multipart,
                    _ => PhotoMode::None,
                };
                use_compact_preview = false;
            }
            SendOutcome::FallbackWithoutButton if include_button => {
                dispatched.store(false, Ordering::SeqCst);
                include_button = false;
            }
            SendOutcome::FallbackPlainText if use_html => {
                dispatched.store(false, Ordering::SeqCst);
                use_html = false;
            }
            SendOutcome::FallbackToText => return failed(ERROR_TELEGRAM_PHOTO_REJECTED),
            SendOutcome::FallbackWithoutButton => return failed(ERROR_TELEGRAM_INVALID_BUTTON_URL),
            SendOutcome::FallbackPlainText => return failed(ERROR_TELEGRAM_INVALID_ENTITIES),
        }
    }

    failed("telegram_code_400")
}

async fn send_once(
    client: &Client,
    api_base: &Url,
    token: &BotToken,
    outbound: &OutboundRequest,
    dispatched: &AtomicBool,
) -> SendOutcome {
    let Ok(endpoint) = build_method_url(api_base, token, outbound.kind.method_name()) else {
        return SendOutcome::Done(failed(ERROR_INVALID_CONFIG));
    };

    dispatched.store(true, Ordering::SeqCst);
    let request_builder = match &outbound.body {
        OutboundBody::Json(payload) => client.post(endpoint).json(payload),
        OutboundBody::Multipart {
            content_type,
            bytes,
        } => client
            .post(endpoint)
            .header(CONTENT_TYPE, content_type.as_str())
            .body(bytes.clone()),
    };
    let response = match request_builder.send().await {
        Ok(response) => response,
        Err(error) => {
            // Never log `error` because reqwest includes the full URL containing the Bot Token.
            let code = if error.is_timeout() {
                ERROR_PROVIDER_TIMEOUT
            } else {
                ERROR_PROVIDER_UNREACHABLE
            };
            return SendOutcome::Done(retryable(code));
        }
    };

    let status = response.status();
    let header_retry_after = parse_retry_after(response.headers());
    let body_bytes = match read_bounded_body(response, MAX_RESPONSE_BYTES).await {
        Ok(bytes) => bytes,
        Err(BoundedBodyError::TooLarge) => {
            return SendOutcome::Done(failed(ERROR_RESPONSE_TOO_LARGE));
        }
        Err(BoundedBodyError::Timeout) => {
            return SendOutcome::Done(retryable(ERROR_PROVIDER_TIMEOUT));
        }
        Err(BoundedBodyError::Transport) => {
            return SendOutcome::Done(retryable(ERROR_PROVIDER_UNREACHABLE));
        }
    };

    let parsed = serde_json::from_slice::<TelegramApiResponse>(&body_bytes).ok();

    if status.is_success() {
        let Some(api_response) = parsed else {
            return SendOutcome::Done(failed(ERROR_INVALID_RESPONSE));
        };
        if api_response.ok {
            let mut result = delivered();
            result.provider_request_id = api_response
                .result
                .and_then(|msg| msg.message_id)
                .map(|id| id.to_string())
                .filter(|id| id.len() <= MAX_PROVIDER_REQUEST_ID_CHARS);
            return SendOutcome::Done(result);
        }
        return classify_telegram_error(
            status.as_u16(),
            &api_response,
            header_retry_after,
            outbound,
        );
    }

    if let Some(api_response) = parsed {
        return classify_telegram_error(
            status.as_u16(),
            &api_response,
            header_retry_after,
            outbound,
        );
    }

    SendOutcome::Done(result_from_http_status(
        status.as_u16(),
        clamp_retry_after(header_retry_after),
    ))
}

fn classify_telegram_error(
    http_status: u16,
    api_response: &TelegramApiResponse,
    header_retry_after: Option<i64>,
    outbound: &OutboundRequest,
) -> SendOutcome {
    let effective_code = api_response.error_code.unwrap_or(i64::from(http_status));
    let retry_after = clamp_retry_after(
        api_response
            .parameters
            .as_ref()
            .and_then(|params| params.retry_after)
            .or(header_retry_after),
    );

    if effective_code == 429 || http_status == 429 {
        let mut result = retryable(ERROR_RATE_LIMITED);
        result.retry_after_seconds = retry_after;
        return SendOutcome::Done(result);
    }

    let description = api_response.description.as_deref().unwrap_or_default();

    if effective_code == 400 || http_status == 400 {
        if outbound.kind == AttemptKind::Photo && is_photo_fallback_description(description) {
            return SendOutcome::FallbackToText;
        }
        if outbound.has_button && is_button_url_fallback_description(description) {
            return SendOutcome::FallbackWithoutButton;
        }
        if outbound.use_html && is_entities_fallback_description(description) {
            return SendOutcome::FallbackPlainText;
        }
    }

    if matches!(http_status, 408 | 425) || (500..=599).contains(&http_status) {
        return SendOutcome::Done(result_from_http_status(http_status, retry_after));
    }
    if (500..=599).contains(&effective_code) {
        let mut result = retryable(&format!("telegram_code_{effective_code}"));
        result.retry_after_seconds = retry_after;
        return SendOutcome::Done(result);
    }

    let error_code = classify_telegram_error_code(effective_code, description);
    SendOutcome::Done(failed(&error_code))
}

fn classify_telegram_error_code(effective_code: i64, description: &str) -> String {
    if matches!(effective_code, 400 | 403) {
        let lower = description.to_ascii_lowercase();
        if lower.contains("chat not found") {
            return ERROR_TELEGRAM_CHAT_NOT_FOUND.to_owned();
        }
        if lower.contains("bots can't send messages to bots") {
            return ERROR_TELEGRAM_CHAT_IS_BOT.to_owned();
        }
        if lower.contains("message thread not found")
            || lower.contains("topic_closed")
            || lower.contains("topic_deleted")
        {
            return ERROR_TELEGRAM_THREAD_NOT_FOUND.to_owned();
        }
        if lower.contains("group chat was upgraded to a supergroup chat") {
            return ERROR_TELEGRAM_GROUP_UPGRADED.to_owned();
        }
        if lower.contains("bot was blocked by the user")
            || lower.contains("user is deactivated")
            || lower.contains("bot was kicked")
            || lower.contains("bot can't initiate conversation with a user")
            || lower.contains("bot is not a member")
        {
            return ERROR_TELEGRAM_BOT_BLOCKED.to_owned();
        }
        if lower.contains("not enough rights")
            || lower.contains("need administrator rights")
            || lower.contains("have no rights to send a message")
            || lower.contains("chat_write_forbidden")
            || lower.contains("channel_private")
        {
            return ERROR_TELEGRAM_NO_PERMISSION.to_owned();
        }
        if lower.contains("chat_id is empty") {
            return ERROR_TELEGRAM_EMPTY_CHAT_ID.to_owned();
        }
        if lower.contains("message text is empty") {
            return ERROR_TELEGRAM_EMPTY_MESSAGE.to_owned();
        }
        if is_entities_fallback_description(description) {
            return ERROR_TELEGRAM_INVALID_ENTITIES.to_owned();
        }
        if is_button_url_fallback_description(description) {
            return ERROR_TELEGRAM_INVALID_BUTTON_URL.to_owned();
        }
        if lower.contains("message is too long") || lower.contains("caption is too long") {
            return ERROR_TELEGRAM_MESSAGE_TOO_LONG.to_owned();
        }
    }
    format!("telegram_code_{effective_code}")
}

fn is_photo_fallback_description(description: &str) -> bool {
    let lower = description.to_ascii_lowercase();
    [
        "failed to get http url content",
        "failed to get http url",
        "wrong file identifier/http url specified",
        "wrong remote file identifier",
        "wrong type of the web page content",
        "photo_invalid_dimensions",
        "photo_save_file_invalid",
        "photo_ext_invalid",
        "image_process_failed",
        "file_parts_invalid",
        "file of size 0",
        "webpage_curl_failed",
        "webpage_media_empty",
        "wrong http url",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

fn is_button_url_fallback_description(description: &str) -> bool {
    let lower = description.to_ascii_lowercase();
    lower.contains("inline keyboard button url")
        || lower.contains("button_url_invalid")
        || lower.contains("can't parse inline keyboard button")
        || lower.contains("wrong http url")
        || lower.contains("url host is empty")
}

fn is_entities_fallback_description(description: &str) -> bool {
    description
        .to_ascii_lowercase()
        .contains("can't parse entities")
}

fn build_outbound_request(
    config: &TelegramConfig,
    context: &MessageContext,
    photo_mode: PhotoMode,
    use_compact_preview: bool,
    include_button: bool,
    use_html: bool,
) -> OutboundRequest {
    let reply_markup = if include_button {
        context.detail_url.as_deref().map(|detail_url| {
            json!({
                "inline_keyboard": [
                    [
                        {
                            "text": DETAIL_BUTTON_LABEL,
                            "url": detail_url
                        }
                    ]
                ]
            })
        })
    } else {
        None
    };
    let has_button = reply_markup.is_some();

    if photo_mode == PhotoMode::Multipart
        && let Some(inline_image) = context.inline_image.as_ref()
    {
        let caption = if use_html {
            format_telegram_html(&context.title, &context.body, TELEGRAM_CAPTION_MAX_UTF16)
        } else {
            format_telegram_plain(&context.title, &context.body, TELEGRAM_CAPTION_MAX_UTF16)
        };
        let mut fields = vec![("chat_id", config.chat_id.clone()), ("caption", caption)];
        if let Some(thread_id) = config.message_thread_id {
            fields.push(("message_thread_id", thread_id.to_string()));
        }
        if use_html {
            fields.push(("parse_mode", "HTML".to_owned()));
        }
        if config.disable_notification {
            fields.push(("disable_notification", "true".to_owned()));
        }
        if config.caption_position.is_above() {
            fields.push(("show_caption_above_media", "true".to_owned()));
        }
        if let Some(markup) = reply_markup.as_ref()
            && let Ok(encoded_markup) = serde_json::to_string(markup)
        {
            fields.push(("reply_markup", encoded_markup));
        }
        let (content_type, bytes) = build_multipart_photo_body(&fields, inline_image);
        return OutboundRequest {
            kind: AttemptKind::Photo,
            body: OutboundBody::Multipart {
                content_type,
                bytes,
            },
            has_button,
            use_html,
        };
    }

    let mut payload = Map::new();
    payload.insert("chat_id".to_owned(), json!(config.chat_id));
    if let Some(thread_id) = config.message_thread_id {
        payload.insert("message_thread_id".to_owned(), json!(thread_id));
    }
    if use_html {
        payload.insert("parse_mode".to_owned(), json!("HTML"));
    }
    if config.disable_notification {
        payload.insert("disable_notification".to_owned(), json!(true));
    }
    if let Some(markup) = reply_markup {
        payload.insert("reply_markup".to_owned(), markup);
    }

    if photo_mode == PhotoMode::Url
        && let Some(photo_url) = context.image_url.as_deref()
    {
        let caption = if use_html {
            format_telegram_html(&context.title, &context.body, TELEGRAM_CAPTION_MAX_UTF16)
        } else {
            format_telegram_plain(&context.title, &context.body, TELEGRAM_CAPTION_MAX_UTF16)
        };
        payload.insert("photo".to_owned(), json!(photo_url));
        payload.insert("caption".to_owned(), json!(caption));
        if config.caption_position.is_above() {
            payload.insert("show_caption_above_media".to_owned(), json!(true));
        }
        return OutboundRequest {
            kind: AttemptKind::Photo,
            body: OutboundBody::Json(Value::Object(payload)),
            has_button,
            use_html,
        };
    }

    let text = if use_html {
        format_telegram_html(&context.title, &context.body, TELEGRAM_TEXT_MAX_UTF16)
    } else {
        format_telegram_plain(&context.title, &context.body, TELEGRAM_TEXT_MAX_UTF16)
    };
    payload.insert("text".to_owned(), json!(text));
    if use_compact_preview && let Some(preview_url) = context.image_url.as_deref() {
        let mut preview = Map::new();
        preview.insert("is_disabled".to_owned(), json!(false));
        preview.insert("url".to_owned(), json!(preview_url));
        preview.insert("prefer_small_media".to_owned(), json!(true));
        if !config.caption_position.is_above() {
            preview.insert("show_above_text".to_owned(), json!(true));
        }
        payload.insert("link_preview_options".to_owned(), Value::Object(preview));
    } else {
        payload.insert(
            "link_preview_options".to_owned(),
            json!({ "is_disabled": true }),
        );
    }

    OutboundRequest {
        kind: AttemptKind::Message,
        body: OutboundBody::Json(Value::Object(payload)),
        has_button,
        use_html,
    }
}

fn build_multipart_photo_body(fields: &[(&str, String)], image: &InlineImage) -> (String, Vec<u8>) {
    let boundary = format!("luxtg-{}", uuid::Uuid::new_v4().simple());
    let mut body = Vec::with_capacity(image.bytes.len().saturating_add(1024));
    for (name, value) in fields {
        body.extend_from_slice(b"--");
        body.extend_from_slice(boundary.as_bytes());
        body.extend_from_slice(b"\r\nContent-Disposition: form-data; name=\"");
        body.extend_from_slice(name.as_bytes());
        body.extend_from_slice(b"\"\r\n\r\n");
        body.extend_from_slice(value.as_bytes());
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(b"--");
    body.extend_from_slice(boundary.as_bytes());
    body.extend_from_slice(b"\r\nContent-Disposition: form-data; name=\"photo\"; filename=\"");
    body.extend_from_slice(image.filename.as_bytes());
    body.extend_from_slice(b"\"\r\nContent-Type: ");
    body.extend_from_slice(image.mime_type.as_bytes());
    body.extend_from_slice(b"\r\n\r\n");
    body.extend_from_slice(&image.bytes);
    body.extend_from_slice(b"\r\n--");
    body.extend_from_slice(boundary.as_bytes());
    body.extend_from_slice(b"--\r\n");
    (format!("multipart/form-data; boundary={boundary}"), body)
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum HtmlBlock {
    Plain(String),
    ExpandableQuote(String),
}

impl HtmlBlock {
    fn text(&self) -> &str {
        match self {
            Self::Plain(text) | Self::ExpandableQuote(text) => text,
        }
    }

    fn render(&self) -> String {
        match self {
            Self::Plain(text) => escape_html(text),
            Self::ExpandableQuote(text) => {
                format!("<blockquote expandable>{}</blockquote>", escape_html(text))
            }
        }
    }

    fn with_text(&self, text: String) -> Self {
        match self {
            Self::Plain(_) => Self::Plain(text),
            Self::ExpandableQuote(_) => Self::ExpandableQuote(text),
        }
    }
}

/// Formats Lux's rendered `(title, body)` into safe Telegram HTML bounded by `max_utf16_units`
/// (measured on the rendered plain text, matching Telegram's entity-length accounting).
///
/// Truncation always runs on raw plain text BEFORE HTML escaping and tag wrapping, so output can
/// never contain split HTML entities or unclosed tags.
fn format_telegram_html(title: &str, body: &str, max_utf16_units: usize) -> String {
    if max_utf16_units == 0 {
        return String::new();
    }
    let clean_title = match title.trim() {
        "" => FALLBACK_TITLE,
        trimmed => trimmed,
    };
    let clean_title = truncate_utf16(clean_title, max_utf16_units);
    let title_len = utf16_len(&clean_title);
    let mut rendered_parts = vec![format!("<b>{}</b>", escape_html(&clean_title))];

    let blocks = split_body_blocks(body);
    if blocks.is_empty() {
        return rendered_parts.join("");
    }

    // Reserve two newlines between title and body.
    let mut remaining = max_utf16_units.saturating_sub(title_len);
    if remaining <= 2 {
        return rendered_parts.join("");
    }
    remaining -= 2;

    let mut body_rendered = Vec::new();
    for (index, block) in blocks.into_iter().enumerate() {
        let separator_units = usize::from(index > 0);
        if remaining <= separator_units {
            break;
        }
        let block_units = utf16_len(block.text());
        if block_units + separator_units <= remaining {
            remaining -= block_units + separator_units;
            body_rendered.push(block.render());
        } else {
            let budget = remaining - separator_units;
            if budget >= 4 {
                let truncated = truncate_utf16(block.text(), budget);
                if !truncated.is_empty() {
                    body_rendered.push(block.with_text(truncated).render());
                }
            }
            break;
        }
    }

    if !body_rendered.is_empty() {
        rendered_parts.push("\n\n".to_owned());
        rendered_parts.push(body_rendered.join("\n"));
    }
    rendered_parts.join("")
}

/// Formats Lux's rendered `(title, body)` into plain text without `parse_mode`, used as a safe
/// fallback if an upstream Bot API server rejects Telegram HTML entities (e.g. legacy self-hosted
/// servers that do not yet recognize `<blockquote expandable>`).
fn format_telegram_plain(title: &str, body: &str, max_utf16_units: usize) -> String {
    if max_utf16_units == 0 {
        return String::new();
    }
    let clean_title = match title.trim() {
        "" => FALLBACK_TITLE,
        trimmed => trimmed,
    };
    let clean_body = body
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if clean_body.is_empty() {
        return truncate_utf16(clean_title, max_utf16_units);
    }
    truncate_utf16(&format!("{clean_title}\n\n{clean_body}"), max_utf16_units)
}

/// Splits body text into ordinary lines and collapsible `<blockquote expandable>` blocks for
/// long media overviews or multi-line error/sample details while preserving all Lux content.
fn split_body_blocks(body: &str) -> Vec<HtmlBlock> {
    let raw_lines: Vec<&str> = body
        .lines()
        .map(str::trim_end)
        .filter(|line| !line.trim().is_empty())
        .collect();
    if raw_lines.is_empty() {
        return Vec::new();
    }

    let mut blocks = Vec::new();
    let mut index = 0usize;
    while index < raw_lines.len() {
        let line = raw_lines[index].trim();
        if is_overview_line(line) && line.chars().count() > EXPANDABLE_OVERVIEW_MIN_CHARS {
            blocks.push(HtmlBlock::ExpandableQuote(line.to_owned()));
            index += 1;
            continue;
        }
        if is_collapsible_detail_heading(line) {
            let start = index;
            index += 1;
            while index < raw_lines.len() && is_bullet_line(raw_lines[index].trim()) {
                index += 1;
            }
            let group = &raw_lines[start..index];
            let total_chars: usize = group.iter().map(|entry| entry.chars().count()).sum();
            if group.len() >= EXPANDABLE_DETAIL_BLOCK_MIN_LINES
                || total_chars >= EXPANDABLE_DETAIL_BLOCK_MIN_CHARS
            {
                let joined = group
                    .iter()
                    .map(|entry| entry.trim())
                    .collect::<Vec<_>>()
                    .join("\n");
                blocks.push(HtmlBlock::ExpandableQuote(joined));
            } else {
                for entry in group {
                    blocks.push(HtmlBlock::Plain(entry.trim().to_owned()));
                }
            }
            continue;
        }
        blocks.push(HtmlBlock::Plain(line.to_owned()));
        index += 1;
    }
    blocks
}

fn is_overview_line(line: &str) -> bool {
    line.starts_with("简介：") || line.starts_with("简介:") || line.starts_with("剧情简介：")
}

fn is_collapsible_detail_heading(line: &str) -> bool {
    line.starts_with("失败示例")
        || line.starts_with("异常示例")
        || line.starts_with("错误详情")
        || line.starts_with("失败明细")
}

fn is_bullet_line(line: &str) -> bool {
    line.starts_with("· ")
        || line.starts_with("- ")
        || line.starts_with("• ")
        || line.starts_with("* ")
}

fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

fn utf16_len(input: &str) -> usize {
    input.chars().map(char::len_utf16).sum()
}

fn truncate_utf16(input: &str, max_units: usize) -> String {
    if max_units == 0 {
        return String::new();
    }
    if utf16_len(input) <= max_units {
        return input.to_owned();
    }
    const ELLIPSIS: char = '…';
    let ellipsis_units = ELLIPSIS.len_utf16();
    if max_units <= ellipsis_units {
        return ELLIPSIS.to_string();
    }
    let limit = max_units - ellipsis_units;
    let mut used = 0usize;
    let mut out = String::new();
    for ch in input.chars() {
        let units = ch.len_utf16();
        if used + units > limit {
            break;
        }
        out.push(ch);
        used += units;
    }
    let trimmed_end = out.trim_end();
    let mut result = if trimmed_end.is_empty() {
        out
    } else {
        trimmed_end.to_owned()
    };
    result.push(ELLIPSIS);
    result
}

fn build_method_url(api_base: &Url, token: &BotToken, method: &str) -> Result<Url, ()> {
    let mut url = api_base.clone();
    let base_path = url.path().trim_end_matches('/');
    let full_path = if base_path.is_empty() {
        format!("/bot{}/{method}", token.as_str())
    } else {
        format!("{base_path}/bot{}/{method}", token.as_str())
    };
    url.set_path(&full_path);
    url.set_query(None);
    url.set_fragment(None);
    Ok(url)
}

fn extract_image_url(event: &Value) -> Option<String> {
    let data = event.get("data")?.as_object()?;
    data.get("image")
        .or_else(|| data.get("imageUrl"))
        .and_then(Value::as_str)
        .and_then(valid_http_url)
}

fn extract_inline_image(target: &Value) -> Option<InlineImage> {
    let inline = target.get("inlineImage")?.as_object()?;
    let raw_mime = inline.get("mimeType")?.as_str()?.trim();
    let (mime_type, filename) = match raw_mime.to_ascii_lowercase().as_str() {
        "image/jpeg" | "image/jpg" => ("image/jpeg", "cover.jpg"),
        "image/png" => ("image/png", "cover.png"),
        "image/webp" => ("image/webp", "cover.webp"),
        _ => return None,
    };
    let raw_base64 = inline.get("dataBase64")?.as_str()?.trim();
    if raw_base64.is_empty() || raw_base64.len() > MAX_INLINE_IMAGE_BASE64_BYTES {
        return None;
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(raw_base64)
        .ok()?;
    if bytes.is_empty() || bytes.len() > MAX_INLINE_IMAGE_BYTES {
        return None;
    }
    if !matches_image_magic(mime_type, &bytes) {
        return None;
    }
    Some(InlineImage {
        mime_type,
        filename,
        bytes,
    })
}

fn matches_image_magic(mime_type: &str, bytes: &[u8]) -> bool {
    match mime_type {
        "image/jpeg" => {
            bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF
        }
        "image/png" => {
            bytes.len() >= 8 && bytes[..8] == [0x89, b'P', b'N', b'G', b'\r', b'\n', 0x1A, b'\n']
        }
        "image/webp" => bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP",
        _ => false,
    }
}

fn is_likely_public_http_url(raw: &str) -> bool {
    let Ok(parsed) = Url::parse(raw.trim()) else {
        return false;
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return false;
    }
    let Some(host) = parsed.host_str() else {
        return false;
    };
    let trimmed = host.trim_matches(|ch| ch == '[' || ch == ']');
    if trimmed.eq_ignore_ascii_case("localhost")
        || trimmed.eq_ignore_ascii_case("localhost.")
        || trimmed.ends_with(".local")
        || trimmed.ends_with(".lan")
        || trimmed.ends_with(".internal")
        || trimmed.ends_with(".home.arpa")
    {
        return false;
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return match ip {
            IpAddr::V4(v4) => {
                let octets = v4.octets();
                let is_cgnat = octets[0] == 100 && (octets[1] & 0b1100_0000) == 64;
                !(v4.is_private()
                    || v4.is_loopback()
                    || v4.is_link_local()
                    || v4.is_unspecified()
                    || v4.is_broadcast()
                    || is_cgnat)
            }
            IpAddr::V6(v6) => {
                let seg0 = v6.segments()[0];
                let is_unique_local = (seg0 & 0xfe00) == 0xfc00;
                let is_link_local = (seg0 & 0xffc0) == 0xfe80;
                !(v6.is_loopback() || v6.is_unspecified() || is_unique_local || is_link_local)
            }
        };
    }
    trimmed.contains('.')
}

fn extract_detail_url(event: &Value) -> Option<String> {
    let data = event.get("data")?.as_object()?;
    let raw = data
        .get("link")
        .or_else(|| data.get("detailUrl"))
        .and_then(Value::as_str)?;
    let validated = valid_http_url(raw)?;
    let parsed = Url::parse(&validated).ok()?;
    let host = parsed.host_str()?;
    // Telegram rejects `localhost`, loopback/unspecified IPs, and single-label LAN hostnames in
    // inline keyboard button URLs; skip attaching a button that is guaranteed to be rejected.
    if is_unroutable_button_host(host) {
        return None;
    }
    Some(validated)
}

fn is_unroutable_button_host(host: &str) -> bool {
    let trimmed = host.trim_matches(|ch| ch == '[' || ch == ']');
    if trimmed.eq_ignore_ascii_case("localhost") || trimmed.eq_ignore_ascii_case("localhost.") {
        return true;
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return ip.is_loopback() || ip.is_unspecified();
    }
    !trimmed.contains('.')
}

fn valid_http_url(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.chars().count() > MAX_URL_CHARS
        || trimmed.chars().any(char::is_control)
    {
        return None;
    }
    let parsed = Url::parse(trimmed).ok()?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return None;
    }
    Some(trimmed.to_owned())
}

impl TelegramConfig {
    fn from_config_value(config: &Value) -> Result<Self, ()> {
        let object = config.as_object().ok_or(())?;
        let chat_id = parse_chat_id(object.get("chatId")).ok_or(())?;
        let message_thread_id = parse_thread_id(object.get("messageThreadId"))?;
        let message_mode = parse_message_mode(object.get("messageMode"))?;
        let caption_position = parse_caption_position(object.get("captionPosition"))?;
        let include_detail_button = parse_optional_bool(object.get("includeDetailButton"), true)?;
        let disable_notification = parse_optional_bool(object.get("disableNotification"), false)?;
        let api_base = parse_api_base(object.get("apiBase"))?;
        Ok(Self {
            chat_id,
            message_thread_id,
            message_mode,
            caption_position,
            include_detail_button,
            disable_notification,
            api_base,
        })
    }
}

fn parse_bot_token(secret: Option<&str>) -> Result<BotToken, &'static str> {
    let Some(secret) = secret else {
        return Err(ERROR_MISSING_SECRET);
    };
    let secret = secret.trim();
    if secret.is_empty() {
        return Err(ERROR_MISSING_SECRET);
    }
    if secret.chars().count() > MAX_SECRET_CHARS || secret.chars().any(char::is_control) {
        return Err(ERROR_INVALID_SECRET);
    }
    let Some((bot_id, token)) = secret.split_once(':') else {
        return Err(ERROR_INVALID_SECRET);
    };
    let valid_id = (MIN_BOT_ID_DIGITS..=MAX_BOT_ID_DIGITS).contains(&bot_id.len())
        && bot_id.bytes().all(|byte| byte.is_ascii_digit());
    let valid_token = (MIN_BOT_TOKEN_CHARS..=MAX_BOT_TOKEN_CHARS).contains(&token.len())
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
    if !valid_id || !valid_token {
        return Err(ERROR_INVALID_SECRET);
    }
    Ok(BotToken(secret.to_owned()))
}

fn parse_chat_id(value: Option<&Value>) -> Option<String> {
    let raw = match value? {
        Value::String(text) => text.trim().to_owned(),
        Value::Number(number) => number.as_i64()?.to_string(),
        _ => return None,
    };
    if raw.is_empty() || raw.chars().any(char::is_control) {
        return None;
    }
    if let Some(username) = raw.strip_prefix('@') {
        let valid = (MIN_USERNAME_CHARS..=MAX_USERNAME_CHARS).contains(&username.len())
            && username
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
        return valid.then_some(raw);
    }
    let digits = raw.strip_prefix('-').unwrap_or(&raw);
    let valid = (1..=MAX_CHAT_ID_DIGITS).contains(&digits.len())
        && digits.bytes().all(|byte| byte.is_ascii_digit());
    valid.then_some(raw)
}

fn parse_thread_id(value: Option<&Value>) -> Result<Option<i64>, ()> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            let parsed = trimmed.parse::<i64>().map_err(|_| ())?;
            if (1..=MAX_THREAD_ID).contains(&parsed) {
                Ok(Some(parsed))
            } else {
                Err(())
            }
        }
        Some(Value::Number(number)) => {
            let parsed = number.as_i64().ok_or(())?;
            if (1..=MAX_THREAD_ID).contains(&parsed) {
                Ok(Some(parsed))
            } else {
                Err(())
            }
        }
        Some(_) => Err(()),
    }
}

fn parse_message_mode(value: Option<&Value>) -> Result<MessageMode, ()> {
    match value {
        None | Some(Value::Null) => Ok(MessageMode::Auto),
        Some(Value::String(text)) => match text.trim() {
            "" | "auto" => Ok(MessageMode::Auto),
            "compact" => Ok(MessageMode::Compact),
            "text" => Ok(MessageMode::Text),
            _ => Err(()),
        },
        Some(_) => Err(()),
    }
}

fn parse_caption_position(value: Option<&Value>) -> Result<CaptionPosition, ()> {
    match value {
        None | Some(Value::Null) => Ok(CaptionPosition::Below),
        Some(Value::String(text)) => match text.trim() {
            "" | "below" => Ok(CaptionPosition::Below),
            "above" => Ok(CaptionPosition::Above),
            _ => Err(()),
        },
        Some(_) => Err(()),
    }
}

fn parse_optional_bool(value: Option<&Value>, default: bool) -> Result<bool, ()> {
    match value {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(flag)) => Ok(*flag),
        Some(_) => Err(()),
    }
}

fn parse_api_base(value: Option<&Value>) -> Result<Url, ()> {
    let raw = match value {
        None | Some(Value::Null) => DEFAULT_API_BASE,
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                DEFAULT_API_BASE
            } else {
                trimmed
            }
        }
        Some(_) => return Err(()),
    };
    if raw.chars().count() > MAX_URL_CHARS || raw.chars().any(char::is_control) {
        return Err(());
    }
    let url = Url::parse(raw).map_err(|_| ())?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(());
    }
    Ok(url)
}

fn allowed_private_network(target: &Value) -> bool {
    target
        .get("allowPrivateNetwork")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn clamp_retry_after(seconds: Option<i64>) -> Option<i64> {
    seconds.map(|value| value.clamp(0, MAX_RETRY_AFTER_SECONDS))
}

fn guard_failure(error: DestinationGuardError) -> NotificationSendRpcResult {
    log_line(&format!("destination rejected ({})", error.code()));
    if error.is_retryable() {
        retryable(error.code())
    } else {
        failed(error.code())
    }
}

fn budget_expiry_result(dispatched: bool) -> NotificationSendRpcResult {
    if dispatched {
        failed(ERROR_TIMEOUT_AFTER_SEND)
    } else {
        retryable(ERROR_DELIVERY_TIMEOUT)
    }
}

fn log_failure(code: &str) {
    log_line(&format!("delivery failed ({code})"));
}

fn log_outcome(result: &NotificationSendRpcResult) {
    match result.status {
        NotificationSendStatus::Delivered => log_line("delivery succeeded"),
        NotificationSendStatus::Retryable => {
            let code = result.error_code.as_deref().unwrap_or("retryable");
            log_line(&format!("delivery retryable ({code})"));
        }
        NotificationSendStatus::Failed => {
            let code = result.error_code.as_deref().unwrap_or("failed");
            log_line(&format!("delivery failed ({code})"));
        }
    }
}

fn log_line(message: &str) {
    eprintln!("{PLUGIN_ID}: {message}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bot_token_validation_accepts_standard_tokens_and_rejects_malformed() {
        let valid = parse_bot_token(Some("123456789:AAH_test-Token_0123456789"))
            .expect("valid bot token should pass");
        assert_eq!(format!("{valid:?}"), "BotToken(<redacted>)");

        assert_eq!(parse_bot_token(None).unwrap_err(), ERROR_MISSING_SECRET);
        assert_eq!(
            parse_bot_token(Some("   ")).unwrap_err(),
            ERROR_MISSING_SECRET
        );
        for bad in [
            "not-a-token",
            ":AAH_test-Token_012345",
            "abc:AAH_test-Token_012345",
            "123456:short",
            "123456:AAH_test/inject?x=1",
            "123456:AAH_test:extra12345",
            "123456:AAH_test token12345",
        ] {
            assert_eq!(
                parse_bot_token(Some(bad)).unwrap_err(),
                ERROR_INVALID_SECRET,
                "token `{bad}` should be rejected"
            );
        }
    }

    #[test]
    fn chat_id_validation_supports_users_groups_and_channels() {
        assert_eq!(
            parse_chat_id(Some(&json!("123456789"))).as_deref(),
            Some("123456789")
        );
        assert_eq!(
            parse_chat_id(Some(&json!(-1001234567890_i64))).as_deref(),
            Some("-1001234567890")
        );
        assert_eq!(
            parse_chat_id(Some(&json!("@lux_media_channel"))).as_deref(),
            Some("@lux_media_channel")
        );

        for bad in [
            json!(""),
            json!("-"),
            json!("@ab"),
            json!("@bad-channel"),
            json!("not_a_chat_id"),
            json!("12345 67890"),
        ] {
            assert!(
                parse_chat_id(Some(&bad)).is_none(),
                "chat_id {bad} should be rejected"
            );
        }
    }

    #[test]
    fn html_formatter_escapes_entities_and_wraps_long_overview_in_expandable_quote() {
        let overview = "简介：这是一段包含 <特殊标签> & 符号的超长剧情简介，用来测试 Telegram 可折叠引用块的排版与转义是否完全正确。";
        let body = format!("电影 · 2024 · ★ 8.6\n媒体库：电影\n{overview}");
        let html = format_telegram_html("🎬 新片入库 · <沙丘 & 2>", &body, 1_024);

        assert!(html.starts_with("<b>🎬 新片入库 · &lt;沙丘 &amp; 2&gt;</b>\n\n"));
        assert!(html.contains("电影 · 2024 · ★ 8.6\n媒体库：电影\n"));
        assert!(html.contains(
            "<blockquote expandable>简介：这是一段包含 &lt;特殊标签&gt; &amp; 符号的超长剧情简介，用来测试 Telegram 可折叠引用块的排版与转义是否完全正确。</blockquote>"
        ));
    }

    #[test]
    fn html_formatter_truncates_by_utf16_without_breaking_surrogates_or_tags() {
        let long_overview = format!("简介：{}", "🎬测试".repeat(400));
        let body = format!("电影 · 2024\n媒体库：电影\n{long_overview}");
        let html = format_telegram_html("🎬 新片入库 · 测试片名", &body, 1_024);

        assert!(html.contains("<blockquote expandable>"));
        assert!(html.ends_with("…</blockquote>"));

        // Strip tags and unescape entities to verify Telegram's UTF-16 length limit holds.
        let plain = html
            .replace("<b>", "")
            .replace("</b>", "")
            .replace("<blockquote expandable>", "")
            .replace("</blockquote>", "")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&amp;", "&");
        assert!(
            utf16_len(&plain) <= 1_024,
            "plain UTF-16 length {} exceeded 1024",
            utf16_len(&plain)
        );
    }

    #[test]
    fn photo_and_button_fallback_matchers_recognize_telegram_400_descriptions() {
        assert!(is_photo_fallback_description(
            "Bad Request: failed to get HTTP URL content"
        ));
        assert!(is_photo_fallback_description(
            "Bad Request: wrong type of the web page content"
        ));
        assert!(is_photo_fallback_description(
            "Bad Request: IMAGE_PROCESS_FAILED"
        ));
        assert!(!is_photo_fallback_description(
            "Bad Request: chat not found"
        ));

        assert!(is_button_url_fallback_description(
            "Bad Request: inline keyboard button URL 'http://192.168.1.2' is invalid"
        ));
        assert!(is_button_url_fallback_description(
            "Bad Request: Wrong HTTP URL"
        ));
        assert!(!is_button_url_fallback_description(
            "Bad Request: chat not found"
        ));

        assert!(is_entities_fallback_description(
            "Bad Request: can't parse entities: Unsupported start tag \"blockquote\""
        ));
    }

    #[test]
    fn classifies_common_telegram_400_and_403_descriptions_into_actionable_codes() {
        assert_eq!(
            classify_telegram_error_code(400, "Bad Request: chat not found"),
            ERROR_TELEGRAM_CHAT_NOT_FOUND
        );
        assert_eq!(
            classify_telegram_error_code(400, "Forbidden: bots can't send messages to bots"),
            ERROR_TELEGRAM_CHAT_IS_BOT
        );
        assert_eq!(
            classify_telegram_error_code(400, "Bad Request: message thread not found"),
            ERROR_TELEGRAM_THREAD_NOT_FOUND
        );
        assert_eq!(
            classify_telegram_error_code(
                400,
                "Bad Request: group chat was upgraded to a supergroup chat"
            ),
            ERROR_TELEGRAM_GROUP_UPGRADED
        );
        assert_eq!(
            classify_telegram_error_code(403, "Forbidden: bot was blocked by the user"),
            ERROR_TELEGRAM_BOT_BLOCKED
        );
        assert_eq!(
            classify_telegram_error_code(
                400,
                "Bad Request: not enough rights to send text messages to the chat"
            ),
            ERROR_TELEGRAM_NO_PERMISSION
        );
        assert_eq!(
            classify_telegram_error_code(400, "Bad Request: something completely new"),
            "telegram_code_400"
        );
    }

    #[test]
    fn detail_url_skips_loopback_and_single_label_hosts() {
        for skipped in [
            "http://localhost:8096/item/1",
            "http://127.0.0.1:8096/item/1",
            "http://[::1]:8096/item/1",
            "http://fnos:8096/item/1",
        ] {
            let event = json!({ "data": { "detailUrl": skipped } });
            assert!(
                extract_detail_url(&event).is_none(),
                "expected `{skipped}` to be skipped"
            );
        }
        let public = json!({ "data": { "detailUrl": "https://lux.example.com/item/1" } });
        assert_eq!(
            extract_detail_url(&public).as_deref(),
            Some("https://lux.example.com/item/1")
        );
    }

    #[test]
    fn plain_fallback_formatter_strips_no_text_and_respects_utf16_limit() {
        let plain = format_telegram_plain("🎬 <标题>", "第一行\n\n第二行 & 更多", 1_024);
        assert_eq!(plain, "🎬 <标题>\n\n第一行\n第二行 & 更多");
    }

    #[test]
    fn build_method_url_preserves_reverse_proxy_prefix() {
        let base = Url::parse("https://proxy.example.com/tg/").expect("valid base");
        let token = parse_bot_token(Some("123456:AA_test_token_12345")).expect("valid token");
        let url = build_method_url(&base, &token, "sendPhoto").expect("method url");
        assert_eq!(
            url.as_str(),
            "https://proxy.example.com/tg/bot123456:AA_test_token_12345/sendPhoto"
        );
    }

    #[test]
    fn inline_image_extraction_validates_mime_magic_and_redacts_debug() {
        let jpeg = vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10];
        let png = vec![0x89, b'P', b'N', b'G', b'\r', b'\n', 0x1A, b'\n', 0x00];
        let webp = b"RIFF\x12\x00\x00\x00WEBPVP8 ".to_vec();

        let target_jpeg = json!({
            "inlineImage": {
                "mimeType": "image/jpeg",
                "dataBase64": base64::engine::general_purpose::STANDARD.encode(&jpeg)
            }
        });
        let extracted = extract_inline_image(&target_jpeg).expect("valid jpeg");
        assert_eq!(extracted.mime_type, "image/jpeg");
        assert_eq!(extracted.filename, "cover.jpg");
        assert_eq!(extracted.bytes, jpeg);
        assert!(format!("{extracted:?}").contains("bytes_len: 6"));

        let target_png = json!({
            "inlineImage": {
                "mimeType": "image/png",
                "dataBase64": base64::engine::general_purpose::STANDARD.encode(&png)
            }
        });
        assert_eq!(
            extract_inline_image(&target_png)
                .expect("valid png")
                .filename,
            "cover.png"
        );

        let target_webp = json!({
            "inlineImage": {
                "mimeType": "image/webp",
                "dataBase64": base64::engine::general_purpose::STANDARD.encode(&webp)
            }
        });
        assert_eq!(
            extract_inline_image(&target_webp)
                .expect("valid webp")
                .filename,
            "cover.webp"
        );

        // Magic mismatch, unsupported MIME, invalid base64, and empty payload are ignored.
        for bad_target in [
            json!({
                "inlineImage": {
                    "mimeType": "image/jpeg",
                    "dataBase64": base64::engine::general_purpose::STANDARD.encode(&png)
                }
            }),
            json!({
                "inlineImage": {
                    "mimeType": "image/svg+xml",
                    "dataBase64": base64::engine::general_purpose::STANDARD.encode(b"<svg/>")
                }
            }),
            json!({
                "inlineImage": {
                    "mimeType": "image/jpeg",
                    "dataBase64": "%%%not-base64%%%"
                }
            }),
            json!({
                "inlineImage": {
                    "mimeType": "image/jpeg",
                    "dataBase64": ""
                }
            }),
        ] {
            assert!(extract_inline_image(&bad_target).is_none());
        }
    }

    #[test]
    fn public_http_url_classifier_distinguishes_public_and_lan_urls() {
        assert!(is_likely_public_http_url(
            "https://image.tmdb.org/t/p/w780/poster.jpg"
        ));
        assert!(is_likely_public_http_url("https://203.0.113.10/cover.jpg"));

        for non_public in [
            "http://127.0.0.1:8096/api/v1/items/1/images/Primary",
            "http://localhost:8096/api/v1/items/1/images/Primary",
            "http://192.168.1.10:8096/api/v1/items/1/images/Primary",
            "http://10.0.0.8:8096/api/v1/items/1/images/Primary",
            "http://100.64.0.2:8096/api/v1/items/1/images/Primary",
            "http://fnos.local:8096/api/v1/items/1/images/Primary",
            "http://fnos:8096/api/v1/items/1/images/Primary",
            "http://[fd00::1]:8096/api/v1/items/1/images/Primary",
        ] {
            assert!(
                !is_likely_public_http_url(non_public),
                "expected `{non_public}` to be treated as non-public"
            );
        }
    }

    #[test]
    fn multipart_photo_body_encodes_fields_and_binary_photo() {
        let image = InlineImage {
            mime_type: "image/jpeg",
            filename: "cover.jpg",
            bytes: vec![0xFF, 0xD8, 0xFF, 0xE0, 0xAA, 0xBB, 0xFF, 0xD9],
        };
        let (content_type, bytes) = build_multipart_photo_body(
            &[
                ("chat_id", "-1001234567890".to_owned()),
                ("caption", "<b>Test</b>".to_owned()),
                ("parse_mode", "HTML".to_owned()),
            ],
            &image,
        );
        let boundary = content_type
            .strip_prefix("multipart/form-data; boundary=")
            .expect("multipart boundary header");
        assert!(!boundary.is_empty());

        let header_marker = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"photo\"; filename=\"cover.jpg\"\r\nContent-Type: image/jpeg\r\n\r\n"
        );
        let photo_pos = bytes
            .windows(header_marker.len())
            .position(|window| window == header_marker.as_bytes())
            .expect("photo part header present");
        let binary_start = photo_pos + header_marker.len();
        assert_eq!(
            &bytes[binary_start..binary_start + image.bytes.len()],
            image.bytes.as_slice()
        );
        let closing = format!("\r\n--{boundary}--\r\n");
        assert!(bytes.ends_with(closing.as_bytes()));
    }
}
