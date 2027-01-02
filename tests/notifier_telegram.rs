//! Contract tests for the Telegram Bot notifier plugin process.
//!
//! Every test drives the real `lux-plugin-notifier-telegram` binary over the stdio JSON-RPC
//! protocol against a local mock Telegram Bot API server. No test reaches the public Telegram API,
//! and every Bot Token used here is a synthetic test value.

use std::{
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::post,
};
use base64::Engine as _;
use luxd::application::plugin_protocol::{
    NotificationSendRpcResult, NotificationSendStatus, PluginManifest, PluginRequest,
    PluginResponse,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::Command,
};

const PLUGIN_BIN: &str = env!("CARGO_BIN_EXE_lux-plugin-notifier-telegram");
const TEST_BOT_TOKEN: &str = "123456789:AAH_synthetic_test_token_0123456789";
const TEST_CHAT_ID: &str = "-1001234567890";

#[derive(Clone, Copy, Debug)]
enum PrivateNetwork {
    Approved,
    Denied,
}

#[derive(Clone)]
struct MockReply {
    status: StatusCode,
    body: MockBody,
    retry_after: Option<&'static str>,
    delay: Option<Duration>,
}

#[derive(Clone)]
enum MockBody {
    Json(Value),
    Raw(String),
}

impl MockReply {
    fn ok(message_id: i64) -> Self {
        Self {
            status: StatusCode::OK,
            body: MockBody::Json(json!({
                "ok": true,
                "result": { "message_id": message_id }
            })),
            retry_after: None,
            delay: None,
        }
    }

    fn telegram_error(status: u16, error_code: i64, description: &str) -> Self {
        Self {
            status: StatusCode::from_u16(status).expect("valid status"),
            body: MockBody::Json(json!({
                "ok": false,
                "error_code": error_code,
                "description": description
            })),
            retry_after: None,
            delay: None,
        }
    }

    fn rate_limited(retry_after: i64) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            body: MockBody::Json(json!({
                "ok": false,
                "error_code": 429,
                "description": "Too Many Requests: retry after",
                "parameters": { "retry_after": retry_after }
            })),
            retry_after: None,
            delay: None,
        }
    }

    fn raw(status: u16, text: String) -> Self {
        Self {
            status: StatusCode::from_u16(status).expect("valid status"),
            body: MockBody::Raw(text),
            retry_after: None,
            delay: None,
        }
    }

    fn delayed(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }
}

#[derive(Clone, Debug)]
struct RecordedRequest {
    bot_segment: String,
    method: String,
    content_type: Option<String>,
    body: Value,
    raw_body: Vec<u8>,
}

struct MockState {
    replies: Mutex<Vec<MockReply>>,
    default_reply: MockReply,
    requests: Mutex<Vec<RecordedRequest>>,
}

impl MockState {
    fn requests(&self) -> Vec<RecordedRequest> {
        self.requests
            .lock()
            .expect("mock request log is not poisoned")
            .clone()
    }

    fn next_reply(&self) -> MockReply {
        let mut queue = self
            .replies
            .lock()
            .expect("mock reply queue is not poisoned");
        if queue.is_empty() {
            self.default_reply.clone()
        } else {
            queue.remove(0)
        }
    }
}

struct MockServer {
    base_url: String,
    state: Arc<MockState>,
    handle: tokio::task::JoinHandle<()>,
}

impl MockServer {
    async fn start(default_reply: MockReply) -> Result<Self, Box<dyn std::error::Error>> {
        Self::start_sequence(Vec::new(), default_reply).await
    }

    async fn start_sequence(
        replies: Vec<MockReply>,
        default_reply: MockReply,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let state = Arc::new(MockState {
            replies: Mutex::new(replies),
            default_reply,
            requests: Mutex::new(Vec::new()),
        });
        let app = Router::new()
            .route("/{bot_segment}/{method}", post(handle_telegram))
            .route("/tg-proxy/{bot_segment}/{method}", post(handle_telegram))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self {
            base_url: format!("http://{address}"),
            state,
            handle,
        })
    }

    fn api_base(&self) -> String {
        self.base_url.clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn handle_telegram(
    State(state): State<Arc<MockState>>,
    Path((bot_segment, method)): Path<(String, String)>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Response {
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let body = serde_json::from_slice::<Value>(&raw_body).unwrap_or(Value::Null);
    state
        .requests
        .lock()
        .expect("mock request log is not poisoned")
        .push(RecordedRequest {
            bot_segment,
            method,
            content_type,
            body,
            raw_body: raw_body.to_vec(),
        });
    let reply = state.next_reply();
    if let Some(delay) = reply.delay {
        tokio::time::sleep(delay).await;
    }
    let mut response = match reply.body {
        MockBody::Json(value) => (reply.status, Json(value)).into_response(),
        MockBody::Raw(text) => Response::builder()
            .status(reply.status)
            .header("content-type", "application/json")
            .body(Body::from(text))
            .expect("valid mock response"),
    };
    if let Some(retry_after) = reply.retry_after {
        response.headers_mut().insert(
            "retry-after",
            HeaderValue::from_str(retry_after).expect("valid retry-after"),
        );
    }
    response
}

fn send_request(
    secret: Option<&str>,
    config: Value,
    event_data: Value,
    approval: PrivateNetwork,
) -> PluginRequest {
    send_request_with_inline_image(secret, config, event_data, None, approval)
}

fn send_request_with_inline_image(
    secret: Option<&str>,
    config: Value,
    event_data: Value,
    inline_image: Option<Value>,
    approval: PrivateNetwork,
) -> PluginRequest {
    let allow_private_network = matches!(approval, PrivateNetwork::Approved);
    let mut target = json!({
        "url": "",
        "allowPrivateNetwork": allow_private_network
    });
    if let Some(inline_image) = inline_image {
        target["inlineImage"] = inline_image;
    }
    let mut params = json!({
        "event": {
            "schemaVersion": 1,
            "eventId": "event-tg-1",
            "eventType": "MEDIA_ADDED",
            "occurredAt": 1_700_000_000_i64,
            "serverId": "server-1",
            "data": event_data
        },
        "target": target,
        "config": config
    });
    if let Some(secret) = secret {
        params["secret"] = json!(secret);
    }
    PluginRequest::new("send", "notification.send", params)
}

fn rich_media_event_data() -> Value {
    json!({
        "title": "🎬 新片入库 · <沙丘 & 2>（2024）",
        "content": "电影 · 2024 · ★ 8.6 · 2160P DV HEVC\n媒体库：电影\n简介：保罗·厄崔迪与弗雷曼人携手反击哈克南家族，揭开厄拉科斯星球的命运篇章，包含 <特殊字符> & 转义验证。",
        "source": "lux",
        "timestamp": "2023-11-14T22:13:20Z",
        "image": "https://image.tmdb.org/t/p/w780/poster.jpg",
        "link": "https://lux.example.com/items/movie-1"
    })
}

fn plain_event_data() -> Value {
    json!({
        "title": "✅ 电影扫描完成",
        "content": "新增 3 项，更新 1 项\n媒体库：电影",
        "source": "lux",
        "timestamp": "2023-11-14T22:13:20Z"
    })
}

struct PluginRun {
    responses: Vec<PluginResponse>,
    logs: String,
}

async fn run_plugin(requests: Vec<PluginRequest>) -> Result<PluginRun, Box<dyn std::error::Error>> {
    let mut child = Command::new(PLUGIN_BIN)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_remove("LUX_PROXY_URL")
        .spawn()?;

    let mut stdin = child.stdin.take().expect("plugin stdin is piped");
    let stdout = child.stdout.take().expect("plugin stdout is piped");
    let mut stderr = child.stderr.take().expect("plugin stderr is piped");

    let stderr_task = tokio::spawn(async move {
        let mut logs = String::new();
        let _ = stderr.read_to_string(&mut logs).await;
        logs
    });

    let mut lines = BufReader::new(stdout).lines();
    let mut responses = Vec::with_capacity(requests.len());
    for request in requests {
        let encoded = serde_json::to_string(&request)?;
        stdin.write_all(encoded.as_bytes()).await?;
        stdin.write_all(b"\n").await?;
        stdin.flush().await?;
        let line = lines
            .next_line()
            .await?
            .ok_or("plugin closed stdout before responding")?;
        responses.push(serde_json::from_str::<PluginResponse>(&line)?);
    }

    let shutdown = PluginRequest::new("shutdown", "plugin.shutdown", json!({}));
    stdin
        .write_all(format!("{}\n", serde_json::to_string(&shutdown)?).as_bytes())
        .await?;
    stdin.flush().await?;
    let _ = lines.next_line().await?;
    drop(stdin);

    let status = child.wait().await?;
    assert!(status.success(), "plugin process exited with {status}");
    let logs = stderr_task.await?;
    Ok(PluginRun { responses, logs })
}

fn result_of(response: &PluginResponse) -> NotificationSendRpcResult {
    assert!(
        response.error.is_none(),
        "unexpected RPC error: {:?}",
        response.error
    );
    serde_json::from_value(
        response
            .result
            .clone()
            .expect("notification response should contain a result"),
    )
    .expect("result should decode as NotificationSendRpcResult")
}

fn encoded_response(response: &PluginResponse) -> String {
    serde_json::to_string(response).expect("response encodes to JSON")
}

#[tokio::test]
async fn delivers_rich_photo_card_with_expandable_overview_topic_silent_and_detail_button()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start(MockReply::ok(9001)).await?;
    let run = run_plugin(vec![send_request(
        Some(TEST_BOT_TOKEN),
        json!({
            "chatId": TEST_CHAT_ID,
            "messageThreadId": 42,
            "messageMode": "auto",
            "captionPosition": "above",
            "includeDetailButton": true,
            "disableNotification": true,
            "apiBase": server.api_base()
        }),
        rich_media_event_data(),
        PrivateNetwork::Approved,
    )])
    .await?;

    let result = result_of(&run.responses[0]);
    assert_eq!(result.status, NotificationSendStatus::Delivered);
    assert_eq!(result.provider_request_id.as_deref(), Some("9001"));

    let requests = server.state.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].bot_segment, format!("bot{TEST_BOT_TOKEN}"));
    assert_eq!(requests[0].method, "sendPhoto");
    assert_eq!(requests[0].body["chat_id"], TEST_CHAT_ID);
    assert_eq!(requests[0].body["message_thread_id"], 42);
    assert_eq!(
        requests[0].body["photo"],
        "https://image.tmdb.org/t/p/w780/poster.jpg"
    );
    assert_eq!(requests[0].body["parse_mode"], "HTML");
    assert_eq!(requests[0].body["show_caption_above_media"], true);
    assert_eq!(requests[0].body["disable_notification"], true);
    assert_eq!(
        requests[0].body["reply_markup"]["inline_keyboard"][0][0]["url"],
        "https://lux.example.com/items/movie-1"
    );

    let caption = requests[0].body["caption"]
        .as_str()
        .expect("caption should be a string");
    assert!(caption.starts_with("<b>🎬 新片入库 · &lt;沙丘 &amp; 2&gt;（2024）</b>\n\n"));
    assert!(caption.contains("<blockquote expandable>简介：保罗·厄崔迪"));
    assert!(caption.contains("&lt;特殊字符&gt; &amp; 转义验证。</blockquote>"));
    Ok(())
}

#[tokio::test]
async fn falls_back_from_send_photo_to_send_message_when_telegram_cannot_fetch_poster()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start_sequence(
        vec![
            MockReply::telegram_error(400, 400, "Bad Request: failed to get HTTP URL content"),
            MockReply::ok(9002),
        ],
        MockReply::ok(9002),
    )
    .await?;

    let run = run_plugin(vec![send_request(
        Some(TEST_BOT_TOKEN),
        json!({
            "chatId": "@lux_channel",
            "messageMode": "auto",
            "apiBase": server.api_base()
        }),
        rich_media_event_data(),
        PrivateNetwork::Approved,
    )])
    .await?;

    let result = result_of(&run.responses[0]);
    assert_eq!(result.status, NotificationSendStatus::Delivered);
    assert_eq!(result.provider_request_id.as_deref(), Some("9002"));

    let requests = server.state.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].method, "sendPhoto");
    assert_eq!(requests[1].method, "sendMessage");
    assert_eq!(requests[1].body["chat_id"], "@lux_channel");
    assert_eq!(
        requests[1].body["link_preview_options"]["is_disabled"],
        true
    );
    assert_eq!(
        requests[1].body["reply_markup"]["inline_keyboard"][0][0]["url"],
        "https://lux.example.com/items/movie-1"
    );
    Ok(())
}

#[tokio::test]
async fn falls_back_without_inline_button_when_telegram_rejects_button_url()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start_sequence(
        vec![
            MockReply::telegram_error(
                400,
                400,
                "Bad Request: inline keyboard button URL 'http://192.168.1.5' is invalid",
            ),
            MockReply::ok(9003),
        ],
        MockReply::ok(9003),
    )
    .await?;

    let run = run_plugin(vec![send_request(
        Some(TEST_BOT_TOKEN),
        json!({
            "chatId": TEST_CHAT_ID,
            "messageMode": "text",
            "apiBase": server.api_base()
        }),
        rich_media_event_data(),
        PrivateNetwork::Approved,
    )])
    .await?;

    let result = result_of(&run.responses[0]);
    assert_eq!(result.status, NotificationSendStatus::Delivered);
    assert_eq!(result.provider_request_id.as_deref(), Some("9003"));

    let requests = server.state.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].body.get("reply_markup").is_some());
    assert!(requests[1].body.get("reply_markup").is_none());
    Ok(())
}

#[tokio::test]
async fn supports_compact_link_preview_text_mode_and_reverse_proxy_prefix()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start(MockReply::ok(9004)).await?;
    let proxy_base = format!("{}/tg-proxy", server.api_base());
    let run = run_plugin(vec![
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({
                "chatId": TEST_CHAT_ID,
                "messageMode": "compact",
                "captionPosition": "below",
                "apiBase": proxy_base
            }),
            rich_media_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({
                "chatId": TEST_CHAT_ID,
                "messageMode": "text",
                "includeDetailButton": false,
                "apiBase": server.api_base()
            }),
            rich_media_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({
                "chatId": TEST_CHAT_ID,
                "messageMode": "auto",
                "apiBase": server.api_base()
            }),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
    ])
    .await?;

    for response in &run.responses {
        assert_eq!(
            result_of(response).status,
            NotificationSendStatus::Delivered
        );
    }

    let requests = server.state.requests();
    assert_eq!(requests.len(), 3);

    // Compact mode uses sendMessage with small media preview above text.
    assert_eq!(requests[0].method, "sendMessage");
    assert_eq!(
        requests[0].body["link_preview_options"]["is_disabled"],
        false
    );
    assert_eq!(
        requests[0].body["link_preview_options"]["url"],
        "https://image.tmdb.org/t/p/w780/poster.jpg"
    );
    assert_eq!(
        requests[0].body["link_preview_options"]["prefer_small_media"],
        true
    );
    assert_eq!(
        requests[0].body["link_preview_options"]["show_above_text"],
        true
    );

    // Text mode suppresses preview and respects includeDetailButton: false.
    assert_eq!(requests[1].method, "sendMessage");
    assert_eq!(
        requests[1].body["link_preview_options"]["is_disabled"],
        true
    );
    assert!(requests[1].body.get("reply_markup").is_none());

    // Auto mode without image sends plain sendMessage directly.
    assert_eq!(requests[2].method, "sendMessage");
    assert_eq!(
        requests[2].body["link_preview_options"]["is_disabled"],
        true
    );
    Ok(())
}

#[tokio::test]
async fn classifies_rate_limit_server_errors_and_permanent_failures()
-> Result<(), Box<dyn std::error::Error>> {
    let rate_limited = MockServer::start(MockReply::rate_limited(37)).await?;
    let unauthorized =
        MockServer::start(MockReply::telegram_error(401, 401, "Unauthorized")).await?;
    let bad_chat = MockServer::start(MockReply::telegram_error(
        400,
        400,
        "Bad Request: chat not found",
    ))
    .await?;
    let server_error =
        MockServer::start(MockReply::telegram_error(502, 502, "Bad Gateway")).await?;
    let oversized = MockServer::start(MockReply::raw(200, "x".repeat(80 * 1024))).await?;
    let invalid_json = MockServer::start(MockReply::raw(200, "not-json".to_owned())).await?;

    let run = run_plugin(vec![
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": rate_limited.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": unauthorized.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": bad_chat.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": server_error.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": oversized.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": invalid_json.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
    ])
    .await?;

    let r0 = result_of(&run.responses[0]);
    assert_eq!(r0.status, NotificationSendStatus::Retryable);
    assert_eq!(r0.error_code.as_deref(), Some("provider_rate_limited"));
    assert_eq!(r0.retry_after_seconds, Some(37));

    let r1 = result_of(&run.responses[1]);
    assert_eq!(r1.status, NotificationSendStatus::Failed);
    assert_eq!(r1.error_code.as_deref(), Some("telegram_code_401"));

    let r2 = result_of(&run.responses[2]);
    assert_eq!(r2.status, NotificationSendStatus::Failed);
    assert_eq!(r2.error_code.as_deref(), Some("telegram_chat_not_found"));

    let r3 = result_of(&run.responses[3]);
    assert_eq!(r3.status, NotificationSendStatus::Retryable);

    let r4 = result_of(&run.responses[4]);
    assert_eq!(r4.status, NotificationSendStatus::Failed);
    assert_eq!(
        r4.error_code.as_deref(),
        Some("provider_response_too_large")
    );

    let r5 = result_of(&run.responses[5]);
    assert_eq!(r5.status, NotificationSendStatus::Failed);
    assert_eq!(r5.error_code.as_deref(), Some("provider_invalid_response"));
    Ok(())
}

#[tokio::test]
async fn classifies_specific_telegram_400_403_reasons_and_falls_back_from_html_entities_error()
-> Result<(), Box<dyn std::error::Error>> {
    let chat_is_bot = MockServer::start(MockReply::telegram_error(
        400,
        400,
        "Forbidden: bots can't send messages to bots",
    ))
    .await?;
    let missing_thread = MockServer::start(MockReply::telegram_error(
        400,
        400,
        "Bad Request: message thread not found",
    ))
    .await?;
    let blocked = MockServer::start(MockReply::telegram_error(
        403,
        403,
        "Forbidden: bot was blocked by the user",
    ))
    .await?;
    let no_rights = MockServer::start(MockReply::telegram_error(
        400,
        400,
        "Bad Request: not enough rights to send text messages to the chat",
    ))
    .await?;
    let entities_fallback = MockServer::start_sequence(
        vec![
            MockReply::telegram_error(
                400,
                400,
                "Bad Request: can't parse entities: Unsupported start tag \"blockquote\"",
            ),
            MockReply::ok(404),
        ],
        MockReply::ok(404),
    )
    .await?;
    let image_process_fallback = MockServer::start_sequence(
        vec![
            MockReply::telegram_error(400, 400, "Bad Request: IMAGE_PROCESS_FAILED"),
            MockReply::ok(405),
        ],
        MockReply::ok(405),
    )
    .await?;

    let run = run_plugin(vec![
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": chat_is_bot.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({
                "chatId": TEST_CHAT_ID,
                "messageThreadId": 99,
                "apiBase": missing_thread.api_base()
            }),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": blocked.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": no_rights.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": entities_fallback.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": image_process_fallback.api_base()}),
            rich_media_event_data(),
            PrivateNetwork::Approved,
        ),
    ])
    .await?;

    let r0 = result_of(&run.responses[0]);
    assert_eq!(r0.status, NotificationSendStatus::Failed);
    assert_eq!(r0.error_code.as_deref(), Some("telegram_chat_is_bot"));

    let r1 = result_of(&run.responses[1]);
    assert_eq!(r1.status, NotificationSendStatus::Failed);
    assert_eq!(r1.error_code.as_deref(), Some("telegram_thread_not_found"));

    let r2 = result_of(&run.responses[2]);
    assert_eq!(r2.status, NotificationSendStatus::Failed);
    assert_eq!(r2.error_code.as_deref(), Some("telegram_bot_blocked"));

    let r3 = result_of(&run.responses[3]);
    assert_eq!(r3.status, NotificationSendStatus::Failed);
    assert_eq!(r3.error_code.as_deref(), Some("telegram_no_permission"));

    let r4 = result_of(&run.responses[4]);
    assert_eq!(r4.status, NotificationSendStatus::Delivered);
    assert_eq!(r4.provider_request_id.as_deref(), Some("404"));
    let entity_requests = entities_fallback.state.requests();
    assert_eq!(entity_requests.len(), 2);
    assert_eq!(entity_requests[0].body["parse_mode"], "HTML");
    assert!(entity_requests[1].body.get("parse_mode").is_none());
    assert!(
        !entity_requests[1].body["text"]
            .as_str()
            .unwrap_or_default()
            .contains("<b>")
    );

    let r5 = result_of(&run.responses[5]);
    assert_eq!(r5.status, NotificationSendStatus::Delivered);
    assert_eq!(r5.provider_request_id.as_deref(), Some("405"));
    let photo_requests = image_process_fallback.state.requests();
    assert_eq!(photo_requests.len(), 2);
    assert_eq!(photo_requests[0].method, "sendPhoto");
    assert_eq!(photo_requests[1].method, "sendMessage");
    Ok(())
}

#[tokio::test]
async fn rejects_bad_secrets_bad_configs_and_disallowed_destinations()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start(MockReply::ok(1)).await?;
    let run = run_plugin(vec![
        // Missing secret
        send_request(
            None,
            json!({"chatId": TEST_CHAT_ID, "apiBase": server.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        // Malformed secret
        send_request(
            Some("not-a-valid-bot-token"),
            json!({"chatId": TEST_CHAT_ID, "apiBase": server.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        // Invalid chatId
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": "bad chat", "apiBase": server.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        // Loopback denied when private network is not approved
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": server.api_base()}),
            plain_event_data(),
            PrivateNetwork::Denied,
        ),
        // Cloud metadata always rejected even when private network is approved
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": "https://169.254.169.254"}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
        // Non-loopback plaintext HTTP rejected to protect bot token in URL path
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": "http://10.0.0.5"}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
    ])
    .await?;

    let codes: Vec<_> = run
        .responses
        .iter()
        .map(|response| {
            let result = result_of(response);
            assert_eq!(result.status, NotificationSendStatus::Failed);
            result.error_code
        })
        .collect();
    assert_eq!(
        codes,
        vec![
            Some("missing_secret".to_owned()),
            Some("invalid_secret".to_owned()),
            Some("invalid_config".to_owned()),
            Some("destination_not_allowed".to_owned()),
            Some("destination_not_allowed".to_owned()),
            Some("invalid_config".to_owned()),
        ]
    );
    assert!(server.state.requests().is_empty());
    Ok(())
}

#[tokio::test]
async fn keeps_bot_token_and_api_base_out_of_results_and_logs()
-> Result<(), Box<dyn std::error::Error>> {
    let ok_server = MockServer::start(MockReply::ok(77)).await?;
    let timeout_server =
        MockServer::start(MockReply::ok(78).delayed(Duration::from_secs(10))).await?;

    let run = run_plugin(vec![
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": ok_server.api_base()}),
            rich_media_event_data(),
            PrivateNetwork::Approved,
        ),
        send_request(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": timeout_server.api_base()}),
            plain_event_data(),
            PrivateNetwork::Approved,
        ),
    ])
    .await?;

    assert_eq!(
        result_of(&run.responses[0]).status,
        NotificationSendStatus::Delivered
    );
    let timeout_result = result_of(&run.responses[1]);
    assert_eq!(timeout_result.status, NotificationSendStatus::Retryable);
    assert_eq!(
        timeout_result.error_code.as_deref(),
        Some("provider_timeout")
    );

    let all_responses = run
        .responses
        .iter()
        .map(encoded_response)
        .collect::<Vec<_>>()
        .join("\n");
    for secret_fragment in [
        TEST_BOT_TOKEN,
        "AAH_synthetic_test_token",
        &ok_server.api_base(),
        &timeout_server.api_base(),
        "127.0.0.1",
    ] {
        assert!(
            !all_responses.contains(secret_fragment),
            "RPC results leaked `{secret_fragment}`"
        );
        assert!(
            !run.logs.contains(secret_fragment),
            "plugin logs leaked `{secret_fragment}`: {}",
            run.logs
        );
    }
    Ok(())
}

#[tokio::test]
async fn uploads_inline_cover_via_multipart_and_falls_back_cleanly()
-> Result<(), Box<dyn std::error::Error>> {
    let jpeg_bytes = vec![
        0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0x00, 0x01, 0x01, 0x00, 0xFF,
        0xD9,
    ];
    let encoded_jpeg = base64::engine::general_purpose::STANDARD.encode(&jpeg_bytes);
    let inline_image = json!({
        "mimeType": "image/jpeg",
        "filename": "cover.jpg",
        "dataBase64": encoded_jpeg,
    });

    // 1. No public image URL -> direct multipart upload with all form fields and raw bytes.
    let direct_multipart = MockServer::start(MockReply::ok(501)).await?;
    // 2. LAN image URL + inline image -> prefers multipart upload directly.
    let lan_prefers_multipart = MockServer::start(MockReply::ok(502)).await?;
    // 3. Public image URL fails 400 -> falls back to multipart upload -> succeeds.
    let url_to_multipart = MockServer::start_sequence(
        vec![
            MockReply::telegram_error(400, 400, "Bad Request: failed to get HTTP URL content"),
            MockReply::ok(503),
        ],
        MockReply::ok(503),
    )
    .await?;
    // 4. Multipart upload rejected 400 -> falls back to sendMessage -> succeeds.
    let multipart_to_text = MockServer::start_sequence(
        vec![
            MockReply::telegram_error(400, 400, "Bad Request: IMAGE_PROCESS_FAILED"),
            MockReply::ok(504),
        ],
        MockReply::ok(504),
    )
    .await?;
    // 5. Invalid inline image (magic mismatch) -> safely ignored and delivered as sendMessage.
    let invalid_inline = MockServer::start(MockReply::ok(505)).await?;

    let mut lan_event = plain_event_data();
    lan_event["image"] = json!("http://192.168.1.20:8096/api/v1/items/ep-1/images/Primary");
    lan_event["link"] = json!("https://lux.example.com/items/ep-1");

    let run = run_plugin(vec![
        send_request_with_inline_image(
            Some(TEST_BOT_TOKEN),
            json!({
                "chatId": TEST_CHAT_ID,
                "messageThreadId": 7,
                "captionPosition": "above",
                "disableNotification": true,
                "apiBase": direct_multipart.api_base()
            }),
            json!({
                "title": "📺 剧集更新 · 三体",
                "content": "第 1 季 第 1 集\n媒体库：剧集",
                "link": "https://lux.example.com/items/series-1"
            }),
            Some(inline_image.clone()),
            PrivateNetwork::Approved,
        ),
        send_request_with_inline_image(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": lan_prefers_multipart.api_base()}),
            lan_event,
            Some(inline_image.clone()),
            PrivateNetwork::Approved,
        ),
        send_request_with_inline_image(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": url_to_multipart.api_base()}),
            rich_media_event_data(),
            Some(inline_image.clone()),
            PrivateNetwork::Approved,
        ),
        send_request_with_inline_image(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": multipart_to_text.api_base()}),
            plain_event_data(),
            Some(inline_image),
            PrivateNetwork::Approved,
        ),
        send_request_with_inline_image(
            Some(TEST_BOT_TOKEN),
            json!({"chatId": TEST_CHAT_ID, "apiBase": invalid_inline.api_base()}),
            plain_event_data(),
            Some(json!({
                "mimeType": "image/jpeg",
                "dataBase64": base64::engine::general_purpose::STANDARD.encode(b"not-a-jpeg")
            })),
            PrivateNetwork::Approved,
        ),
    ])
    .await?;

    // 1. Direct multipart assertions
    let r0 = result_of(&run.responses[0]);
    assert_eq!(r0.status, NotificationSendStatus::Delivered);
    assert_eq!(r0.provider_request_id.as_deref(), Some("501"));
    let reqs0 = direct_multipart.state.requests();
    assert_eq!(reqs0.len(), 1);
    assert_eq!(reqs0[0].method, "sendPhoto");
    let ct0 = reqs0[0]
        .content_type
        .as_deref()
        .expect("multipart content-type");
    assert!(ct0.starts_with("multipart/form-data; boundary="));
    let raw0 = String::from_utf8_lossy(&reqs0[0].raw_body);
    assert!(raw0.contains("name=\"chat_id\"\r\n\r\n-1001234567890"));
    assert!(raw0.contains("name=\"message_thread_id\"\r\n\r\n7"));
    assert!(raw0.contains("name=\"parse_mode\"\r\n\r\nHTML"));
    assert!(raw0.contains("name=\"show_caption_above_media\"\r\n\r\ntrue"));
    assert!(raw0.contains("name=\"disable_notification\"\r\n\r\ntrue"));
    assert!(raw0.contains("name=\"reply_markup\""));
    assert!(raw0.contains("https://lux.example.com/items/series-1"));
    assert!(raw0.contains("name=\"photo\"; filename=\"cover.jpg\"\r\nContent-Type: image/jpeg"));
    assert!(
        reqs0[0]
            .raw_body
            .windows(jpeg_bytes.len())
            .any(|window| window == jpeg_bytes.as_slice()),
        "uploaded multipart body must contain exact JPEG bytes"
    );

    // 2. LAN image URL skipped in favor of multipart upload
    let r1 = result_of(&run.responses[1]);
    assert_eq!(r1.status, NotificationSendStatus::Delivered);
    assert_eq!(r1.provider_request_id.as_deref(), Some("502"));
    let reqs1 = lan_prefers_multipart.state.requests();
    assert_eq!(reqs1.len(), 1);
    assert_eq!(reqs1[0].method, "sendPhoto");
    assert!(
        reqs1[0]
            .content_type
            .as_deref()
            .unwrap_or_default()
            .starts_with("multipart/form-data; boundary=")
    );

    // 3. Public URL 400 -> multipart upload retry
    let r2 = result_of(&run.responses[2]);
    assert_eq!(r2.status, NotificationSendStatus::Delivered);
    assert_eq!(r2.provider_request_id.as_deref(), Some("503"));
    let reqs2 = url_to_multipart.state.requests();
    assert_eq!(reqs2.len(), 2);
    assert_eq!(reqs2[0].method, "sendPhoto");
    assert_eq!(
        reqs2[0].body["photo"],
        "https://image.tmdb.org/t/p/w780/poster.jpg"
    );
    assert_eq!(reqs2[1].method, "sendPhoto");
    assert!(
        reqs2[1]
            .content_type
            .as_deref()
            .unwrap_or_default()
            .starts_with("multipart/form-data; boundary=")
    );

    // 4. Multipart 400 -> sendMessage fallback
    let r3 = result_of(&run.responses[3]);
    assert_eq!(r3.status, NotificationSendStatus::Delivered);
    assert_eq!(r3.provider_request_id.as_deref(), Some("504"));
    let reqs3 = multipart_to_text.state.requests();
    assert_eq!(reqs3.len(), 2);
    assert_eq!(reqs3[0].method, "sendPhoto");
    assert!(
        reqs3[0]
            .content_type
            .as_deref()
            .unwrap_or_default()
            .starts_with("multipart/form-data; boundary=")
    );
    assert_eq!(reqs3[1].method, "sendMessage");

    // 5. Invalid inline image ignored cleanly
    let r4 = result_of(&run.responses[4]);
    assert_eq!(r4.status, NotificationSendStatus::Delivered);
    assert_eq!(r4.provider_request_id.as_deref(), Some("505"));
    let reqs4 = invalid_inline.state.requests();
    assert_eq!(reqs4.len(), 1);
    assert_eq!(reqs4[0].method, "sendMessage");

    // Ensure inline image base64 payload never leaks into RPC results or stderr logs.
    let all_responses = run
        .responses
        .iter()
        .map(encoded_response)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!all_responses.contains(&encoded_jpeg));
    assert!(!run.logs.contains(&encoded_jpeg));
    Ok(())
}

#[test]
fn manifest_declares_single_secret_and_passes_host_validation() {
    let manifest = PluginManifest::from_value(
        serde_json::from_str(
            &include_str!("../manifests/org.lux.notifier.telegram.json")
                .replace("__VERSION__", "0.2.0")
                .replace(
                    "__ENTRYPOINT__",
                    "binaries/${platform}-${arch}/lux-plugin-notifier-telegram",
                ),
        )
        .expect("telegram manifest is valid JSON"),
    )
    .expect("telegram manifest passes Lux host validation");

    assert_eq!(manifest.id, "org.lux.notifier.telegram");
    assert_eq!(manifest.plugin_type, "notification");
    assert_eq!(manifest.category, "NOTIFICATION");
    assert_eq!(manifest.capabilities, vec!["notification.send"]);
    assert_eq!(manifest.version, "0.2.0");
    assert_eq!(
        manifest.compatible_editions,
        vec!["lux".to_owned(), "lux-hexgate".to_owned()]
    );

    let secret_fields: Vec<_> = manifest
        .config_fields
        .iter()
        .filter(|field| field.key == "secret")
        .collect();
    assert_eq!(secret_fields.len(), 1);
    assert_eq!(secret_fields[0].input_type, "password");
    assert!(secret_fields[0].sensitive);
    assert!(secret_fields[0].required);
    assert!(secret_fields[0].default_value.is_none());

    for field in &manifest.config_fields {
        if field.key != "secret" {
            assert!(
                !field.sensitive,
                "field `{}` must not be sensitive",
                field.key
            );
            assert_ne!(
                field.input_type, "password",
                "field `{}` must not use password type",
                field.key
            );
        }
    }
}
