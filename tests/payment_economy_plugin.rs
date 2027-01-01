use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
    sync::{Arc, Mutex},
};

use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode},
    routing::{get, post},
};
use chrono::Utc;
use http_body_util::BodyExt as _;
use luxd::application::{
    payment_economy::{
        PaymentEconomyService,
        economy::BAN_REASON_EXPIRED_GRACE,
        gateways::{cents_to_yuan, sign_epay_params, sign_xorpay_callback},
        host_client::{
            HostFuture, HostGateway, HostNotificationsSendRequest, HostNotificationsSendResult,
            HostUserRecord, HostUsersCreateRequest, HostUsersListRequest, HostUsersListResult,
            HostUsersSetBanStateRequest, HostUsersSetExpirationRequest, HostUsersSetGroupRequest,
        },
        legacy_import::import_legacy,
        ui::build_ui_router,
        webhook::build_webhook_router,
    },
    plugin_protocol::PluginRequest,
};
use serde_json::{Value, json};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::str::FromStr;
use tower::ServiceExt as _;

#[derive(Default)]
struct MockHostState {
    users: HashMap<String, HostUserRecord>,
    notifications: Vec<HostNotificationsSendRequest>,
    next_id: usize,
}

#[derive(Clone, Default)]
struct MockHostGateway {
    state: Arc<Mutex<MockHostState>>,
}

impl MockHostGateway {
    fn seed_user(&self, user: HostUserRecord) {
        let mut guard = self.state.lock().unwrap();
        guard.users.insert(user.id.clone(), user);
    }

    fn user_by_username(&self, username: &str) -> Option<HostUserRecord> {
        let guard = self.state.lock().unwrap();
        guard
            .users
            .values()
            .find(|u| u.username.eq_ignore_ascii_case(username))
            .cloned()
    }

    fn notifications(&self) -> Vec<HostNotificationsSendRequest> {
        self.state.lock().unwrap().notifications.clone()
    }
}

impl HostGateway for MockHostGateway {
    fn get_user(&self, user_id: &str) -> HostFuture<'_, Option<HostUserRecord>> {
        let uid = user_id.to_owned();
        Box::pin(async move {
            let guard = self.state.lock().unwrap();
            Ok(guard.users.get(&uid).cloned())
        })
    }

    fn resolve_user_by_username(&self, username: &str) -> HostFuture<'_, Option<HostUserRecord>> {
        let uname = username.to_owned();
        Box::pin(async move {
            let guard = self.state.lock().unwrap();
            Ok(guard
                .users
                .values()
                .find(|u| u.username.eq_ignore_ascii_case(&uname))
                .cloned())
        })
    }

    fn list_users(&self, req: HostUsersListRequest) -> HostFuture<'_, HostUsersListResult> {
        Box::pin(async move {
            let guard = self.state.lock().unwrap();
            let mut all: Vec<HostUserRecord> = guard.users.values().cloned().collect();
            all.sort_by(|a, b| a.id.cmp(&b.id));
            let total = all.len() as u64;
            let limit = req.limit.unwrap_or(100) as usize;
            let start = (req.offset as usize).min(all.len());
            let end = (start + limit).min(all.len());
            Ok(HostUsersListResult {
                users: all[start..end].to_vec(),
                total,
                offset: req.offset,
                limit: limit as u32,
            })
        })
    }

    fn create_user(&self, req: HostUsersCreateRequest) -> HostFuture<'_, HostUserRecord> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            if guard
                .users
                .values()
                .any(|u| u.username.eq_ignore_ascii_case(&req.username))
            {
                return Err("username already exists".to_owned());
            }
            guard.next_id += 1;
            let id = format!("usr-{}", guard.next_id);
            let record = HostUserRecord {
                id: id.clone(),
                username: req.username.clone(),
                display_name: req.display_name.unwrap_or(req.username),
                role: "user".to_owned(),
                is_admin: false,
                is_disabled: false,
                disabled_reason: None,
                disabled_message: None,
                disabled_at: None,
                expires_at: req.expires_at,
                group_id: req.group_id,
                created_at: Some(Utc::now().timestamp()),
            };
            guard.users.insert(id, record.clone());
            Ok(record)
        })
    }

    fn set_expiration(&self, req: HostUsersSetExpirationRequest) -> HostFuture<'_, HostUserRecord> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            let user = guard
                .users
                .get_mut(&req.user_id)
                .ok_or_else(|| "user not found".to_owned())?;
            user.expires_at = req.expires_at;
            Ok(user.clone())
        })
    }

    fn set_ban_state(&self, req: HostUsersSetBanStateRequest) -> HostFuture<'_, HostUserRecord> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            let user = guard
                .users
                .get_mut(&req.user_id)
                .ok_or_else(|| "user not found".to_owned())?;
            user.is_disabled = req.disabled;
            user.disabled_reason = if req.disabled { req.reason } else { None };
            user.disabled_message = if req.disabled { req.message } else { None };
            user.disabled_at = if req.disabled {
                Some(Utc::now().timestamp())
            } else {
                None
            };
            Ok(user.clone())
        })
    }

    fn set_group(&self, req: HostUsersSetGroupRequest) -> HostFuture<'_, HostUserRecord> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            let user = guard
                .users
                .get_mut(&req.user_id)
                .ok_or_else(|| "user not found".to_owned())?;
            user.group_id = req.group_id;
            Ok(user.clone())
        })
    }

    fn send_notification(
        &self,
        req: HostNotificationsSendRequest,
    ) -> HostFuture<'_, HostNotificationsSendResult> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            guard.notifications.push(req);
            Ok(HostNotificationsSendResult {
                dispatched: true,
                event_id: Some("evt-1".to_owned()),
            })
        })
    }

    fn get_public_base_url(&self) -> HostFuture<'_, Option<String>> {
        Box::pin(async move { Ok(Some("https://lux.example.test".to_owned())) })
    }
}

fn temp_state_dir(prefix: &str) -> PathBuf {
    let base = std::env::var_os("TMPDIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let dir = base.join(format!("lux-pay-test-{prefix}-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn send_json(
    router: &Router,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = if let Some(b) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(b.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json_val = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({ "_raw": String::from_utf8_lossy(&bytes).to_string() }));
    (status, json_val)
}

async fn send_raw(
    router: &Router,
    uri: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, axum::http::HeaderMap, String) {
    let mut builder = Request::builder().method(Method::GET).uri(uri);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let resp = router
        .clone()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, headers, String::from_utf8_lossy(&bytes).to_string())
}

fn assert_svg_headers(headers: &axum::http::HeaderMap) {
    let get = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned()
    };
    assert_eq!(get("content-type"), "image/svg+xml");
    assert_eq!(get("cache-control"), "no-store");
    assert_eq!(get("x-content-type-options"), "nosniff");
}

#[tokio::test]
async fn rpc_lifecycle_and_quota_charge_hook_idempotency() {
    let state_dir = temp_state_dir("quota");
    let host = Arc::new(MockHostGateway::default());
    let service = Arc::new(
        PaymentEconomyService::new(state_dir.clone(), host.clone())
            .await
            .unwrap(),
    );

    let hello = service
        .handle_rpc(PluginRequest {
            id: "1".to_owned(),
            method: "plugin.hello".to_owned(),
            params: json!({}),
        })
        .await;
    assert!(hello.error.is_none());
    assert_eq!(
        hello.result.as_ref().unwrap()["id"],
        "org.lux.payment-economy"
    );

    // Initially balance = 0 -> reserve denied.
    let res_denied = service
        .handle_rpc(PluginRequest {
            id: "2".to_owned(),
            method: "quota.reserve".to_owned(),
            params: json!({
                "idempotencyKey": "req-insufficient",
                "userId": "u-1",
                "action": "media_request",
                "quantity": 1
            }),
        })
        .await;
    assert_eq!(res_denied.result.as_ref().unwrap()["allowed"], false);

    // Top-up wallet 100 granules.
    service
        .economy()
        .apply_wallet_delta(
            "u-1",
            "alice",
            100,
            "admin_adjust",
            "",
            "",
            "",
            "",
            "seed",
            "admin",
            false,
        )
        .await
        .unwrap();

    // Reserve 20 granules.
    let res1 = service
        .handle_rpc(PluginRequest {
            id: "3".to_owned(),
            method: "quota.reserve".to_owned(),
            params: json!({
                "idempotencyKey": "req-1",
                "userId": "u-1",
                "action": "media_request",
                "resourceId": "tmdb:123",
                "quantity": 1
            }),
        })
        .await;
    let r1 = res1.result.unwrap();
    assert_eq!(r1["allowed"], true);
    assert_eq!(r1["chargedAmount"], 20);
    assert_eq!(r1["remainingBalance"], 80);
    let receipt_1 = r1["receiptId"].as_str().unwrap().to_owned();

    // Replay same idempotencyKey -> no double charge.
    let res1_dup = service
        .handle_rpc(PluginRequest {
            id: "4".to_owned(),
            method: "quota.reserve".to_owned(),
            params: json!({
                "idempotencyKey": "req-1",
                "userId": "u-1",
                "action": "media_request",
                "quantity": 1
            }),
        })
        .await;
    assert_eq!(res1_dup.result.as_ref().unwrap()["receiptId"], receipt_1);
    assert_eq!(res1_dup.result.as_ref().unwrap()["remainingBalance"], 80);

    // Commit receipt 1.
    let commit = service
        .handle_rpc(PluginRequest {
            id: "5".to_owned(),
            method: "quota.commit".to_owned(),
            params: json!({ "receiptId": receipt_1, "idempotencyKey": "commit-1" }),
        })
        .await;
    assert_eq!(commit.result.as_ref().unwrap()["committed"], true);

    // Reserve #2 then refund -> balance restored to 80.
    let res2 = service
        .handle_rpc(PluginRequest {
            id: "6".to_owned(),
            method: "quota.reserve".to_owned(),
            params: json!({
                "idempotencyKey": "req-2",
                "userId": "u-1",
                "action": "media_request",
                "quantity": 2
            }),
        })
        .await;
    let r2 = res2.result.unwrap();
    assert_eq!(r2["chargedAmount"], 40);
    assert_eq!(r2["remainingBalance"], 40);
    let receipt_2 = r2["receiptId"].as_str().unwrap().to_owned();

    let refund = service
        .handle_rpc(PluginRequest {
            id: "7".to_owned(),
            method: "quota.refund".to_owned(),
            params: json!({
                "receiptId": receipt_2,
                "idempotencyKey": "refund-2",
                "reason": "request_rejected"
            }),
        })
        .await;
    assert_eq!(refund.result.as_ref().unwrap()["refunded"], true);
    assert_eq!(refund.result.as_ref().unwrap()["remainingBalance"], 80);

    // Balance RPC check.
    let bal = service
        .handle_rpc(PluginRequest {
            id: "8".to_owned(),
            method: "quota.balance".to_owned(),
            params: json!({ "userId": "u-1" }),
        })
        .await;
    assert_eq!(bal.result.as_ref().unwrap()["balance"], 80);

    let _ = std::fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn public_epay_plan_new_webhook_fulfill_and_refund_revocation() {
    let state_dir = temp_state_dir("epay");
    let host = Arc::new(MockHostGateway::default());
    let service = Arc::new(
        PaymentEconomyService::new(state_dir.clone(), host.clone())
            .await
            .unwrap(),
    );
    let ui = build_ui_router(Arc::clone(&service));
    let webhook = build_webhook_router(Arc::clone(&service));

    // Non-admin rejected on admin API.
    let (status, _) = send_json(
        &ui,
        Method::GET,
        "/admin/api/overview",
        &[("x-lux-actor-role", "user")],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let admin_hdrs = [("x-lux-actor-role", "admin"), ("x-lux-admin-actor", "root")];
    // Configure EPay + enable refund.
    let (status, _) = send_json(
        &ui,
        Method::PUT,
        "/admin/api/settings/payment",
        &admin_hdrs,
        Some(json!({
            "provider": "epay",
            "epayGatewayUrl": "https://epay.example.test",
            "epayPid": "1001",
            "epayKey": "epay-secret-key",
            "refundEnabled": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Seed default products.
    let (status, seeded) = send_json(
        &ui,
        Method::POST,
        "/admin/api/products/seed",
        &admin_hdrs,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(seeded["created"], 3);

    // Public checkout for plan-new-30d.
    let (status, created) = send_json(
        &ui,
        Method::POST,
        "/public/pay/api/orders",
        &[("x-forwarded-for", "203.0.113.10")],
        Some(json!({
            "productId": "plan-new-30d",
            "username": "alice_new",
            "password": "secretpassword123"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let order_id = created["order"]["orderId"].as_str().unwrap().to_owned();
    let token = created["queryToken"].as_str().unwrap().to_owned();
    assert!(
        created["order"]["payUrl"]
            .as_str()
            .unwrap()
            .contains("submit.php?")
    );

    // Wrong token rejected.
    let (status, _) = send_json(
        &ui,
        Method::GET,
        &format!("/public/pay/api/orders/{order_id}?token=wrong"),
        &[],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // EPay orders carry a redirect payUrl but no QR payload: qr.svg is 404.
    let (status, headers, _) = send_raw(
        &ui,
        &format!("/public/pay/api/orders/{order_id}/qr.svg?token={token}"),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_ne!(
        headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or(""),
        "image/svg+xml"
    );

    // Forged EPay webhook rejected.
    let bad_req = Request::builder()
        .method(Method::GET)
        .uri(format!(
            "/epay?out_trade_no={order_id}&trade_no=T1&trade_status=TRADE_SUCCESS&money=15.00&sign=bad"
        ))
        .body(Body::empty())
        .unwrap();
    let bad_resp = webhook.clone().oneshot(bad_req).await.unwrap();
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);

    // Valid signed EPay webhook triggers fulfillment.
    let mut params = BTreeMap::new();
    params.insert("pid".to_owned(), "1001".to_owned());
    params.insert("trade_no".to_owned(), "EPAY-999".to_owned());
    params.insert("out_trade_no".to_owned(), order_id.clone());
    params.insert("type".to_owned(), "alipay".to_owned());
    params.insert("name".to_owned(), "月卡新开账号".to_owned());
    params.insert("money".to_owned(), cents_to_yuan(1500));
    params.insert("trade_status".to_owned(), "TRADE_SUCCESS".to_owned());
    let sign = sign_epay_params(&params, "epay-secret-key");
    params.insert("sign".to_owned(), sign);
    params.insert("sign_type".to_owned(), "MD5".to_owned());
    let qs = params
        .iter()
        .map(|(k, v)| format!("{}={}", urlencoding::encode(k), urlencoding::encode(v)))
        .collect::<Vec<_>>()
        .join("&");
    let ok_req = Request::builder()
        .method(Method::GET)
        .uri(format!("/epay?{qs}"))
        .body(Body::empty())
        .unwrap();
    let ok_resp = webhook.clone().oneshot(ok_req).await.unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);

    // Verify user created, order granted, provisioning payload wiped, cashback awarded.
    let created_user = host
        .user_by_username("alice_new")
        .expect("alice_new created");
    assert!(!created_user.is_disabled);
    assert!(created_user.expires_at.is_some());

    let (status, pub_ord) = send_json(
        &ui,
        Method::GET,
        &format!("/public/pay/api/orders/{order_id}?token={token}"),
        &[],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pub_ord["order"]["payStatus"], "paid");
    assert_eq!(pub_ord["order"]["grantStatus"], "granted");

    let (enc_left,): (String,) =
        sqlx::query_as("SELECT provisioning_payload_enc FROM payment_orders WHERE order_id = ?")
            .bind(&order_id)
            .fetch_one(service.store().pool())
            .await
            .unwrap();
    assert!(
        enc_left.is_empty(),
        "encrypted password must be wiped after creation"
    );

    let wallet = service
        .economy()
        .get_or_init_wallet(&created_user.id, "alice_new")
        .await
        .unwrap();
    assert_eq!(
        wallet.balance_granules, 150,
        "15 yuan * 10 cashback = 150 granules"
    );

    // Admin refund revokes account & claws back cashback.
    let (status, _) = send_json(
        &ui,
        Method::POST,
        &format!("/admin/api/orders/{order_id}/refund"),
        &admin_hdrs,
        Some(json!({ "reason": "user_request", "revokeEntitlement": true, "manualOnly": true })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let after_user = host.user_by_username("alice_new").unwrap();
    assert!(after_user.is_disabled);
    assert_eq!(
        after_user.disabled_reason.as_deref(),
        Some("order_refunded")
    );
    let wallet_after = service
        .economy()
        .get_or_init_wallet(&created_user.id, "alice_new")
        .await
        .unwrap();
    assert_eq!(wallet_after.balance_granules, 0);

    let _ = std::fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn xorpay_mock_gateway_and_signed_webhook_renew() {
    let state_dir = temp_state_dir("xorpay");
    let host = Arc::new(MockHostGateway::default());
    host.seed_user(HostUserRecord {
        id: "u-bob".to_owned(),
        username: "bob".to_owned(),
        display_name: "Bob".to_owned(),
        role: "user".to_owned(),
        is_admin: false,
        is_disabled: false,
        disabled_reason: None,
        disabled_message: None,
        disabled_at: None,
        expires_at: Some(Utc::now().timestamp() + 86_400),
        group_id: None,
        created_at: None,
    });

    // Spin up local mock XorPay server.
    let mock_xorpay = Router::new()
        .route(
            "/api/pay/{aid}",
            post(|| async {
                axum::Json(json!({
                    "status": "ok",
                    "aoid": "AOID-MOCK-1",
                    "expire_in": 900,
                    "info": { "qr": "https://qr.alipay.com/mock123" }
                }))
            }),
        )
        .route(
            "/api/query2/{aid}",
            get(|| async { axum::Json(json!({ "status": "new", "aoid": "AOID-MOCK-1" })) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_xorpay).await;
    });

    let service = Arc::new(
        PaymentEconomyService::new(state_dir.clone(), host.clone())
            .await
            .unwrap(),
    );
    let ui = build_ui_router(Arc::clone(&service));
    let webhook = build_webhook_router(Arc::clone(&service));
    let admin_hdrs = [("x-lux-actor-role", "admin"), ("x-lux-admin-actor", "root")];

    let (status, _) = send_json(
        &ui,
        Method::PUT,
        "/admin/api/settings/payment",
        &admin_hdrs,
        Some(json!({
            "provider": "xorpay",
            "xorpayAid": "aid-1",
            "xorpayAppSecret": "xorpay-secret-1",
            "xorpayApiBase": format!("http://{addr}")
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let _ = send_json(
        &ui,
        Method::POST,
        "/admin/api/products/seed",
        &admin_hdrs,
        None,
    )
    .await;

    // Portal renew order by bob.
    let bob_hdrs = [
        ("x-lux-actor-id", "u-bob"),
        ("x-lux-actor-username", "bob"),
        ("x-lux-actor-role", "user"),
    ];
    let (status, created) = send_json(
        &ui,
        Method::POST,
        "/portal/api/orders",
        &bob_hdrs,
        Some(json!({ "productId": "plan-renew-30d", "usePoints": 0 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let order_id = created["order"]["orderId"].as_str().unwrap().to_owned();
    assert_eq!(created["order"]["providerOrderId"], "AOID-MOCK-1");
    let query_token = created["queryToken"].as_str().unwrap().to_owned();

    // Public QR endpoint: query-token gated, renders the stored qr_code as SVG.
    let (status, headers, body) = send_raw(
        &ui,
        &format!("/public/pay/api/orders/{order_id}/qr.svg?token={query_token}"),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_svg_headers(&headers);
    assert!(body.starts_with("<?xml"));
    assert!(body.contains("<svg"));
    assert!(!body.contains("qr.alipay.com"));

    let (status, _, _) = send_raw(
        &ui,
        &format!("/public/pay/api/orders/{order_id}/qr.svg?token=wrong"),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, _) = send_raw(
        &ui,
        "/public/pay/api/orders/PAY-DOES-NOT-EXIST/qr.svg?token=whatever",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Portal QR / order endpoints are strictly scoped to the owning actor.
    let (status, headers, body) = send_raw(
        &ui,
        &format!("/portal/api/orders/{order_id}/qr.svg"),
        &bob_hdrs,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_svg_headers(&headers);
    assert!(body.contains("<svg"));
    let (status, polled) = send_json(
        &ui,
        Method::GET,
        &format!("/portal/api/orders/{order_id}"),
        &bob_hdrs,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(polled["order"]["payStatus"], "unpaid");
    let (status, refreshed) = send_json(
        &ui,
        Method::POST,
        &format!("/portal/api/orders/{order_id}/refresh"),
        &bob_hdrs,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(refreshed["order"]["orderId"], order_id.as_str());

    let mallory_hdrs = [
        ("x-lux-actor-id", "u-mallory"),
        ("x-lux-actor-username", "mallory"),
    ];
    let (status, _, _) = send_raw(
        &ui,
        &format!("/portal/api/orders/{order_id}/qr.svg"),
        &mallory_hdrs,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send_json(
        &ui,
        Method::GET,
        &format!("/portal/api/orders/{order_id}"),
        &mallory_hdrs,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _, _) = send_raw(&ui, &format!("/portal/api/orders/{order_id}/qr.svg"), &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _, _) = send_raw(&ui, "/portal/api/orders/PAY-NOPE/qr.svg", &bob_hdrs).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let before_exp = host.user_by_username("bob").unwrap().expires_at.unwrap();

    // Send signed XorPay webhook.
    let pay_time = "2026-01-01 12:00:00";
    let sign = sign_xorpay_callback(
        "AOID-MOCK-1",
        &order_id,
        "15.00",
        pay_time,
        "xorpay-secret-1",
    );
    let form = format!(
        "aoid=AOID-MOCK-1&order_id={}&pay_price=15.00&pay_time={}&sign={}",
        urlencoding::encode(&order_id),
        urlencoding::encode(pay_time),
        sign
    );
    let req = Request::builder()
        .method(Method::POST)
        .uri("/xorpay")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(Body::from(form))
        .unwrap();
    let resp = webhook.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let after_exp = host.user_by_username("bob").unwrap().expires_at.unwrap();
    assert!(after_exp >= before_exp + 29 * 86_400);

    server.abort();
    let _ = std::fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn portal_checkin_coupon_shop_grace_and_self_unban() {
    let state_dir = temp_state_dir("portal");
    let host = Arc::new(MockHostGateway::default());
    host.seed_user(HostUserRecord {
        id: "u-carol".to_owned(),
        username: "carol".to_owned(),
        display_name: "Carol".to_owned(),
        role: "user".to_owned(),
        is_admin: false,
        is_disabled: false,
        disabled_reason: None,
        disabled_message: None,
        disabled_at: None,
        expires_at: Some(Utc::now().timestamp() - 5 * 86_400), // already expired
        group_id: None,
        created_at: None,
    });
    let service = Arc::new(
        PaymentEconomyService::new(state_dir.clone(), host.clone())
            .await
            .unwrap(),
    );
    let ui = build_ui_router(Arc::clone(&service));

    // Unauthenticated portal rejected.
    let (status, _) = send_json(&ui, Method::GET, "/portal/api/me", &[], None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let admin_hdrs = [("x-lux-actor-role", "admin"), ("x-lux-admin-actor", "root")];
    let carol_hdrs = [
        ("x-lux-actor-id", "u-carol"),
        ("x-lux-actor-username", "carol"),
        ("x-lux-actor-role", "user"),
    ];

    // Check-in works once per day.
    let (status, ck) = send_json(&ui, Method::POST, "/portal/api/checkin", &carol_hdrs, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(ck["checkin"]["totalReward"].as_i64().unwrap() >= 10);
    let (status, _) = send_json(&ui, Method::POST, "/portal/api/checkin", &carol_hdrs, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Admin creates coupon -> carol claims it.
    let (status, cp) = send_json(
        &ui,
        Method::POST,
        "/admin/api/coupons",
        &admin_hdrs,
        Some(json!({ "title": "Welcome", "totalGranules": 500, "maxClaims": 1, "splitMode": "fixed" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let code = cp["coupon"]["code"].as_str().unwrap().to_owned();

    let (status, claimed) = send_json(
        &ui,
        Method::POST,
        "/portal/api/coupons/claim",
        &carol_hdrs,
        Some(json!({ "code": code })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(claimed["claim"]["amountGranules"], 500);

    // Grace period = 0 days -> grace pass immediately bans carol & notifies.
    let mut ec = service.economy().settings().await;
    ec.grace_days = 0;
    service.economy().save_settings(&ec).await.unwrap();
    let grace = service.economy().run_grace_pass().await.unwrap();
    assert_eq!(grace.banned_users, 1);
    assert!(!host.notifications().is_empty());
    assert_eq!(
        host.user_by_username("carol")
            .unwrap()
            .disabled_reason
            .as_deref(),
        Some(BAN_REASON_EXPIRED_GRACE)
    );

    // Carol self-unbans using points.
    let (status, unban) =
        send_json(&ui, Method::POST, "/portal/api/unban", &carol_hdrs, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(unban["result"]["costGranules"], 200);
    assert!(!host.user_by_username("carol").unwrap().is_disabled);

    // Seed shop & redeem 7d renew card.
    let _ = send_json(&ui, Method::POST, "/admin/api/shop/seed", &admin_hdrs, None).await;
    let (status, rdm) = send_json(
        &ui,
        Method::POST,
        "/portal/api/shop/shop-renew-7d/redeem",
        &carol_hdrs,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rdm["redeemOrder"]["costGranules"], 150);

    // Admin user detail summary & adjust points.
    let (status, sum) = send_json(
        &ui,
        Method::GET,
        "/admin/api/users/u-carol/summary",
        &admin_hdrs,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(sum["wallet"]["balanceGranules"].as_i64().unwrap() > 0);

    let _ = std::fs::remove_dir_all(&state_dir);
}

#[tokio::test]
async fn import_legacy_migrates_hexgate_db_and_yaml_idempotently() {
    let work_dir = temp_state_dir("import");
    let legacy_db = work_dir.join("hexgate.db");
    let legacy_yaml = work_dir.join("config.yaml");
    let target_state = work_dir.join("plugin-state");

    let opts = SqliteConnectOptions::from_str(&format!("sqlite://{}", legacy_db.display()))
        .unwrap()
        .create_if_missing(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();

    sqlx::query(
        "CREATE TABLE emby_user_accounts (
            emby_user_id TEXT PRIMARY KEY,
            emby_user_name TEXT,
            granules INTEGER,
            membership_tier TEXT,
            grace_period_started_at TEXT
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO emby_user_accounts VALUES ('u-legacy-1', 'dave', 320, 'vip', NULL)")
        .execute(&pool)
        .await
        .unwrap();

    sqlx::query(
        "CREATE TABLE payment_products (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            product_type TEXT NOT NULL,
            price_cents INTEGER NOT NULL
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO payment_products VALUES ('legacy-prod-1', 'Old VIP', 'plan_renew', 2000)",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    std::fs::write(
        &legacy_yaml,
        "payment:\n  provider: xorpay\n  notify_base_url: https://legacy.example.test\n  xorpay:\n    aid: legacy-aid\n    app_secret: legacy-sec\n",
    )
    .unwrap();

    let first = import_legacy(&legacy_db, Some(&legacy_yaml), &target_state)
        .await
        .unwrap();
    assert_eq!(first.migrated_wallets, 1);
    assert_eq!(
        first.migrated_tables.get("payment_products").copied(),
        Some(1)
    );
    assert!(first.imported_provider_config);

    // Second run is idempotent.
    let second = import_legacy(&legacy_db, Some(&legacy_yaml), &target_state)
        .await
        .unwrap();
    assert_eq!(second.migrated_wallets, 0);
    assert_eq!(
        second.migrated_tables.get("payment_products").copied(),
        Some(0)
    );

    // Verify migrated data via PaymentEconomyService.
    let svc =
        PaymentEconomyService::new(target_state.clone(), Arc::new(MockHostGateway::default()))
            .await
            .unwrap();
    let w = svc
        .economy()
        .get_or_init_wallet("u-legacy-1", "")
        .await
        .unwrap();
    assert_eq!(w.balance_granules, 320);
    assert_eq!(w.membership_tier, "vip");
    assert_eq!(svc.current_settings().xorpay_aid, "legacy-aid");
    assert_eq!(svc.payment().list_products(false).await.unwrap().len(), 1);

    let _ = std::fs::remove_dir_all(&work_dir);
}
