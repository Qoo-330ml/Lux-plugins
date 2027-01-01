//! Three-domain Axum UI router (`/ui/*`) for `org.lux.payment-economy` (ADR-059):
//! - Admin domain (`/admin`, `/admin/user`, `/admin/api/*`) — requires `X-Lux-Actor-Role: admin`
//! - User Portal domain (`/portal`, `/portal/api/*`) — requires `X-Lux-Actor-Id` and enforces actor scoping
//! - Public Checkout domain (`/public/pay`, `/public/pay/api/*`) — rate-limited, query-token gated

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post, put},
};
use qrcode::{EcLevel, QrCode, render::svg};
use serde::Deserialize;
use serde_json::json;

use super::{
    PaymentEconomyService,
    config::{EconomySettings, PLUGIN_ID, PLUGIN_VERSION, UpdatePaymentGatewaySettingsRequest},
    economy::{CreateAdminCouponRequest, CreateUserRedPacketRequest, SavePointsShopItemRequest},
    payment::{CreateOrderInput, OrderAccessError, RefundOrderInput, SavePaymentProductRequest},
};

/// Upper bound for QR payloads rendered server-side (payment links are far shorter).
const MAX_QR_CONTENT_BYTES: usize = 1024;

const ADMIN_HTML: &str = include_str!("ui_assets/admin.html");
const USER_DETAIL_HTML: &str = include_str!("ui_assets/user_detail.html");
const PORTAL_HTML: &str = include_str!("ui_assets/portal.html");
const PUBLIC_PAY_HTML: &str = include_str!("ui_assets/public_pay.html");

pub fn build_ui_router(service: Arc<PaymentEconomyService>) -> Router {
    Router::new()
        // HTML entrypoints
        .route("/", get(serve_admin_html))
        .route("/admin", get(serve_admin_html))
        .route("/admin/user", get(serve_user_detail_html))
        .route("/portal", get(serve_portal_html))
        .route("/public/pay", get(serve_public_pay_html))
        // Admin APIs (require X-Lux-Actor-Role: admin)
        .route("/admin/api/overview", get(admin_overview))
        .route(
            "/admin/api/settings/payment",
            put(admin_update_payment_settings),
        )
        .route(
            "/admin/api/settings/economy",
            put(admin_update_economy_settings),
        )
        .route(
            "/admin/api/products",
            get(admin_list_products).post(admin_save_product),
        )
        .route("/admin/api/products/seed", post(admin_seed_products))
        .route("/admin/api/products/{id}", delete(admin_delete_product))
        .route("/admin/api/orders", get(admin_list_orders))
        .route(
            "/admin/api/orders/{order_id}/events",
            get(admin_order_events),
        )
        .route(
            "/admin/api/orders/{order_id}/resync",
            post(admin_resync_order),
        )
        .route(
            "/admin/api/orders/{order_id}/retry-grant",
            post(admin_retry_grant),
        )
        .route(
            "/admin/api/orders/{order_id}/close",
            post(admin_close_order),
        )
        .route(
            "/admin/api/orders/{order_id}/refund",
            post(admin_refund_order),
        )
        .route("/admin/api/reconcile/run", post(admin_run_reconcile))
        .route("/admin/api/reconcile/anomalies", get(admin_list_anomalies))
        .route(
            "/admin/api/reconcile/repair-stock",
            post(admin_repair_stock),
        )
        .route(
            "/admin/api/reconcile/export.csv",
            get(admin_export_reconcile_csv),
        )
        .route(
            "/admin/api/shop",
            get(admin_list_shop).post(admin_save_shop),
        )
        .route("/admin/api/shop/seed", post(admin_seed_shop))
        .route("/admin/api/shop/{id}", delete(admin_delete_shop))
        .route(
            "/admin/api/coupons",
            get(admin_list_coupons).post(admin_create_coupon),
        )
        .route("/admin/api/coupons/{id}/toggle", post(admin_toggle_coupon))
        .route("/admin/api/transactions", get(admin_list_transactions))
        .route("/admin/api/airdrop", post(admin_airdrop))
        .route("/admin/api/grace/run", post(admin_run_grace))
        .route(
            "/admin/api/users/{user_id}/summary",
            get(admin_user_summary),
        )
        .route(
            "/admin/api/users/{user_id}/adjust-points",
            post(admin_user_adjust_points),
        )
        // User Portal APIs (require X-Lux-Actor-Id, strictly scoped to actor)
        .route("/portal/api/me", get(portal_me))
        .route("/portal/api/checkin", post(portal_checkin))
        .route("/portal/api/shop/{id}/redeem", post(portal_redeem_shop))
        .route("/portal/api/coupons/claim", post(portal_claim_coupon))
        .route("/portal/api/coupons/create", post(portal_create_redpacket))
        .route("/portal/api/unban", post(portal_self_unban))
        .route(
            "/portal/api/preview-discount",
            post(portal_preview_discount),
        )
        .route("/portal/api/orders", post(portal_create_order))
        .route("/portal/api/orders/{order_id}", get(portal_get_order))
        .route(
            "/portal/api/orders/{order_id}/refresh",
            post(portal_refresh_order),
        )
        .route(
            "/portal/api/orders/{order_id}/qr.svg",
            get(portal_order_qr_svg),
        )
        // Public Checkout APIs (rate-limited, no admin/user data leaked)
        .route("/public/pay/api/products", get(public_list_products))
        .route("/public/pay/api/orders", post(public_create_order))
        .route("/public/pay/api/orders/{order_id}", get(public_get_order))
        .route(
            "/public/pay/api/orders/{order_id}/refresh",
            post(public_refresh_order),
        )
        .route(
            "/public/pay/api/orders/{order_id}/qr.svg",
            get(public_order_qr_svg),
        )
        .with_state(service)
}

fn render_html(template: &str, headers: &HeaderMap) -> Response {
    let ui_base = headers
        .get("x-lux-plugin-ui-base")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| s.starts_with('/') && !s.contains(['"', '<', '>', '\r', '\n']))
        .unwrap_or("");
    let meta_tag = format!(r#"<meta name="lux-ui-base" content="{ui_base}">"#);
    let html = template.replace("<!--LUX_UI_BASE_META-->", &meta_tag);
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

fn order_access_error(err: OrderAccessError) -> Response {
    let status = match err {
        OrderAccessError::NotFound => StatusCode::NOT_FOUND,
        OrderAccessError::Forbidden => StatusCode::FORBIDDEN,
        OrderAccessError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    api_error(status, err.message())
}

/// Renders a QR payload as a standalone black-on-white SVG document.
fn render_qr_svg(content: &str) -> Option<String> {
    let code = QrCode::with_error_correction_level(content.as_bytes(), EcLevel::M).ok()?;
    Some(
        code.render::<svg::Color<'_>>()
            .min_dimensions(240, 240)
            .quiet_zone(true)
            .dark_color(svg::Color("#000000"))
            .light_color(svg::Color("#ffffff"))
            .build(),
    )
}

/// Serves an order's stored `qr_code` as `image/svg+xml`; 404 when the order has none.
fn qr_svg_response(content: &str) -> Response {
    let content = content.trim();
    if content.is_empty() {
        return api_error(StatusCode::NOT_FOUND, "该订单没有可展示的支付二维码");
    }
    if content.len() > MAX_QR_CONTENT_BYTES {
        return api_error(StatusCode::UNPROCESSABLE_ENTITY, "支付二维码内容过长");
    }
    let Some(svg_document) = render_qr_svg(content) else {
        return api_error(StatusCode::INTERNAL_SERVER_ERROR, "支付二维码生成失败");
    };
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "image/svg+xml"),
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CONTENT_SECURITY_POLICY, "default-src 'none'"),
        ],
        svg_document,
    )
        .into_response()
}

fn header_str(headers: &HeaderMap, name: &str) -> String {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("")
        .to_owned()
}

#[allow(clippy::result_large_err)]
fn require_admin(headers: &HeaderMap) -> Result<String, Response> {
    let role = header_str(headers, "x-lux-actor-role");
    if !role.eq_ignore_ascii_case("admin") {
        return Err(api_error(StatusCode::FORBIDDEN, "需要管理员权限"));
    }
    let actor = header_str(headers, "x-lux-admin-actor");
    if !actor.is_empty() {
        return Ok(actor);
    }
    let uname = header_str(headers, "x-lux-actor-username");
    Ok(if uname.is_empty() {
        "admin".to_owned()
    } else {
        uname
    })
}

struct ActorContext {
    user_id: String,
    username: String,
}

#[allow(clippy::result_large_err)]
fn require_actor(headers: &HeaderMap) -> Result<ActorContext, Response> {
    let user_id = header_str(headers, "x-lux-actor-id");
    if user_id.is_empty() {
        return Err(api_error(StatusCode::UNAUTHORIZED, "请先登录 Lux 账号"));
    }
    let username = header_str(headers, "x-lux-actor-username");
    Ok(ActorContext { user_id, username })
}

fn client_ip_from_headers(headers: &HeaderMap) -> String {
    let raw = header_str(headers, "x-forwarded-for");
    raw.split(',')
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_owned()
}

async fn serve_admin_html(headers: HeaderMap) -> Response {
    render_html(ADMIN_HTML, &headers)
}

async fn serve_user_detail_html(headers: HeaderMap) -> Response {
    render_html(USER_DETAIL_HTML, &headers)
}

async fn serve_portal_html(headers: HeaderMap) -> Response {
    render_html(PORTAL_HTML, &headers)
}

async fn serve_public_pay_html(headers: HeaderMap) -> Response {
    render_html(PUBLIC_PAY_HTML, &headers)
}

// ============================================================================
// Admin APIs
// ============================================================================

async fn admin_overview(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    let payment_settings = service.current_settings().redacted_view();
    let economy_settings = service.economy().settings().await;
    let readiness = service.payment().readiness_check().await.ok();
    let payment_stats = service.payment().payment_stats().await.ok();
    let economy_stats = service.economy().economy_stats().await.ok();
    (
        StatusCode::OK,
        Json(json!({
            "pluginId": PLUGIN_ID,
            "pluginVersion": PLUGIN_VERSION,
            "readiness": readiness,
            "paymentStats": payment_stats,
            "economyStats": economy_stats,
            "paymentSettings": payment_settings,
            "economySettings": economy_settings,
        })),
    )
        .into_response()
}

async fn admin_update_payment_settings(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(req): Json<UpdatePaymentGatewaySettingsRequest>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.update_provider_settings(req) {
        Ok(updated) => (
            StatusCode::OK,
            Json(json!({ "paymentSettings": updated.redacted_view() })),
        )
            .into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn admin_update_economy_settings(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(req): Json<EconomySettings>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.economy().save_settings(&req).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "economySettings": req }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn admin_list_products(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.payment().list_products(false).await {
        Ok(products) => (StatusCode::OK, Json(json!({ "products": products }))).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_save_product(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(req): Json<SavePaymentProductRequest>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.payment().save_product(req).await {
        Ok(product) => (StatusCode::OK, Json(json!({ "product": product }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn admin_seed_products(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.payment().seed_default_products().await {
        Ok(created) => (StatusCode::OK, Json(json!({ "created": created }))).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_delete_product(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.payment().delete_product(&id).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "deleted": true }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrdersQuery {
    #[serde(default)]
    user_id: Option<String>,
    #[serde(default)]
    pay_status: Option<String>,
    #[serde(default)]
    grant_status: Option<String>,
    #[serde(default)]
    search: Option<String>,
    #[serde(default)]
    limit: Option<i64>,
    #[serde(default)]
    offset: Option<i64>,
}

async fn admin_list_orders(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Query(q): Query<OrdersQuery>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service
        .payment()
        .list_orders(
            q.user_id.as_deref(),
            q.pay_status.as_deref(),
            q.grant_status.as_deref(),
            q.search.as_deref(),
            q.limit.unwrap_or(50),
            q.offset.unwrap_or(0),
        )
        .await
    {
        Ok((orders, total)) => (
            StatusCode::OK,
            Json(json!({ "orders": orders, "total": total })),
        )
            .into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_order_events(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.payment().list_order_events(&order_id).await {
        Ok(events) => (StatusCode::OK, Json(json!({ "events": events }))).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_resync_order(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
) -> Response {
    let actor = match require_admin(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service.payment().resync_order(&order_id, &actor).await {
        Ok(order) => (StatusCode::OK, Json(json!({ "order": order }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn admin_retry_grant(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
) -> Response {
    let actor = match require_admin(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service.payment().fulfill_order(&order_id, &actor).await {
        Ok(order) => (StatusCode::OK, Json(json!({ "order": order }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

#[derive(Deserialize, Default)]
struct CloseOrderBody {
    #[serde(default)]
    reason: String,
}

async fn admin_close_order(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
    body: Option<Json<CloseOrderBody>>,
) -> Response {
    let actor = match require_admin(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let reason = body.map(|b| b.0.reason).unwrap_or_default();
    match service
        .payment()
        .close_order(&order_id, &actor, &reason)
        .await
    {
        Ok(order) => (StatusCode::OK, Json(json!({ "order": order }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn admin_refund_order(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
    Json(req): Json<RefundOrderInput>,
) -> Response {
    let actor = match require_admin(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service.payment().refund_order(&order_id, &actor, req).await {
        Ok(refund) => (StatusCode::OK, Json(json!({ "refund": refund }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn admin_run_reconcile(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.payment().run_reconcile_pass().await {
        Ok(summary) => (StatusCode::OK, Json(json!({ "summary": summary }))).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_list_anomalies(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.payment().list_anomalies().await {
        Ok(orders) => (StatusCode::OK, Json(json!({ "orders": orders }))).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_repair_stock(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.payment().repair_stock().await {
        Ok(repaired) => (StatusCode::OK, Json(json!({ "repaired": repaired }))).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

#[derive(Deserialize)]
struct CsvDaysQuery {
    #[serde(default)]
    days: Option<i64>,
}

async fn admin_export_reconcile_csv(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Query(q): Query<CsvDaysQuery>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service
        .payment()
        .export_reconcile_csv(q.days.unwrap_or(30))
        .await
    {
        Ok(csv) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/csv; charset=utf-8"),
                (
                    header::CONTENT_DISPOSITION,
                    "attachment; filename=\"lux-payment-reconcile.csv\"",
                ),
            ],
            csv,
        )
            .into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_list_shop(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.economy().list_shop_items(false).await {
        Ok(items) => (StatusCode::OK, Json(json!({ "items": items }))).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_save_shop(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(req): Json<SavePointsShopItemRequest>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.economy().save_shop_item(req).await {
        Ok(item) => (StatusCode::OK, Json(json!({ "item": item }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn admin_seed_shop(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.economy().seed_default_shop_items().await {
        Ok(created) => (StatusCode::OK, Json(json!({ "created": created }))).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_delete_shop(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.economy().delete_shop_item(&id).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "deleted": true }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn admin_list_coupons(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.economy().list_coupons(None).await {
        Ok(coupons) => (StatusCode::OK, Json(json!({ "coupons": coupons }))).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_create_coupon(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(req): Json<CreateAdminCouponRequest>,
) -> Response {
    let actor = match require_admin(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service.economy().create_admin_coupon(&actor, req).await {
        Ok(coupon) => (StatusCode::OK, Json(json!({ "coupon": coupon }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

#[derive(Deserialize)]
struct ToggleCouponBody {
    enabled: bool,
}

async fn admin_toggle_coupon(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<ToggleCouponBody>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.economy().toggle_coupon(&id, body.enabled).await {
        Ok(coupon) => (StatusCode::OK, Json(json!({ "coupon": coupon }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TxQuery {
    #[serde(default)]
    user_id: Option<String>,
    #[serde(default)]
    limit: Option<i64>,
}

async fn admin_list_transactions(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Query(q): Query<TxQuery>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service
        .economy()
        .list_transactions(q.user_id.as_deref(), q.limit.unwrap_or(50))
        .await
    {
        Ok(transactions) => (
            StatusCode::OK,
            Json(json!({ "transactions": transactions })),
        )
            .into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AirdropBody {
    amount_granules: i64,
    #[serde(default)]
    note: String,
}

async fn admin_airdrop(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(body): Json<AirdropBody>,
) -> Response {
    let actor = match require_admin(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service
        .economy()
        .airdrop_all_non_admin_users(body.amount_granules, &body.note, &actor)
        .await
    {
        Ok((affected_users, total_granules)) => (
            StatusCode::OK,
            Json(json!({ "affectedUsers": affected_users, "totalGranules": total_granules })),
        )
            .into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn admin_run_grace(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    match service.economy().run_grace_pass().await {
        Ok(summary) => (StatusCode::OK, Json(json!({ "summary": summary }))).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn admin_user_summary(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
) -> Response {
    if let Err(resp) = require_admin(&headers) {
        return resp;
    }
    let host_user = service.host().get_user(&user_id).await.ok().flatten();
    let username_hint = host_user
        .as_ref()
        .map(|u| u.username.as_str())
        .unwrap_or("");
    let wallet = match service
        .economy()
        .get_or_init_wallet(&user_id, username_hint)
        .await
    {
        Ok(w) => w,
        Err(err) => return api_error(StatusCode::BAD_REQUEST, err),
    };
    let transactions = service
        .economy()
        .list_transactions(Some(&user_id), 25)
        .await
        .unwrap_or_default();
    let (orders, _) = service
        .payment()
        .list_orders(Some(&user_id), None, None, None, 20, 0)
        .await
        .unwrap_or_default();
    let economy_settings = service.economy().settings().await;
    (
        StatusCode::OK,
        Json(json!({
            "user": host_user,
            "wallet": wallet,
            "currencyName": economy_settings.currency_name,
            "transactions": transactions,
            "orders": orders,
        })),
    )
        .into_response()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AdjustPointsBody {
    delta: i64,
    #[serde(default)]
    note: String,
    #[serde(default)]
    allow_negative: bool,
}

async fn admin_user_adjust_points(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    Json(body): Json<AdjustPointsBody>,
) -> Response {
    let actor = match require_admin(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    if body.delta == 0 {
        return api_error(StatusCode::BAD_REQUEST, "调账积分变动值不能为 0");
    }
    let username = service
        .host()
        .get_user(&user_id)
        .await
        .ok()
        .flatten()
        .map(|u| u.username)
        .unwrap_or_default();
    let note = if body.note.trim().is_empty() {
        "管理员手动调账"
    } else {
        body.note.trim()
    };
    match service
        .economy()
        .apply_wallet_delta(
            &user_id,
            &username,
            body.delta,
            "admin_adjust",
            "user",
            &user_id,
            "",
            "",
            note,
            &actor,
            body.allow_negative,
        )
        .await
    {
        Ok((balance_after, _)) => (
            StatusCode::OK,
            Json(json!({ "userId": user_id, "balanceAfter": balance_after })),
        )
            .into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

// ============================================================================
// User Portal APIs (strictly scoped to X-Lux-Actor-Id)
// ============================================================================

async fn portal_me(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let host_user = service.host().get_user(&actor.user_id).await.ok().flatten();
    let uname = if actor.username.is_empty() {
        host_user
            .as_ref()
            .map(|u| u.username.clone())
            .unwrap_or_default()
    } else {
        actor.username.clone()
    };
    let wallet = match service
        .economy()
        .get_or_init_wallet(&actor.user_id, &uname)
        .await
    {
        Ok(w) => w,
        Err(err) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    };
    let calendar = service
        .economy()
        .checkin_calendar(&actor.user_id, None)
        .await
        .ok();
    let economy_settings = service.economy().settings().await;
    let products = service
        .payment()
        .list_products(true)
        .await
        .unwrap_or_default();
    let shop_items = service
        .economy()
        .list_shop_items(true)
        .await
        .unwrap_or_default();
    let (orders, _) = service
        .payment()
        .list_orders(Some(&actor.user_id), None, None, None, 20, 0)
        .await
        .unwrap_or_default();
    let transactions = service
        .economy()
        .list_transactions(Some(&actor.user_id), 30)
        .await
        .unwrap_or_default();
    let my_coupons = service
        .economy()
        .list_coupons(Some(&actor.user_id))
        .await
        .unwrap_or_default();

    (
        StatusCode::OK,
        Json(json!({
            "user": host_user,
            "wallet": wallet,
            "calendar": calendar,
            "economySettings": economy_settings,
            "products": products,
            "shopItems": shop_items,
            "orders": orders,
            "transactions": transactions,
            "myCoupons": my_coupons,
            "provider": service.current_settings().effective_provider(),
        })),
    )
        .into_response()
}

async fn portal_checkin(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service
        .economy()
        .checkin(&actor.user_id, &actor.username)
        .await
    {
        Ok(result) => (StatusCode::OK, Json(json!({ "checkin": result }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn portal_redeem_shop(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(item_id): Path<String>,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service
        .economy()
        .redeem_shop_item(&actor.user_id, &actor.username, &item_id)
        .await
    {
        Ok(order) => (StatusCode::OK, Json(json!({ "redeemOrder": order }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

#[derive(Deserialize)]
struct ClaimCouponBody {
    code: String,
}

async fn portal_claim_coupon(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(body): Json<ClaimCouponBody>,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service
        .economy()
        .claim_coupon(&actor.user_id, &actor.username, &body.code)
        .await
    {
        Ok(result) => (StatusCode::OK, Json(json!({ "claim": result }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn portal_create_redpacket(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(req): Json<CreateUserRedPacketRequest>,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service
        .economy()
        .create_user_redpacket(&actor.user_id, &actor.username, req)
        .await
    {
        Ok(coupon) => (StatusCode::OK, Json(json!({ "coupon": coupon }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn portal_self_unban(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service
        .economy()
        .self_unban(&actor.user_id, &actor.username)
        .await
    {
        Ok(result) => (StatusCode::OK, Json(json!({ "result": result }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PreviewDiscountBody {
    product_id: String,
    #[serde(default)]
    use_points: i64,
}

async fn portal_preview_discount(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(body): Json<PreviewDiscountBody>,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service
        .payment()
        .preview_discount(&body.product_id, Some(&actor.user_id), body.use_points)
        .await
    {
        Ok(quote) => (StatusCode::OK, Json(json!({ "quote": quote }))).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn portal_create_order(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(input): Json<CreateOrderInput>,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let ip = client_ip_from_headers(&headers);
    match service
        .payment()
        .create_order(input, Some(&actor.user_id), Some(&actor.username), &ip)
        .await
    {
        Ok(created) => (StatusCode::OK, Json(created)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn portal_get_order(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service
        .payment()
        .lookup_user_order(&order_id, &actor.user_id)
        .await
    {
        Ok(order) => (StatusCode::OK, Json(json!({ "order": order }))).into_response(),
        Err(err) => order_access_error(err),
    }
}

async fn portal_refresh_order(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service
        .payment()
        .refresh_user_order(&order_id, &actor.user_id)
        .await
    {
        Ok(order) => (StatusCode::OK, Json(json!({ "order": order }))).into_response(),
        Err(err) => order_access_error(err),
    }
}

async fn portal_order_qr_svg(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
) -> Response {
    let actor = match require_actor(&headers) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    match service
        .payment()
        .lookup_user_order(&order_id, &actor.user_id)
        .await
    {
        Ok(order) => qr_svg_response(&order.qr_code),
        Err(err) => order_access_error(err),
    }
}

// ============================================================================
// Public Checkout APIs
// ============================================================================

async fn public_list_products(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
) -> Response {
    let settings = service.current_settings();
    let ip = client_ip_from_headers(&headers);
    if !service.limiter().allow(
        &format!("pub-list:{ip}"),
        settings.rate_limit_per_ip_per_min.clamp(5, 300),
    ) {
        return api_error(StatusCode::TOO_MANY_REQUESTS, "请求过于频繁，请稍后再试");
    }
    let products = match service.payment().list_products(true).await {
        Ok(p) => p,
        Err(err) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    };
    let economy = service.economy().settings().await;
    (
        StatusCode::OK,
        Json(json!({
            "provider": settings.effective_provider(),
            "providerConfigured": settings.is_provider_configured(),
            "currencyName": economy.currency_name,
            "products": products,
        })),
    )
        .into_response()
}

async fn public_create_order(
    State(service): State<Arc<PaymentEconomyService>>,
    headers: HeaderMap,
    Json(input): Json<CreateOrderInput>,
) -> Response {
    let settings = service.current_settings();
    let ip = client_ip_from_headers(&headers);
    if !service.limiter().allow(
        &format!("pub-order:{ip}"),
        settings.rate_limit_per_ip_per_min.clamp(5, 300),
    ) {
        return api_error(StatusCode::TOO_MANY_REQUESTS, "下单过于频繁，请稍后再试");
    }
    match service.payment().create_order(input, None, None, &ip).await {
        Ok(created) => (StatusCode::OK, Json(created)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

#[derive(Deserialize)]
struct OrderTokenQuery {
    #[serde(default)]
    token: String,
}

async fn public_get_order(
    State(service): State<Arc<PaymentEconomyService>>,
    Path(order_id): Path<String>,
    Query(q): Query<OrderTokenQuery>,
) -> Response {
    match service
        .payment()
        .verify_public_order(&order_id, &q.token)
        .await
    {
        Ok(order) => (StatusCode::OK, Json(json!({ "order": order }))).into_response(),
        Err(err) => api_error(StatusCode::FORBIDDEN, err),
    }
}

async fn public_order_qr_svg(
    State(service): State<Arc<PaymentEconomyService>>,
    Path(order_id): Path<String>,
    Query(q): Query<OrderTokenQuery>,
) -> Response {
    match service
        .payment()
        .lookup_public_order(&order_id, &q.token)
        .await
    {
        Ok(order) => qr_svg_response(&order.qr_code),
        Err(err) => order_access_error(err),
    }
}

async fn public_refresh_order(
    State(service): State<Arc<PaymentEconomyService>>,
    Path(order_id): Path<String>,
    Query(q): Query<OrderTokenQuery>,
) -> Response {
    match service
        .payment()
        .refresh_public_order(&order_id, &q.token)
        .await
    {
        Ok(order) => (StatusCode::OK, Json(json!({ "order": order }))).into_response(),
        Err(err) => api_error(StatusCode::FORBIDDEN, err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_qr_svg_emits_standalone_svg_without_payload_text() {
        let svg_document = render_qr_svg("weixin://wxpay/bizpayurl?pr=abc123").unwrap_or_default();
        assert!(svg_document.starts_with("<?xml"));
        assert!(svg_document.contains("<svg"));
        assert!(!svg_document.contains("weixin://"));
    }

    #[test]
    fn ui_templates_load_host_ui_kit_and_base_meta_placeholder() {
        for template in [ADMIN_HTML, USER_DETAIL_HTML, PORTAL_HTML, PUBLIC_PAY_HTML] {
            assert!(template.contains("<!--LUX_UI_BASE_META-->"));
            assert!(template.contains(r#"href="/api/v1/public/plugins/ui-kit/v1.css""#));
            assert!(
                template.contains(r#"<script src="/api/v1/public/plugins/ui-kit/v1.js"></script>"#)
            );
            assert!(template.contains("viewport-fit=cover"));
            assert!(!template.contains("#0f1117") && !template.contains("#3b82f6"));
        }
    }

    #[test]
    fn qr_svg_response_rejects_empty_and_oversized_payloads() {
        assert_eq!(qr_svg_response("   ").status(), StatusCode::NOT_FOUND);
        let oversized = "x".repeat(MAX_QR_CONTENT_BYTES + 1);
        assert_eq!(
            qr_svg_response(&oversized).status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert_eq!(
            qr_svg_response("https://qr.example/1").status(),
            StatusCode::OK
        );
    }
}
