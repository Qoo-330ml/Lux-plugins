//! Public payment webhook Axum router (`/webhook/*`) for `org.lux.payment-economy`.
//!
//! Lux proxies `/api/v1/public/plugins/org.lux.payment-economy/webhook/{*path}` to this UDS
//! router. Signatures are verified in constant time against plugin-private secrets; raw query
//! strings and secrets are never logged.

use std::{collections::BTreeMap, sync::Arc};

use axum::{
    Router,
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};

use super::PaymentEconomyService;

pub fn build_webhook_router(service: Arc<PaymentEconomyService>) -> Router {
    Router::new()
        .route("/xorpay", post(handle_xorpay_webhook))
        .route("/epay", get(handle_epay_webhook).post(handle_epay_webhook))
        .with_state(service)
}

fn parse_form_urlencoded(body: &[u8]) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for (k, v) in url::form_urlencoded::parse(body) {
        map.insert(k.into_owned(), v.into_owned());
    }
    map
}

fn merge_params(
    query: BTreeMap<String, String>,
    headers: &HeaderMap,
    body: &Bytes,
) -> BTreeMap<String, String> {
    let mut params = query;
    if !body.is_empty() {
        let content_type = headers
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        if content_type.contains("application/json") {
            if let Ok(serde_json::Value::Object(obj)) =
                serde_json::from_slice::<serde_json::Value>(body)
            {
                for (k, v) in obj {
                    let s = match v {
                        serde_json::Value::String(s) => s,
                        serde_json::Value::Number(n) => n.to_string(),
                        serde_json::Value::Bool(b) => b.to_string(),
                        _ => continue,
                    };
                    params.insert(k, s);
                }
            }
        } else {
            for (k, v) in parse_form_urlencoded(body) {
                params.insert(k, v);
            }
        }
    }
    params
}

async fn handle_xorpay_webhook(
    State(service): State<Arc<PaymentEconomyService>>,
    Query(query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let params = merge_params(query, &headers, &body);
    match service.payment().handle_xorpay_notify(&params).await {
        Ok(_) => (StatusCode::OK, "ok").into_response(),
        Err(err) => (StatusCode::BAD_REQUEST, err).into_response(),
    }
}

async fn handle_epay_webhook(
    State(service): State<Arc<PaymentEconomyService>>,
    Query(query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let params = merge_params(query, &headers, &body);
    match service.payment().handle_epay_notify(&params).await {
        Ok(_) => (StatusCode::OK, "success").into_response(),
        Err(err) => (StatusCode::BAD_REQUEST, err).into_response(),
    }
}
