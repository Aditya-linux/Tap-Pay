use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast::error::RecvError;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use crate::cache::EdgeCache;
use crate::config::{is_valid_evm_address, GatewayConfig};
use crate::hub::PaymentHub;
use crate::metrics::GatewayMetrics;
use crate::relayer::{PermitRelayRequest, RelayerPool};

const WS_PING_INTERVAL: Duration = Duration::from_secs(30);
const WS_IDLE_TIMEOUT: Duration = Duration::from_secs(75);

#[derive(Clone)]
pub struct AppState {
    pub config: GatewayConfig,
    pub hub: Arc<PaymentHub>,
    pub cache: Arc<EdgeCache>,
    pub relayer: Arc<RelayerPool>,
    pub metrics: Arc<GatewayMetrics>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct HealthResponse {
    status: &'static str,
    chain_id: u64,
    active_ws_connections: u64,
    active_recipient_channels: usize,
    indexed_head_block: u64,
    relayer_shards: usize,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WsSubscribeMessage {
    #[serde(rename = "type")]
    msg_type: String,
    chain_id: Option<u64>,
    address: Option<String>,
    session_id_hash: Option<String>,
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/metrics", get(metrics_handler))
        .route("/ws", get(ws_handler))
        .route("/v1/username/:handle", get(resolve_username_handler))
        .route("/v1/address/:address", get(reverse_resolve_handler))
        .route("/v1/relay/permit", post(relay_permit_handler))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn health_handler(State(state): State<AppState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        chain_id: state.config.monad_chain_id,
        active_ws_connections: state.metrics.ws_active_connections.load(Ordering::Relaxed),
        active_recipient_channels: state.hub.active_recipient_channels(),
        indexed_head_block: state.metrics.indexer_head_block.load(Ordering::Relaxed),
        relayer_shards: state.relayer.shard_count(),
    })
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.metrics.render_prometheus(),
    )
}

fn extract_client_key(
    headers: &HeaderMap,
    peer: Option<ConnectInfo<SocketAddr>>,
    trust_proxy_headers: bool,
) -> String {
    if trust_proxy_headers {
        if let Some(val) = headers
            .get("cf-connecting-ip")
            .and_then(|v| v.to_str().ok())
        {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        if let Some(val) = headers.get("x-real-ip").and_then(|v| v.to_str().ok()) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        if let Some(val) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
            if let Some(last) = val
                .rsplit(',')
                .next()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return last.to_string();
            }
        }
    }
    peer.map(|ConnectInfo(addr)| addr.ip().to_string())
        .unwrap_or_else(|| "unknown".to_string())
}

async fn resolve_username_handler(
    State(state): State<AppState>,
    Path(handle): Path<String>,
    headers: HeaderMap,
    peer: Option<ConnectInfo<SocketAddr>>,
) -> impl IntoResponse {
    let client_key = extract_client_key(&headers, peer, state.config.trust_proxy_headers);
    if !state.cache.allow_request(&client_key).await {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({ "error": "Rate limit exceeded" })),
        );
    }

    match state.cache.resolve_username(&handle).await {
        Some(address) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "username": EdgeCache::normalize_username(&handle),
                "address": address
            })),
        ),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Username not found" })),
        ),
    }
}

async fn reverse_resolve_handler(
    State(state): State<AppState>,
    Path(address): Path<String>,
    headers: HeaderMap,
    peer: Option<ConnectInfo<SocketAddr>>,
) -> impl IntoResponse {
    let client_key = extract_client_key(&headers, peer, state.config.trust_proxy_headers);
    if !state.cache.allow_request(&client_key).await {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({ "error": "Rate limit exceeded" })),
        );
    }

    if !is_valid_evm_address(&address) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Invalid EVM address" })),
        );
    }

    match state.cache.reverse_resolve(&address).await {
        Some(username) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "address": address.to_lowercase(),
                "username": username
            })),
        ),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Address has no registered username" })),
        ),
    }
}

async fn relay_permit_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    peer: Option<ConnectInfo<SocketAddr>>,
    Json(payload): Json<PermitRelayRequest>,
) -> impl IntoResponse {
    let client_key = extract_client_key(&headers, peer, state.config.trust_proxy_headers);
    if !state.cache.allow_request(&client_key).await {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({ "error": "Rate limit exceeded" })),
        );
    }

    if !state.config.relayer_submission_enabled {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Json(serde_json::json!({
                "error": "Gasless permit submission worker is not enabled on this gateway"
            })),
        );
    }

    match state.relayer.enqueue_permit_relay(&payload).await {
        Ok(receipt) => (
            StatusCode::ACCEPTED,
            Json(serde_json::to_value(receipt).unwrap_or_default()),
        ),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": err })),
        ),
    }
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws_connection(socket, state))
}

async fn handle_ws_connection(socket: WebSocket, state: AppState) {
    state
        .metrics
        .ws_active_connections
        .fetch_add(1, Ordering::Relaxed);

    let (mut ws_tx, mut ws_rx) = socket.split();
    let mut subscribed_address: Option<String> = None;
    let mut session_filter: Option<String> = None;
    let mut rx_channel: Option<tokio::sync::broadcast::Receiver<crate::hub::PaymentLoggedEvent>> =
        None;
    let mut ping_ticker = tokio::time::interval(WS_PING_INTERVAL);
    ping_ticker.tick().await;
    let mut last_activity = Instant::now();

    loop {
        tokio::select! {
            _ = ping_ticker.tick() => {
                if last_activity.elapsed() > WS_IDLE_TIMEOUT {
                    break;
                }
                if ws_tx.send(Message::Ping(Vec::new())).await.is_err() {
                    break;
                }
            }
            incoming = ws_rx.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        last_activity = Instant::now();
                        if let Ok(cmd) = serde_json::from_str::<WsSubscribeMessage>(&text) {
                            if cmd.msg_type == "ping" {
                                let _ = ws_tx.send(Message::Text(r#"{"type":"pong"}"#.to_string())).await;
                                continue;
                            }
                            if cmd.msg_type == "subscribe" {
                                let chain_ok = cmd.chain_id.is_none_or(|c| c == state.config.monad_chain_id);
                                if let (true, Some(addr)) = (chain_ok, cmd.address.as_deref()) {
                                    if is_valid_evm_address(addr) {
                                        if let Some(prev) = subscribed_address.take() {
                                            drop(rx_channel.take());
                                            state.hub.cleanup_if_empty(&prev);
                                        }
                                        let norm = addr.to_lowercase();
                                        rx_channel = Some(state.hub.subscribe(&norm));
                                        subscribed_address = Some(norm);
                                        session_filter = cmd.session_id_hash.map(|s| s.to_lowercase());
                                        let _ = ws_tx.send(Message::Text(r#"{"type":"subscribed"}"#.to_string())).await;
                                    }
                                }
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        last_activity = Instant::now();
                        if ws_tx.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        last_activity = Instant::now();
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
            event = async {
                match rx_channel.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match event {
                    Ok(ev) => {
                        if let Some(expected) = &session_filter {
                            if ev.session_id_hash.as_deref().map(|s| s.to_lowercase()).as_deref() != Some(expected.as_str()) {
                                continue;
                            }
                        }
                        if let Ok(json) = serde_json::to_string(&ev) {
                            if ws_tx.send(Message::Text(json)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(RecvError::Lagged(_)) => continue,
                    Err(RecvError::Closed) => break,
                }
            }
        }
    }

    drop(rx_channel);
    if let Some(addr) = subscribed_address {
        state.hub.cleanup_if_empty(&addr);
    }
    state
        .metrics
        .ws_active_connections
        .fetch_sub(1, Ordering::Relaxed);
}
