use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use tappay_gateway::cache::EdgeCache;
use tappay_gateway::config::GatewayConfig;
use tappay_gateway::hub::{PaymentHub, PaymentLoggedEvent};
use tappay_gateway::indexer::{decode_payment_log, topic_hash, RawRpcLog};
use tappay_gateway::metrics::GatewayMetrics;
use tappay_gateway::relayer::{PermitRelayRequest, RelayerPool};
use tappay_gateway::routes::{build_router, AppState};

const ADDR_A: &str = "0x1111111111111111111111111111111111111111";
const ADDR_B: &str = "0x2222222222222222222222222222222222222222";
const TOKEN_AUSD: &str = "0x3333333333333333333333333333333333333333";
const SHARD_1: &str = "0x4444444444444444444444444444444444444444";
const SHARD_2: &str = "0x5555555555555555555555555555555555555555";

fn test_config(rate_limit: u32) -> GatewayConfig {
    GatewayConfig {
        port: 0,
        monad_rpc_url: "https://rpc.monad.xyz".to_string(),
        monad_chain_id: 143,
        tappay_ledger_address: None,
        multi_token_ledger_address: None,
        indexer_poll_ms: 400,
        redis_url: None,
        supabase_url: None,
        supabase_anon_key: None,
        rate_limit_per_min: rate_limit,
        trust_proxy_headers: false,
        relayer_shard_addresses: vec![SHARD_1.to_string(), SHARD_2.to_string()],
        relayer_submission_enabled: false,
    }
}

fn pad_address_topic(addr: &str) -> String {
    let clean = addr.strip_prefix("0x").unwrap_or(addr);
    format!("0x{:0>64}", clean)
}

#[tokio::test]
async fn hub_fans_out_events_and_cleans_up_empty_channels() {
    let metrics = Arc::new(GatewayMetrics::new());
    let hub = PaymentHub::new(Arc::clone(&metrics));

    let mut rx1 = hub.subscribe(ADDR_B);
    let mut rx2 = hub.subscribe(&ADDR_B.to_uppercase());
    assert_eq!(hub.active_recipient_channels(), 1);

    let event = PaymentLoggedEvent::new(
        143,
        ADDR_A.to_string(),
        ADDR_B.to_string(),
        None,
        Some("MON".to_string()),
        "1000000000000000000".to_string(),
        Some(format!("0x{}", "aa".repeat(32))),
        format!("0x{}", "bb".repeat(32)),
        42,
    );

    let delivered = hub.publish(event.clone());
    assert_eq!(delivered, 2);
    assert_eq!(rx1.recv().await.unwrap(), event);
    assert_eq!(rx2.recv().await.unwrap(), event);

    drop(rx1);
    drop(rx2);
    hub.cleanup_if_empty(ADDR_B);
    assert_eq!(hub.active_recipient_channels(), 0);
}

#[test]
fn indexer_decodes_tappay_and_multitoken_logs() {
    let session = "cc".repeat(32);
    let amount_hex = format!("{:064x}", 25_000_000u128);
    let ts_hex = format!("{:064x}", 1_700_000_000u64);

    let tappay_log = RawRpcLog {
        address: ADDR_A.to_string(),
        topics: vec![
            topic_hash("PaymentLogged(address,address,uint256,bytes32,uint256)"),
            pad_address_topic(ADDR_A),
            pad_address_topic(ADDR_B),
        ],
        data: format!("0x{amount_hex}{session}{ts_hex}"),
        transaction_hash: Some(format!("0x{}", "11".repeat(32))),
        block_number: Some("0x2a".to_string()),
    };

    let decoded_mon = decode_payment_log(&tappay_log, 143).expect("should decode TapPayLedger log");
    assert_eq!(decoded_mon.from, ADDR_A);
    assert_eq!(decoded_mon.to, ADDR_B);
    assert_eq!(decoded_mon.token_symbol.as_deref(), Some("MON"));
    assert_eq!(decoded_mon.amount_wei, "25000000");
    assert_eq!(decoded_mon.block_number, 42);

    let multi_log = RawRpcLog {
        address: ADDR_A.to_string(),
        topics: vec![
            topic_hash("PaymentLogged(address,address,address,uint256,bytes32)"),
            pad_address_topic(ADDR_A),
            pad_address_topic(ADDR_B),
            pad_address_topic(TOKEN_AUSD),
        ],
        data: format!("0x{amount_hex}{session}"),
        transaction_hash: Some(format!("0x{}", "22".repeat(32))),
        block_number: Some("0x64".to_string()),
    };

    let decoded_erc20 =
        decode_payment_log(&multi_log, 143).expect("should decode MultiTokenLedger log");
    assert_eq!(decoded_erc20.token.as_deref(), Some(TOKEN_AUSD));
    assert_eq!(decoded_erc20.amount_wei, "25000000");
    assert_eq!(decoded_erc20.block_number, 100);
}

#[tokio::test]
async fn relayer_pool_shards_nonces_and_rejects_invalid_permits() {
    let metrics = Arc::new(GatewayMetrics::new());
    let pool = RelayerPool::new(143, vec![SHARD_1.to_string(), SHARD_2.to_string()], metrics);

    let future_deadline = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 600;

    let valid_req = PermitRelayRequest {
        chain_id: 143,
        token: TOKEN_AUSD.to_string(),
        from: ADDR_A.to_string(),
        to: ADDR_B.to_string(),
        amount_wei: "5000000".to_string(),
        session_id_hash: format!("0x{}", "dd".repeat(32)),
        deadline: future_deadline,
        v: 27,
        r: format!("0x{}", "12".repeat(32)),
        s: format!("0x{}", "34".repeat(32)),
    };

    let r1 = pool.enqueue_permit_relay(&valid_req).await.unwrap();
    let r2 = pool.enqueue_permit_relay(&valid_req).await.unwrap();
    let r3 = pool.enqueue_permit_relay(&valid_req).await.unwrap();

    assert_eq!(r1.relayer_shard, SHARD_1);
    assert_eq!(r1.assigned_nonce, 0);
    assert_eq!(r2.relayer_shard, SHARD_2);
    assert_eq!(r2.assigned_nonce, 0);
    assert_eq!(r3.relayer_shard, SHARD_1);
    assert_eq!(r3.assigned_nonce, 1);
    assert_eq!(pool.pending_count().await, 3);
    assert_eq!(pool.pop_next_for_shard(0).await.unwrap().assigned_nonce, 0);
    assert_eq!(pool.pending_count().await, 2);

    let mut expired = valid_req.clone();
    expired.deadline = 1;
    assert!(pool.enqueue_permit_relay(&expired).await.is_err());

    let mut self_pay = valid_req.clone();
    self_pay.to = ADDR_A.to_string();
    assert!(pool.enqueue_permit_relay(&self_pay).await.is_err());

    let mut oversized_amount = valid_req;
    oversized_amount.amount_wei = format!("{}1", "0".repeat(100));
    assert!(pool.enqueue_permit_relay(&oversized_amount).await.is_err());
}

#[tokio::test]
async fn edge_cache_eviction_at_capacity_does_not_deadlock() {
    let config = test_config(5);
    let metrics = Arc::new(GatewayMetrics::new());
    let cache = EdgeCache::new(&config, metrics)
        .await
        .with_capacity_limits(2, 2);

    cache.put_username("user1", Some(ADDR_A)).await;
    cache.put_username("user2", Some(ADDR_B)).await;
    // Third live insert forces eviction on a full DashMap — must not deadlock.
    cache.put_username("user3", Some(ADDR_A)).await;
    assert_eq!(
        cache.resolve_username("user3").await.as_deref(),
        Some(ADDR_A)
    );

    assert!(cache.allow_request("ip-1").await);
    assert!(cache.allow_request("ip-2").await);
    // Third distinct live IP forces rate-bucket eviction — must not deadlock.
    assert!(cache.allow_request("ip-3").await);
}

#[tokio::test]
async fn http_routes_serve_health_metrics_cached_usernames_and_rate_limits() {
    let config = test_config(3);
    let metrics = Arc::new(GatewayMetrics::new());
    let hub = Arc::new(PaymentHub::new(Arc::clone(&metrics)));
    let cache = Arc::new(EdgeCache::new(&config, Arc::clone(&metrics)).await);
    let relayer = Arc::new(RelayerPool::new(
        config.monad_chain_id,
        config.relayer_shard_addresses.clone(),
        Arc::clone(&metrics),
    ));

    cache.put_username("Al1ce", Some(ADDR_A)).await;
    cache.put_reverse(ADDR_A, Some("allce")).await;

    let app = build_router(AppState {
        config,
        hub,
        cache,
        relayer,
        metrics,
    });

    // 1. Health endpoint
    let health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    // 2. Cached username lookup (normalized Al1ce -> allce)
    let lookup = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/username/allce")
                .header("x-real-ip", "203.0.113.10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(lookup.status(), StatusCode::OK);

    // 3. Cached reverse lookup
    let reverse = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/address/{ADDR_A}"))
                .header("x-real-ip", "203.0.113.10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reverse.status(), StatusCode::OK);

    // 4. Third request within limit -> 404 (unknown handle)
    let miss = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/username/nobody")
                .header("x-real-ip", "203.0.113.10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(miss.status(), StatusCode::NOT_FOUND);

    // 5. Fourth request exceeds rate_limit_per_min=3 -> 429 even with spoofed x-real-ip
    //    because trust_proxy_headers is false by default.
    let limited = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/username/allce")
                .header("x-real-ip", "198.51.100.99")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);

    // 6. Prometheus metrics endpoint
    let prom = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prom.status(), StatusCode::OK);
}

#[tokio::test]
async fn relay_permit_endpoint_returns_501_until_submission_worker_is_enabled() {
    let config = test_config(10);
    let metrics = Arc::new(GatewayMetrics::new());
    let hub = Arc::new(PaymentHub::new(Arc::clone(&metrics)));
    let cache = Arc::new(EdgeCache::new(&config, Arc::clone(&metrics)).await);
    let relayer = Arc::new(RelayerPool::new(
        config.monad_chain_id,
        config.relayer_shard_addresses.clone(),
        Arc::clone(&metrics),
    ));

    let app = build_router(AppState {
        config,
        hub,
        cache,
        relayer,
        metrics,
    });

    let future_deadline = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 600;
    let body = serde_json::json!({
        "chainId": 143,
        "token": TOKEN_AUSD,
        "from": ADDR_A,
        "to": ADDR_B,
        "amountWei": "5000000",
        "sessionIdHash": format!("0x{}", "dd".repeat(32)),
        "deadline": future_deadline,
        "v": 27,
        "r": format!("0x{}", "12".repeat(32)),
        "s": format!("0x{}", "34".repeat(32)),
    });

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/relay/permit")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);
}
