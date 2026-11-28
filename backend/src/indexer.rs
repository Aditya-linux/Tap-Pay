use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tiny_keccak::{Hasher, Keccak};
use tracing::{info, warn};

use crate::config::GatewayConfig;
use crate::hub::{PaymentHub, PaymentLoggedEvent};
use crate::metrics::GatewayMetrics;

/// Monad RPC enforces a maximum 100 inclusive block span per `eth_getLogs` request.
pub const MAX_LOG_BLOCK_RANGE: u64 = 100;

const TAPPAY_LEDGER_EVENT_SIG: &str = "PaymentLogged(address,address,uint256,bytes32,uint256)";
const MULTI_LEDGER_EVENT_SIG: &str = "PaymentLogged(address,address,address,uint256,bytes32)";

pub fn topic_hash(signature: &str) -> String {
    let mut keccak = Keccak::v256();
    let mut output = [0u8; 32];
    keccak.update(signature.as_bytes());
    keccak.finalize(&mut output);
    format!("0x{}", hex::encode(output))
}

#[derive(Debug, Deserialize)]
struct JsonRpcResponse<T> {
    result: Option<T>,
    error: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RawRpcLog {
    pub address: String,
    pub topics: Vec<String>,
    pub data: String,
    pub transaction_hash: Option<String>,
    pub block_number: Option<String>,
}

/// Decode a raw `PaymentLogged` log from either TapPayLedger or MultiTokenLedger.
pub fn decode_payment_log(log: &RawRpcLog, chain_id: u64) -> Option<PaymentLoggedEvent> {
    let topic0 = log.topics.first()?.to_lowercase();
    let tappay_topic = topic_hash(TAPPAY_LEDGER_EVENT_SIG);
    let multi_topic = topic_hash(MULTI_LEDGER_EVENT_SIG);

    let tx_hash = log.transaction_hash.clone()?;
    let block_number = parse_hex_u64(log.block_number.as_deref()?)?;
    let data_bytes = hex::decode(log.data.strip_prefix("0x").unwrap_or(&log.data)).ok()?;

    if topic0 == tappay_topic {
        // PaymentLogged(address indexed from, address indexed to, uint256 amount, bytes32 sessionId, uint256 timestamp)
        if log.topics.len() < 3 || data_bytes.len() < 64 {
            return None;
        }
        let from = topic_to_address(&log.topics[1])?;
        let to = topic_to_address(&log.topics[2])?;
        let amount_wei = be_word_to_decimal(&data_bytes[0..32])?;
        let session_id_hash = format!("0x{}", hex::encode(&data_bytes[32..64]));

        return Some(PaymentLoggedEvent::new(
            chain_id,
            from,
            to,
            None,
            Some("MON".to_string()),
            amount_wei,
            Some(session_id_hash),
            tx_hash,
            block_number,
        ));
    }

    if topic0 == multi_topic {
        // PaymentLogged(address indexed from, address indexed to, address indexed token, uint256 amount, bytes32 sessionIdHash)
        if log.topics.len() < 4 || data_bytes.len() < 64 {
            return None;
        }
        let from = topic_to_address(&log.topics[1])?;
        let to = topic_to_address(&log.topics[2])?;
        let token = topic_to_address(&log.topics[3])?;
        let amount_wei = be_word_to_decimal(&data_bytes[0..32])?;
        let session_id_hash = format!("0x{}", hex::encode(&data_bytes[32..64]));
        let is_native = token == "0x0000000000000000000000000000000000000000";

        return Some(PaymentLoggedEvent::new(
            chain_id,
            from,
            to,
            if is_native { None } else { Some(token) },
            if is_native {
                Some("MON".to_string())
            } else {
                None
            },
            amount_wei,
            Some(session_id_hash),
            tx_hash,
            block_number,
        ));
    }

    None
}

fn topic_to_address(topic: &str) -> Option<String> {
    let clean = topic
        .strip_prefix("0x")
        .or_else(|| topic.strip_prefix("0X"))?;
    if clean.len() != 64 || !clean.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(format!("0x{}", clean[24..64].to_lowercase()))
}

fn parse_hex_u64(hex_str: &str) -> Option<u64> {
    let clean = hex_str
        .strip_prefix("0x")
        .or_else(|| hex_str.strip_prefix("0X"))
        .unwrap_or(hex_str);
    u64::from_str_radix(clean, 16).ok()
}

/// Convert a 32-byte big-endian unsigned integer into a base-10 string without external bigint deps.
fn be_word_to_decimal(word: &[u8]) -> Option<String> {
    if word.len() != 32 {
        return None;
    }
    // Fast path for values fitting in u128 (covers > 3.4e38 wei, well beyond realistic token supplies).
    if word[0..16].iter().all(|&b| b == 0) {
        let mut buf = [0u8; 16];
        buf.copy_from_slice(&word[16..32]);
        return Some(u128::from_be_bytes(buf).to_string());
    }
    // General big-endian base-10 conversion for arbitrary 256-bit integers.
    let mut digits: Vec<u8> = vec![0];
    for &byte in word {
        let mut carry = byte as u32;
        for d in &mut digits {
            let val = (*d as u32) * 256 + carry;
            *d = (val % 10) as u8;
            carry = val / 10;
        }
        while carry > 0 {
            digits.push((carry % 10) as u8);
            carry /= 10;
        }
    }
    while digits.len() > 1 && *digits.last()? == 0 {
        digits.pop();
    }
    Some(
        digits
            .into_iter()
            .rev()
            .map(|d| (b'0' + d) as char)
            .collect(),
    )
}

/// Spawn the background Monad event indexer.
/// Streams `PaymentLogged` logs from configured ledgers once and fans out to all WebSocket subscribers.
pub fn spawn_monad_indexer(
    config: GatewayConfig,
    hub: Arc<PaymentHub>,
    metrics: Arc<GatewayMetrics>,
) {
    let mut addresses = Vec::new();
    if let Some(addr) = config.tappay_ledger_address.clone() {
        addresses.push(addr);
    }
    if let Some(addr) = config.multi_token_ledger_address.clone() {
        addresses.push(addr);
    }
    if addresses.is_empty() {
        info!("No ledger addresses configured; Monad event indexer is idle.");
        return;
    }

    let topics = vec![
        topic_hash(TAPPAY_LEDGER_EVENT_SIG),
        topic_hash(MULTI_LEDGER_EVENT_SIG),
    ];

    tokio::spawn(async move {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .expect("failed to build reqwest client");
        let poll_interval = Duration::from_millis(config.indexer_poll_ms);
        let mut next_block: Option<u64> = None;

        info!(
            chain_id = config.monad_chain_id,
            ledger_count = addresses.len(),
            poll_ms = config.indexer_poll_ms,
            "Monad PaymentLogged indexer started"
        );

        loop {
            match fetch_block_number(&client, &config.monad_rpc_url).await {
                Ok(head) => {
                    metrics.indexer_head_block.store(head, Ordering::Relaxed);
                    let start = match next_block {
                        Some(b) => b,
                        None => {
                            next_block = Some(head);
                            tokio::time::sleep(poll_interval).await;
                            continue;
                        }
                    };

                    if start <= head {
                        let end = (start + MAX_LOG_BLOCK_RANGE - 1).min(head);
                        match fetch_logs(
                            &client,
                            &config.monad_rpc_url,
                            &addresses,
                            &topics,
                            start,
                            end,
                        )
                        .await
                        {
                            Ok(logs) => {
                                for raw in logs {
                                    if let Some(event) =
                                        decode_payment_log(&raw, config.monad_chain_id)
                                    {
                                        metrics
                                            .indexer_logs_processed
                                            .fetch_add(1, Ordering::Relaxed);
                                        hub.publish(event);
                                    }
                                }
                                next_block = Some(end + 1);
                            }
                            Err(err) => {
                                metrics.indexer_rpc_errors.fetch_add(1, Ordering::Relaxed);
                                warn!(error = %err, from = start, to = end, "eth_getLogs failed");
                            }
                        }
                    }
                }
                Err(err) => {
                    metrics.indexer_rpc_errors.fetch_add(1, Ordering::Relaxed);
                    warn!(error = %err, "eth_blockNumber failed");
                }
            }

            tokio::time::sleep(poll_interval).await;
        }
    });
}

async fn fetch_block_number(client: &reqwest::Client, rpc_url: &str) -> Result<u64, String> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_blockNumber",
        "params": []
    });
    let resp: JsonRpcResponse<String> = client
        .post(rpc_url)
        .json(&body)
        .send()
        .await
        .map_err(|e| sanitize_reqwest_error("eth_blockNumber", &e))?
        .json()
        .await
        .map_err(|_| "eth_blockNumber JSON decode failed".to_string())?;
    if resp.error.is_some() {
        return Err("eth_blockNumber returned JSON-RPC error".to_string());
    }
    let hex_num = resp
        .result
        .ok_or_else(|| "missing eth_blockNumber result".to_string())?;
    parse_hex_u64(&hex_num).ok_or_else(|| "invalid hex block number".to_string())
}

async fn fetch_logs(
    client: &reqwest::Client,
    rpc_url: &str,
    addresses: &[String],
    topics: &[String],
    from_block: u64,
    to_block: u64,
) -> Result<Vec<RawRpcLog>, String> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "eth_getLogs",
        "params": [{
            "address": addresses,
            "topics": [topics],
            "fromBlock": format!("0x{from_block:x}"),
            "toBlock": format!("0x{to_block:x}")
        }]
    });
    let resp: JsonRpcResponse<Vec<RawRpcLog>> = client
        .post(rpc_url)
        .json(&body)
        .send()
        .await
        .map_err(|e| sanitize_reqwest_error("eth_getLogs", &e))?
        .json()
        .await
        .map_err(|_| "eth_getLogs JSON decode failed".to_string())?;
    if resp.error.is_some() {
        return Err("eth_getLogs returned JSON-RPC error".to_string());
    }
    resp.result
        .ok_or_else(|| "missing eth_getLogs result".to_string())
}

fn sanitize_reqwest_error(method: &str, err: &reqwest::Error) -> String {
    if err.is_timeout() {
        format!("{method} request timed out")
    } else if let Some(status) = err.status() {
        format!("{method} HTTP error {}", status.as_u16())
    } else if err.is_connect() {
        format!("{method} connection error")
    } else {
        format!("{method} transport error")
    }
}
