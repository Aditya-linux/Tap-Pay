use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::config::{is_valid_bytes32, is_valid_evm_address};
use crate::metrics::GatewayMetrics;

/// Incoming gasless EIP-2612 permit relay request matching `MultiTokenLedger.payERC20WithPermit`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PermitRelayRequest {
    pub chain_id: u64,
    pub token: String,
    pub from: String,
    pub to: String,
    pub amount_wei: String,
    pub session_id_hash: String,
    pub deadline: u64,
    pub v: u8,
    pub r: String,
    pub s: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PermitRelayReceipt {
    pub status: &'static str,
    pub relayer_shard: String,
    pub assigned_nonce: u64,
    pub session_id_hash: String,
}

#[derive(Debug)]
struct RelayerShard {
    address: String,
    next_nonce: Mutex<u64>,
    in_flight: AtomicU64,
}

/// Nonce-sharded gasless relayer pool.
/// Distributes concurrent `payERC20WithPermit` submissions across `N` independent relayer
/// signers so EVM sequential nonces never become a single-wallet bottleneck at 10K TPS.
pub struct RelayerPool {
    chain_id: u64,
    shards: Vec<RelayerShard>,
    rr_cursor: AtomicUsize,
    metrics: Arc<GatewayMetrics>,
}

impl RelayerPool {
    pub fn new(
        chain_id: u64,
        shard_addresses: Vec<String>,
        metrics: Arc<GatewayMetrics>,
    ) -> Self {
        let shards = shard_addresses
            .into_iter()
            .filter(|a| is_valid_evm_address(a))
            .map(|address| RelayerShard {
                address: address.to_lowercase(),
                next_nonce: Mutex::new(0),
                in_flight: AtomicU64::new(0),
            })
            .collect();

        Self {
            chain_id,
            shards,
            rr_cursor: AtomicUsize::new(0),
            metrics,
        }
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Validate a gasless permit request and reserve a monotonic nonce on the next relayer shard.
    pub async fn enqueue_permit_relay(
        &self,
        req: &PermitRelayRequest,
    ) -> Result<PermitRelayReceipt, String> {
        if let Err(err) = self.validate_request(req) {
            self.metrics
                .relayer_requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return Err(err);
        }

        if self.shards.is_empty() {
            self.metrics
                .relayer_requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return Err("No relayer shards configured (set RELAYER_SHARD_ADDRESSES)".to_string());
        }

        let idx = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % self.shards.len();
        let shard = &self.shards[idx];
        shard.in_flight.fetch_add(1, Ordering::Relaxed);

        let assigned_nonce = {
            let mut guard = shard.next_nonce.lock().await;
            let nonce = *guard;
            *guard += 1;
            nonce
        };

        shard.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.metrics
            .relayer_requests_accepted
            .fetch_add(1, Ordering::Relaxed);

        Ok(PermitRelayReceipt {
            status: "queued",
            relayer_shard: shard.address.clone(),
            assigned_nonce,
            session_id_hash: req.session_id_hash.to_lowercase(),
        })
    }

    fn validate_request(&self, req: &PermitRelayRequest) -> Result<(), String> {
        if req.chain_id != self.chain_id {
            return Err(format!(
                "Unsupported chainId {} (expected {})",
                req.chain_id, self.chain_id
            ));
        }
        if !is_valid_evm_address(&req.token) {
            return Err("Invalid token address".to_string());
        }
        if !is_valid_evm_address(&req.from) {
            return Err("Invalid sender address".to_string());
        }
        if !is_valid_evm_address(&req.to) {
            return Err("Invalid recipient address".to_string());
        }
        if req.from.eq_ignore_ascii_case(&req.to) {
            return Err("Self-payment is not permitted".to_string());
        }
        if !is_valid_bytes32(&req.session_id_hash) {
            return Err("Invalid sessionIdHash".to_string());
        }
        if !is_valid_bytes32(&req.r) || !is_valid_bytes32(&req.s) {
            return Err("Invalid permit signature r/s".to_string());
        }
        if req.v != 27 && req.v != 28 {
            return Err("Invalid permit signature v (must be 27 or 28)".to_string());
        }
        let amount: u128 = req
            .amount_wei
            .parse()
            .map_err(|_| "Invalid amountWei".to_string())?;
        if amount == 0 {
            return Err("amountWei must be greater than zero".to_string());
        }
        let now_sec = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        if req.deadline <= now_sec {
            return Err("Permit deadline has expired".to_string());
        }
        Ok(())
    }
}
