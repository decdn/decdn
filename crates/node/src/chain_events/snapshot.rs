//! The block an enumeration pins its `eth_call` reads to.
//!
//! An enumeration that pages a swap-and-pop set must read every page and the
//! count it checks them against at one block, or a removal between two reads
//! can move an unread element into a read slot. `snapshot_block` picks that
//! block for the registry and origin-seat snapshots.

use alloy::eips::BlockId;
use alloy::primitives::Address;
use alloy::providers::Provider;
use anyhow::Result;
use decdn_common::redact::sanitize_err_chain;
use tracing::{info, warn};

use super::timed;

/// How far below the reported head an enumeration snapshot pins its reads.
///
/// A load-balanced RPC reports the head of its freshest upstream, then routes
/// each call to any upstream. An `eth_call` pinned to that exact block fails on
/// every upstream that has not reached it yet, while an older block resolves on
/// all of them. So the reported head is not a block every upstream can serve.
/// 256 blocks is about 64s on Arbitrum, above the 40–200 block upstream lag seen
/// behind a hosted balancer (#2164).
///
/// The margin is a block count, sized for Arbitrum's ~250ms blocks. A provider
/// that keeps no state that far back (a full node that prunes state within 256
/// blocks; geth keeps 128) fails the lagged read, and the snapshot pins at the
/// head instead (see `snapshot_block`).
pub const SNAPSHOT_LAG_MARGIN_BLOCKS: u64 = 256;

/// The block an enumeration of `contract` pins its reads to:
/// [`SNAPSHOT_LAG_MARGIN_BLOCKS`] below the head.
///
/// A contract with no code at that block was deployed inside the margin — a
/// fresh local chain, or a boot right after a deploy. Reads pinned there would
/// decode an empty return, so the snapshot takes the head instead. That head pin
/// is exposed to upstream lag again; a failed read retries, and the lagged pin
/// returns once the chain is `SNAPSHOT_LAG_MARGIN_BLOCKS` past the deploy.
///
/// A provider that keeps no state at the lagged block fails the code read
/// there. No JSON-RPC code marks that case, so the snapshot probes the same
/// read at the head: when the head answers, the snapshot takes the head. That
/// head pin is exposed to upstream lag the same way, and the next call probes
/// the lagged block again.
///
/// `Err` keeps the provider's typed cause in its chain, so a boot read can
/// classify it (`boot_retry::is_permanent_boot_error`). When both code reads
/// fail, that cause is the lagged read's.
pub(crate) async fn snapshot_block<P: Provider>(provider: &P, contract: Address) -> Result<u64> {
    let head = timed(None, "eth_blockNumber", provider.get_block_number()).await?;
    let lagged = head.saturating_sub(SNAPSHOT_LAG_MARGIN_BLOCKS);
    let code_at = |block: u64| {
        timed(
            None,
            "eth_getCode",
            provider
                .get_code_at(contract)
                .block_id(BlockId::number(block)),
        )
    };
    let code = match code_at(lagged).await {
        Ok(code) => code,
        Err(lagged_err) => {
            if let Err(head_err) = code_at(head).await {
                let head_err = sanitize_err_chain(&head_err);
                return Err(lagged_err.context(format!(
                    "eth_getCode failed at the lagged snapshot block {lagged} and at head \
                     {head} ({head_err})"
                )));
            }
            warn!(
                %contract,
                lagged,
                head,
                error = %sanitize_err_chain(&lagged_err),
                "the RPC serves no state at the lagged snapshot block; pinning the snapshot at head"
            );
            return Ok(head);
        }
    };
    if code.is_empty() {
        info!(
            %contract,
            lagged,
            head,
            "no contract code at the lagged snapshot block; pinning the snapshot at head"
        );
        return Ok(head);
    }
    Ok(lagged)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
