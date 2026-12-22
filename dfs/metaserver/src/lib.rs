pub mod dfs {
    include!(concat!(env!("OUT_DIR"), "/dfs.rs"));
}

#[cfg(test)]
mod block_audit_conformance;
#[cfg(test)]
mod block_gc_conformance;
#[cfg(test)]
mod block_locations_conformance;
#[cfg(test)]
mod block_write_conformance;
#[cfg(test)]
mod bucket_delete_conformance;
pub mod config_server;
#[cfg(test)]
mod ec_convert_conformance;

/// Whether the conformance tests run with their models' full bounds
/// (CONFORMANCE_FULL=1, as formal/check.sh does in a release build) or
/// with smaller ones that keep `cargo test` fast.
#[cfg(test)]
fn conformance_full() -> bool {
    std::env::var("CONFORMANCE_FULL").is_ok_and(|v| v == "1")
}
pub mod master;
pub mod meta;
#[cfg(test)]
mod moving_blocks_conformance;
#[cfg(test)]
mod object_put_conformance;
#[cfg(test)]
mod rack_spread_conformance;
#[cfg(test)]
mod raft_conformance;
#[cfg(test)]
mod rename_conformance;
#[cfg(test)]
mod rename_recovery_conformance;
#[cfg(test)]
mod rename_source_conformance;
pub mod sessions;
pub mod simple_raft;
pub mod split;
#[cfg(test)]
mod split_conformance;
pub mod split_driver;

// ============================================================================
// Common Type Aliases
// ============================================================================

use std::sync::{Arc, Mutex};

/// Shared application state handle.
/// Used for thread-safe access to the Raft state machine's application state.
pub type SharedAppState = Arc<Mutex<simple_raft::AppState>>;

/// Shared shard map handle.
/// Used for thread-safe access to the cluster's shard configuration.
pub type SharedShardMap = Arc<Mutex<dfs_common::sharding::ShardMap>>;

/// Result type for Raft operations.
pub type RaftResult<T> = anyhow::Result<T>;
