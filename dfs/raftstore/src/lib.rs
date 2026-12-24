//! Replication for the metadata store: Raft groups over a shared database.
//!
//! Layering (docs/multi_raft.md): the metadata code depends on this crate,
//! never the other way round.

pub mod kv;
pub mod multi;
mod open;
#[cfg(test)]
mod power_failure;
pub mod raft;
pub mod raft_kv;
pub mod range_disk;
pub mod range_store;

pub use open::open_db;
