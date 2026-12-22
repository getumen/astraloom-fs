//! Replication for the metadata store: Raft groups over a shared database.
//!
//! Layering (docs/multi_raft.md): the metadata code depends on this crate,
//! never the other way round.

pub mod raft;
pub mod range_store;
