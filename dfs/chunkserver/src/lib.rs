pub mod dfs {
    include!(concat!(env!("OUT_DIR"), "/dfs.rs"));
}

pub mod bad_blocks;
pub mod chunkserver;
mod copy_name;
mod disk;
mod epoch;
mod fence;
pub mod heartbeat;
mod read_bounds;
mod shard_fences;
