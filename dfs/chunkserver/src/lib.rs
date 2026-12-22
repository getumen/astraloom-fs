pub mod dfs {
    include!(concat!(env!("OUT_DIR"), "/dfs.rs"));
}

pub mod chunkserver;
mod copy_name;
mod epoch;
mod fence;
mod read_bounds;
mod shard_fences;
