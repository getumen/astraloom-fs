//! Measures what one shard's in-memory metadata costs as it grows: resident
//! memory, the size and time of a snapshot (the whole state as JSON, as
//! `RaftNode::create_snapshot` writes it) and the time to load one.
//!
//! cargo run --release -p dfs-metaserver --example metadata_scale -- 100000 1000000
//!
//! Each file has one block with three replicas. See docs/planet_scale.md.

use dfs_metaserver::dfs::{BlockInfo, FileMetadata};
use dfs_metaserver::master::MasterState;
use dfs_metaserver::simple_raft::AppState;
use std::time::Instant;

fn resident_bytes() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("Linux /proc");
    let kib: u64 = status
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .and_then(|v| v.split_whitespace().next())
        .and_then(|v| v.parse().ok())
        .expect("VmRSS");
    kib * 1024
}

fn file(i: u64) -> FileMetadata {
    FileMetadata {
        path: format!("/bucket-{:02}/data/part-{i:012}.bin", i % 16),
        size: 64 << 20,
        blocks: vec![BlockInfo {
            block_id: uuid::Uuid::from_u128(i as u128).to_string(),
            size: 64 << 20,
            locations: (0..3)
                .map(|r| format!("https://chunkserver-{:04}:50052", (i + r) % 1000))
                .collect(),
            blake3: vec![i as u8; 32],
            original_size: 64 << 20,
            ..Default::default()
        }],
        etag_md5: format!("{i:032x}"),
        created_at_ms: 1_700_000_000_000 + i,
        writer_id: uuid::Uuid::from_u128(!(i as u128)).to_string(),
        generation: i,
        ..Default::default()
    }
}

fn main() {
    let counts: Vec<u64> = std::env::args()
        .skip(1)
        .map(|a| a.parse().expect("a number of files"))
        .collect();
    println!("files memory_B/file snapshot_B/file snapshot_ms load_ms");
    for n in counts {
        let before = resident_bytes();
        let mut state = MasterState::default();
        for i in 0..n {
            let f = file(i);
            state.files.insert(f.path.clone(), f);
        }
        let memory = resident_bytes().saturating_sub(before);
        let state = AppState::Master(state);

        let start = Instant::now();
        let snapshot = serde_json::to_vec(&state).expect("serialize");
        let save = start.elapsed();
        drop(state);

        let start = Instant::now();
        let loaded: AppState = serde_json::from_slice(&snapshot).expect("deserialize");
        let load = start.elapsed();
        let AppState::Master(loaded) = loaded else {
            panic!("not a Master's state")
        };
        assert_eq!(loaded.files.len() as u64, n);

        println!(
            "{n} {} {} {} {}",
            memory / n,
            snapshot.len() as u64 / n,
            save.as_millis(),
            load.as_millis()
        );
    }
}
