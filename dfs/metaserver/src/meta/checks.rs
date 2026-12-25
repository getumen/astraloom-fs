//! What is checked of a request about a file, and the errors that clients
//! know by their beginning.

use crate::dfs::{BlockReport, FileMetadata, WritePrecondition};
use std::collections::{HashMap, HashSet};

/// Error for an operation on a path that an unfinished rename holds.
pub const PATH_LOCKED_ERROR: &str = "Path is locked by a rename";

/// The upload in parts that a staged write belongs to, as the beginning
/// `mpu:<upload>:` that the ids of all its writes have (`upload_prefix` in the
/// S3 gateway).
pub fn upload_of(writer_id: &str) -> Option<&str> {
    const UPLOAD: &str = "mpu:";
    let end = writer_id.strip_prefix(UPLOAD)?.find(':')?;
    Some(&writer_id[..UPLOAD.len() + end + 1])
}

/// Prefix of the error for a write whose precondition does not hold.
pub const PRECONDITION_FAILED: &str = "PRECONDITION_FAILED";

/// Whether a write may replace `current` (None: the file does not exist).
pub fn check_precondition(
    current: Option<&FileMetadata>,
    precondition: Option<&WritePrecondition>,
) -> Result<(), String> {
    use crate::dfs::write_precondition::Condition;
    let Some(condition) = precondition.and_then(|p| p.condition.as_ref()) else {
        return Ok(());
    };
    let holds = match (condition, current) {
        (Condition::MustNotExist(_), current) => current.is_none(),
        (Condition::EtagMatch(etag), Some(f)) => &f.etag_md5 == etag,
        (Condition::GenerationMatch(g), Some(f)) => f.generation == *g,
        (Condition::GenerationMatch(0), None) => true,
        (_, None) => false,
    };
    if holds {
        Ok(())
    } else if current.is_some() && matches!(condition, Condition::MustNotExist(_)) {
        Err(format!("{}: File already exists", PRECONDITION_FAILED))
    } else if current.is_none() {
        Err(format!("{}: File not found", PRECONDITION_FAILED))
    } else {
        Err(format!(
            "{}: the current version does not match",
            PRECONDITION_FAILED
        ))
    }
}

/// The refusal of a CompleteFile whose reports do not pass
/// `reports_every_block`.
pub const BAD_BLOCK_REPORTS: &str =
    "CompleteFile must report every block of the write once, with its BLAKE3 and its copies";

/// Whether block reports name exactly the blocks of `write`, each once,
/// each with its BLAKE3: of the block's bytes for a replicated block, of
/// each of its k+m shards for an EC block. A replicated block also needs the
/// servers that acknowledged a copy: at least one, each once, each one the
/// block was allocated to.
pub fn reports_every_block(write: &FileMetadata, reports: &[BlockReport]) -> bool {
    let is_hash = |h: &Vec<u8>| h.len() == dfs_common::integrity::HASH_LEN;
    let reported: HashMap<&str, &BlockReport> =
        reports.iter().map(|r| (r.block_id.as_str(), r)).collect();
    reported.len() == reports.len()
        && reported.len() == write.blocks.len()
        && write.blocks.iter().all(|b| {
            reported.get(b.block_id.as_str()).is_some_and(|r| {
                if b.ec_data_shards > 0 {
                    is_hash(&r.blake3)
                        && r.shard_blake3.len() == (b.ec_data_shards + b.ec_parity_shards) as usize
                        && r.shard_blake3.iter().all(is_hash)
                        && r.locations.is_empty()
                } else {
                    let holders: HashSet<&String> = r.locations.iter().collect();
                    is_hash(&r.blake3)
                        && r.shard_blake3.is_empty()
                        && !holders.is_empty()
                        && holders.len() == r.locations.len()
                        && holders.iter().all(|l| b.locations.contains(l))
                }
            })
        })
}

/// Prefix of the error for a write with a block that too few servers
/// acknowledged (`MasterConfig::min_write_replicas`).
pub const TOO_FEW_REPLICAS: &str = "TOO_FEW_REPLICAS";

/// Refuses reports of a replicated block with fewer than `min` copies: the
/// loss of one server could lose the block before the healer copies it.
pub(crate) fn check_min_replicas(reports: &[BlockReport], min: usize) -> Result<(), String> {
    match reports
        .iter()
        .find(|r| r.shard_blake3.is_empty() && r.locations.len() < min)
    {
        Some(r) => Err(format!(
            "{}: block {} has {} copies, a write needs {}",
            TOO_FEW_REPLICAS,
            r.block_id,
            r.locations.len(),
            min
        )),
        None => Ok(()),
    }
}

/// Prefix of the error for a ComposeFile part that is not a sealed write.
pub const INVALID_PART: &str = "INVALID_PART";

/// Prefix of the error for a ComposeFile whose attributes_from write is gone.
pub const NO_SUCH_UPLOAD: &str = "NO_SUCH_UPLOAD";
/// The answer to a file of more blocks than `MAX_BLOCKS`.
pub const TOO_MANY_BLOCKS: &str = "TOO_MANY_BLOCKS";
/// The most blocks of a file. They are in one record, which is read and
/// written as a whole and has to fit in a message between Masters. The largest
/// S3 object, 5 TiB, has 81,920 blocks of 64 MiB.
pub const MAX_BLOCKS: usize = 100_000;

/// Prefix of the error for a write whose container (S3: the bucket's
/// marker) does not exist when it is published.
pub const NO_SUCH_CONTAINER: &str = "NO_SUCH_CONTAINER";

/// Prefix of the error for a DeleteFile with empty_prefix whose prefix
/// holds other files.
pub const NOT_EMPTY: &str = "NOT_EMPTY";

/// Sets the BLAKE3 and size of each reported block, and the locations of a
/// replicated one: the servers that acknowledged it, not all it was allocated
/// to. A listed server without the block would count as a copy, and the
/// healer would not replace it.
pub(crate) fn fill_reports(write: &mut FileMetadata, reports: &[BlockReport]) {
    for info in reports {
        if let Some(block) = write
            .blocks
            .iter_mut()
            .find(|b| b.block_id == info.block_id)
        {
            block.blake3 = info.blake3.clone();
            block.shard_blake3 = info.shard_blake3.clone();
            block.size = info.actual_size;
            block.original_size = info.actual_size;
            if block.ec_data_shards == 0 {
                block.locations = info.locations.clone();
            }
        }
    }
}

/// The error of a request older than every one the client still waits for:
/// a delayed copy of a request the client already had the response of.
pub const STALE_REQUEST: &str = "STALE_REQUEST";
