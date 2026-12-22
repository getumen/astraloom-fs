//! Changes that the leader of a range makes to files by itself, for no client:
//! where copies of blocks are, conversion to erasure coding, tiers, and garbage
//! that is gone.
//!
//! They have no answer to keep. The leader finds out by itself that there is
//! something to change, and does again, from the state it then finds, what was
//! lost with a former leader. So each names the state that it is for (a
//! listed copy, a generation), and does nothing in another one.
//!
//! None of them touches a file that a rename holds: the version in the lock
//! would not have the change (formal/tla/MovingBlocks.tla).

use super::*;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Change {
    /// The copy of a block that was made for the version `version` of its
    /// locations, and so has the name `version + 1`, is on the server
    /// `location`. It is there in place of the one on `replaces`, which can be
    /// the same server (its copy was bad); the position is kept, which for an
    /// EC block says which shard it is. With no `replaces` it is one more copy
    /// of a replicated block. In another version nothing is recorded, and the
    /// copy stays unlisted (formal/tla/CopyNames.tla).
    Copied {
        block_id: String,
        version: u64,
        location: String,
        replaces: String,
    },
    /// The replicated block `block_id` of a version was encoded as `ec_block`.
    Encoded {
        generation: u64,
        block_id: String,
        ec_block: Box<BlockInfo>,
    },
    /// The file was read `times` times, lastly at `at_ms`.
    Read { times: u64, at_ms: u64 },
    /// The version was moved to the cold tier.
    MovedToCold { generation: u64, at_ms: u64 },
    /// The copies of these discarded blocks were deleted.
    Collected { block_ids: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Changed {
    No,
    Yes,
    /// `Copied`: the copy with this name on this server is not listed any more,
    /// and is to be deleted.
    Replaced {
        server: String,
        name: u64,
    },
}

/// Evaluates a change: the writes, and what it did.
pub fn change(
    view: &impl View,
    path: &str,
    change: Change,
    now_ms: u64,
) -> Result<(WriteBatch, Changed)> {
    let reader = Reader(view);
    let mut batch = WriteBatch::default();
    if let Change::Collected { block_ids } = change {
        for block_id in block_ids {
            batch.delete(key(path, kind::GARBAGE, block_id.as_bytes()));
        }
        return Ok((batch, Changed::Yes));
    }
    let nothing = Ok((WriteBatch::default(), Changed::No));
    let Some(mut file) = reader.file(path)? else {
        return nothing;
    };
    if reader.held(path)? {
        return nothing;
    }
    let mut done = Changed::Yes;
    match change {
        Change::Copied {
            block_id,
            version,
            location,
            replaces,
        } => {
            let Some(block) = file.blocks.iter_mut().find(|b| b.block_id == block_id) else {
                return nothing;
            };
            if block.locations_version != version {
                return nothing;
            }
            block.copy_names.resize(block.locations.len(), 0);
            let at = |server: &str| block.locations.iter().position(|l| l == server);
            match (at(&replaces), at(&location)) {
                // Two copies on one server would be one.
                (replaced, Some(listed)) if replaced != Some(listed) => return nothing,
                (Some(i), listed) => {
                    if listed.is_none() {
                        done = Changed::Replaced {
                            server: std::mem::replace(&mut block.locations[i], location),
                            name: block.copy_names[i],
                        };
                    }
                    block.copy_names[i] = version + 1;
                }
                (None, _) if replaces.is_empty() && block.ec_data_shards == 0 => {
                    block.locations.push(location);
                    block.copy_names.push(version + 1);
                }
                (None, _) => return nothing,
            }
            block.locations_version = version + 1;
        }
        Change::Encoded {
            generation,
            block_id,
            ec_block,
        } => {
            if file.generation != generation {
                return nothing;
            }
            let found = file.blocks.iter_mut().find(|b| b.block_id == block_id);
            let Some(block) = found.filter(|b| b.ec_data_shards == 0) else {
                return nothing;
            };
            let policy = (ec_block.ec_data_shards, ec_block.ec_parity_shards);
            let replicated = std::mem::replace(block, *ec_block);
            if file.blocks.iter().all(|b| b.ec_data_shards > 0) {
                (file.ec_data_shards, file.ec_parity_shards) = policy;
            }
            let replicated = FileMetadata {
                path: path.to_string(),
                blocks: vec![replicated],
                ..Default::default()
            };
            discard(&mut batch, &replicated, None, now_ms)?;
        }
        Change::Read { times, at_ms } => {
            file.access_count += times;
            file.last_access_ms = file.last_access_ms.max(at_ms);
        }
        Change::MovedToCold { generation, at_ms } => {
            if file.generation != generation {
                return nothing;
            }
            file.moved_to_cold_at_ms = at_ms;
        }
        Change::Collected { .. } => unreachable!("done above"),
    }
    batch.put(key(path, kind::FILE, b""), file.encode_to_vec());
    Ok((batch, done))
}

#[cfg(test)]
mod conformance;
