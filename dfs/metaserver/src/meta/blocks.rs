//! The ChunkServers that a Master hears, and the copies of blocks on them:
//! what is missing, bad, in the wrong rack or to be encoded, and the commands
//! that change it (meta/keeper.rs).
//!
//! All of it is a Master's own view, and lost when it stops. What lists the
//! copies is the metadata; `files` holds the page of it that is looked at.

use super::change::Changed;
use crate::dfs::{
    BlockInfo, ChunkServerCommand, EcEncodeReport, EcVerifyReport, FileMetadata, HeartbeatRequest,
    ReplicaReport,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use uuid::Uuid;

#[derive(Debug, Clone, Default)]
pub struct ChunkServerStatus {
    pub last_heartbeat: u64,
    pub used_space: u64,
    pub available_space: u64,
    pub chunk_count: u64,
    pub rack_id: String,
}

/// An ENCODE_EC command awaiting its report, then the report of its
/// VERIFY_EC: converting `block_id` of version `generation` of `path` into
/// the EC block `ec_block`, encoded by `encoder`.
#[derive(Debug, Clone)]
pub struct PendingEncode {
    pub path: String,
    pub generation: u64,
    pub block_id: String,
    pub ec_block: BlockInfo,
    pub encoder: String,
    /// Set when the encode is reported: the VERIFY_EC sent to a server other
    /// than the encoder.
    pub verify: Option<PendingVerify>,
    pub scheduled_at_ms: u64,
}

/// The VERIFY_EC of an encode: its command id and the server it was sent to.
#[derive(Debug, Clone)]
pub struct PendingVerify {
    pub command_id: String,
    pub verifier: String,
}

/// A block copy (REPLICATE or RECONSTRUCT_EC_SHARD) awaiting its report.
#[derive(Debug, Clone)]
pub struct PendingCopy {
    pub block_id: String,
    pub target: String,
    /// The server whose copy it replaces, or "".
    pub replaces: String,
    pub scheduled_at_ms: u64,
    /// The file, and the version of the block's locations that the copy is made for (formal/tla/CopyNames.tla).
    pub path: String,
    pub version: u64,
}

/// The most copies a Master keeps as suspects of readers' reports between
/// two passes of verify_suspects; reports past it are dropped.
pub const MAX_SUSPECT_COPIES: usize = 10_000;

/// No copy is moved to another rack while this many copies are under way.
const MAX_SPREAD_COPIES: usize = 1_000;

/// The most blocks one CHECK command names.
const CHECK_BLOCKS: usize = 10_000;

/// Milliseconds since the process started, for what only this process measures:
/// how long a ChunkServer was silent, or a copy is under way. The clock of the
/// machine may be set, and all servers would seem dead at once.
pub fn uptime_ms() -> u64 {
    static STARTED: std::sync::LazyLock<std::time::Instant> =
        std::sync::LazyLock::new(std::time::Instant::now);
    STARTED.elapsed().as_millis() as u64
}

/// A block never has two copies under way: only one counts for a version of its
/// locations (formal/tla/CopyNames.tla), so another one waits for it
/// (`waiting`).
#[derive(Debug, Default, Clone)]
pub struct Blocks {
    /// The files that are looked at now, by path.
    pub files: BTreeMap<String, FileMetadata>,
    /// The ChunkServers that are heard, by address.
    pub chunk_servers: HashMap<String, ChunkServerStatus>,
    /// Commands for the next heartbeat of each ChunkServer.
    pub pending_commands: HashMap<String, Vec<ChunkServerCommand>>,
    /// Servers with a bad copy, by block.
    pub bad_block_locations: HashMap<String, HashSet<String>>,
    /// Copies a reader reported failing verification, as (block id, server),
    /// waiting for verify_suspects to ask their server to check them. A reader
    /// is not trusted to mark a copy bad (at most MAX_SUSPECT_COPIES).
    pub suspect_copies: BTreeSet<(String, String)>,
    /// There is a reason to heal before the next time comes.
    pub heal_wanted: bool,
    /// The last incarnation each ChunkServer reported.
    pub incarnations: HashMap<String, String>,
    /// Servers to be asked for the copies listed on them (`audit_copies`):
    /// those that have started, or that this Master has not asked yet.
    pub audit_wanted: BTreeSet<String>,
    /// Copies that were scheduled and are not recorded yet, by command id.
    pub copies: HashMap<String, PendingCopy>,
    /// Blocks that need another copy after the one that is under way.
    pub waiting: HashSet<String>,
    /// Encodings that were scheduled and are not recorded yet, by command id.
    pub encodes: HashMap<String, PendingEncode>,
    /// Each block has to outlive the loss of any one rack, and so must not be
    /// brought into fewer racks for want of a word from a ChunkServer
    /// (`may_replace`).
    pub survive_rack_loss: bool,
    /// The racks of the ChunkServers that this Master has ever heard, also of
    /// those that it does not hear now.
    pub last_racks: HashMap<String, String>,
}

impl Blocks {
    /// Whether a copy of `block_id` is on its way to `server`.
    pub fn copy_target_blocked(&self, block_id: &str, server: &str) -> bool {
        self.copies
            .values()
            .any(|c| c.block_id == block_id && c.target == server)
    }

    /// Whether a scheduled copy of `block_id` goes to `server` or replaces the
    /// copy there. Such a server is left alone until that copy is over.
    pub fn copy_involves(&self, block_id: &str, server: &str) -> bool {
        self.copies
            .values()
            .any(|c| c.block_id == block_id && (c.target == server || c.replaces == server))
    }

    /// Whether the copy of `block` on `source` may be moved to `target`: no
    /// other copy is in the way, and the copies are in as many racks after it
    /// as before (formal/tla/RackSpread.tla).
    fn may_move(&self, block: &BlockInfo, source: &str, target: &str) -> bool {
        let after = block
            .locations
            .iter()
            .map(|l| if l == source { target } else { l.as_str() });
        // The rack of a dead server is not known, and its copy is healed first.
        block
            .locations
            .iter()
            .all(|l| self.chunk_servers.contains_key(l))
            && !self.copy_target_blocked(&block.block_id, target)
            && !self.copy_involves(&block.block_id, source)
            && self.racks(after).len()
                >= self.racks(block.locations.iter().map(String::as_str)).len()
    }

    /// The rack of `server`: a server without one, or not known, is a rack
    /// of its own.
    fn rack<'a>(&'a self, server: &'a str) -> &'a str {
        match self.chunk_servers.get(server) {
            Some(status) if !status.rack_id.is_empty() => &status.rack_id,
            _ => server,
        }
    }

    fn racks<'a>(&'a self, servers: impl Iterator<Item = &'a str>) -> HashSet<&'a str> {
        servers.map(|s| self.rack(s)).collect()
    }

    /// The best of `free` for a copy beside those on `held`: in a rack
    /// without a copy if there is one, then the one with the most space.
    fn best_target<'a>(&self, free: &[&'a String], held: &[String]) -> Option<&'a String> {
        let taken = self.racks(held.iter().map(String::as_str));
        free.iter().copied().max_by_key(|s| {
            let space = self.chunk_servers.get(*s).map_or(0, |c| c.available_space);
            (!taken.contains(self.rack(s)), space, std::cmp::Reverse(*s))
        })
    }

    /// Whether a new copy or shard on `target` may be listed in place of the
    /// one on `lost`, when the good ones on servers that are heard are on
    /// `held`, and `readable` of them are enough to read the block.
    ///
    /// The one on a server that is not heard may be there all the same, and is
    /// deleted once it is not listed. Only the loss of the rack of `target` can
    /// do more harm afterwards than before, so enough has to be left then
    /// (formal/tla/HealRacks.tla, formal/tla/HealShards.tla).
    fn may_replace(&self, lost: &str, target: &str, held: &[String], readable: usize) -> bool {
        if !self.survive_rack_loss || self.chunk_servers.contains_key(lost) {
            return true;
        }
        let rack = self.rack(target);
        held.iter().filter(|s| self.rack(s) != rack).count() >= readable
    }

    /// A copy for a block that has enough of them, but all that are heard and
    /// good in one rack, beside one that is not. (With all of them good, see
    /// `spread_move`.) The target, and the location that it replaces.
    fn copy_apart<'a>(
        &'a self,
        block: &'a BlockInfo,
        held: &[String],
    ) -> Option<(&'a String, &'a String)> {
        if !self.survive_rack_loss
            || self.pending_copy_count(&block.block_id) > 0
            || self.racks(held.iter().map(String::as_str)).len() != 1
        {
            return None;
        }
        let lost = |l: &&String| !held.contains(*l);
        let free: Vec<&String> = self
            .chunk_servers
            .keys()
            .filter(|s| !held.contains(s) && !self.copy_target_blocked(&block.block_id, s))
            .collect();
        let target = self.best_target(&free, held)?;
        if self.rack(target) == self.rack(&held[0]) {
            return None;
        }
        // On a server that has a bad copy, the new one is in its place.
        let in_place = block.locations.iter().find(|l| *l == target);
        let replaced = in_place.or_else(|| block.locations.iter().find(lost))?;
        Some((target, replaced))
    }

    /// A move that puts the copies of `block` in more racks, if they could be:
    /// they gather in one when the others are down as the block is written or
    /// healed. None while another copy of the block is under way.
    fn spread_move(&self, block: &BlockInfo) -> Option<(String, String)> {
        let locations = &block.locations;
        let racks = self.racks(locations.iter().map(String::as_str)).len();
        if racks >= locations.len() || self.pending_copy_count(&block.block_id) > 0 {
            return None;
        }
        // One of two copies in the same rack.
        let source = locations.iter().enumerate().find_map(|(i, l)| {
            locations[..i]
                .iter()
                .any(|other| self.rack(other) == self.rack(l))
                .then_some(l)
        })?;
        let free: Vec<&String> = self
            .chunk_servers
            .keys()
            .filter(|s| !locations.contains(s) && !self.copy_target_blocked(&block.block_id, s))
            .collect();
        let target = self.best_target(&free, locations)?;
        let taken = self.racks(locations.iter().map(String::as_str));
        (!taken.contains(self.rack(target))).then(|| (source.clone(), target.clone()))
    }

    /// The targets of the copies of `block_id` scheduled and not yet recorded.
    fn pending_targets(&self, block_id: &str) -> Vec<String> {
        self.copies
            .values()
            .filter(|c| c.block_id == block_id)
            .map(|c| c.target.clone())
            .collect()
    }

    /// Number of copies of `block_id` scheduled and not yet recorded.
    pub fn pending_copy_count(&self, block_id: &str) -> usize {
        self.copies
            .values()
            .filter(|c| c.block_id == block_id)
            .count()
    }

    /// Queues a REPLICATE or RECONSTRUCT_EC_SHARD command for `recipient`
    /// under a fresh command id, with the name for the next version of the
    /// block's locations, and remembers the copy until it is reported. Does
    /// nothing if one of the block is under way, but remembers that another is
    /// needed.
    pub fn schedule_copy(&mut self, recipient: &str, mut cmd: ChunkServerCommand) {
        if self.pending_copy_count(&cmd.block_id) > 0 {
            self.waiting.insert(cmd.block_id);
            return;
        }
        let mut blocks = self
            .files
            .values()
            .flat_map(|f| f.blocks.iter().map(move |b| (f, b)));
        let Some((file, block)) = blocks.find(|(_, b)| b.block_id == cmd.block_id) else {
            return;
        };
        let target = cmd.target_chunk_server_address.clone();
        let copy = PendingCopy {
            block_id: cmd.block_id.clone(),
            replaces: if block.locations.contains(&target) {
                target.clone() // in its place
            } else {
                cmd.replaces_location.clone()
            },
            target,
            scheduled_at_ms: uptime_ms(),
            path: file.path.clone(),
            version: block.locations_version,
        };
        cmd.command_id = Uuid::new_v4().to_string();
        cmd.copy_name = Some(copy.version + 1);
        self.copies.insert(cmd.command_id.clone(), copy);
        self.pending_commands
            .entry(recipient.to_string())
            .or_default()
            .push(cmd);
    }

    /// The pending copy that a report is about, which is pending no more. None
    /// for unknown, repeated or expired reports: their copy stays unlisted,
    /// which is safe.
    pub fn take_pending_copy(&mut self, report: &ReplicaReport) -> Option<PendingCopy> {
        let copy = self.copies.get(&report.command_id)?;
        if copy.block_id != report.block_id || copy.target != report.location {
            return None;
        }
        self.copies.remove(&report.command_id)
    }

    /// Takes in what a ChunkServer says of itself and of its copies. `now` is
    /// `uptime_ms`.
    pub fn observe_heartbeat(&mut self, req: &mut HeartbeatRequest, now: u64) {
        // Use rack_id from heartbeat if provided, otherwise preserve existing
        let rack_id = if !req.rack_id.is_empty() {
            std::mem::take(&mut req.rack_id)
        } else {
            self.chunk_servers
                .get(&req.chunk_server_address)
                .map(|s| s.rack_id.clone())
                .unwrap_or_default()
        };

        self.last_racks
            .insert(req.chunk_server_address.clone(), rack_id.clone());
        self.chunk_servers.insert(
            req.chunk_server_address.clone(),
            ChunkServerStatus {
                last_heartbeat: now,
                used_space: req.used_space,
                available_space: req.available_space,
                chunk_count: req.chunk_count,
                rack_id,
            },
        );

        // Process bad block reports from the ChunkServer's scrubber
        if !req.bad_blocks.is_empty() {
            tracing::warn!(
                "Heartbeat: {} bad block(s) reported by {}",
                req.bad_blocks.len(),
                req.chunk_server_address
            );
            self.mark_bad(&req.chunk_server_address, &req.bad_blocks);
        }
        self.mark_good(&req.chunk_server_address, &req.verified_blocks);
        self.observe_incarnation(&req.chunk_server_address, &req.incarnation);
        if !req.absent_blocks.is_empty() {
            tracing::warn!(
                "Heartbeat: {} does not hold {} block(s) listed on it",
                req.chunk_server_address,
                req.absent_blocks.len()
            );
            self.mark_bad(&req.chunk_server_address, &req.absent_blocks);
        }
    }

    /// Forgets the ChunkServers that have not sent a heartbeat for 15 seconds.
    /// Whether there were any. `now` is `uptime_ms`.
    pub fn drop_dead_servers(&mut self, now: u64) -> bool {
        let dead_servers: Vec<String> = self
            .chunk_servers
            .iter()
            .filter(|(_, status)| now.saturating_sub(status.last_heartbeat) > 15000)
            .map(|(addr, _)| addr.clone())
            .collect();
        for addr in &dead_servers {
            tracing::warn!("ChunkServer {} is dead (no heartbeat), removing...", addr);
            self.chunk_servers.remove(addr);
            self.pending_commands.remove(addr);
        }
        !dead_servers.is_empty()
    }

    /// Schedules moving one block of `files` from the fullest server to the
    /// emptiest, if they are far apart. Whether it did.
    pub fn balance_a_block(&mut self) -> bool {
        let servers: Vec<(String, u64)> = self
            .chunk_servers
            .iter()
            .map(|(addr, status)| (addr.clone(), status.available_space))
            .collect();

        if servers.len() < 2 {
            return false;
        }

        let mut sorted_servers = servers;
        sorted_servers.sort_by_key(|a| a.1); // Ascending available space (Least available first)

        let (most_full_addr, min_avail) = sorted_servers.first().unwrap();
        let (least_full_addr, max_avail) = sorted_servers.last().unwrap();

        // If difference is greater than 100MB (arbitrary threshold for demo)
        // In real world, use percentage or standard deviation
        if max_avail > min_avail && (max_avail - min_avail) > 100 * 1024 * 1024 {
            // Find a block on the most full server to move
            let mut block_to_move = None;
            'outer: for file in self.files.values() {
                for block in &file.blocks {
                    // EC shards are positional; they are not moved here.
                    if block.ec_data_shards == 0
                        && block.locations.contains(most_full_addr)
                        && !block.locations.contains(least_full_addr)
                        && self.may_move(block, most_full_addr, least_full_addr)
                    {
                        block_to_move = Some((block.block_id.clone(), block.blake3.clone()));
                        break 'outer;
                    }
                }
            }

            if let Some((block_id, blake3)) = block_to_move {
                // A move: the new copy replaces the source.
                let command = ChunkServerCommand {
                    r#type: 1, // REPLICATE
                    block_id: block_id.clone(),
                    target_chunk_server_address: least_full_addr.clone(),
                    replaces_location: most_full_addr.clone(),
                    blake3,
                    ..Default::default()
                };

                self.schedule_copy(most_full_addr, command);

                tracing::info!(
                    "Balancer: Scheduled replication of block {} from {} to {}",
                    block_id,
                    most_full_addr,
                    least_full_addr
                );
                return true;
            }
        }
        false
    }

    /// Forgets copies scheduled more than `ttl_ms` ago.
    pub fn expire_pending_copies(&mut self, now_ms: u64, ttl_ms: u64) {
        self.copies
            .retain(|_, c| now_ms.saturating_sub(c.scheduled_at_ms) <= ttl_ms);
    }

    /// Schedules converting the replicated block `block_id` of `path` into
    /// an EC(`data`, `parity`) block: a live server holding a copy encodes it
    /// and writes the shards, under a new block id, to `data + parity` live
    /// servers. The file's metadata does not change until the encode is
    /// verified (`Op::Encode`).
    pub fn schedule_ec_encode(
        &mut self,
        path: &str,
        block_id: &str,
        data: i32,
        parity: i32,
    ) -> Result<(), String> {
        let file = self
            .files
            .get(path)
            .ok_or_else(|| format!("{} does not exist", path))?;
        let block = file
            .blocks
            .iter()
            .find(|b| b.block_id == block_id)
            .ok_or_else(|| format!("{} has no block {}", path, block_id))?;
        if block.ec_data_shards > 0 {
            return Err(format!("block {} is already erasure coded", block_id));
        }
        if self.encodes.values().any(|e| e.block_id == block_id) {
            return Err(format!("block {} is already being encoded", block_id));
        }
        let source = block
            .locations
            .iter()
            .find(|l| self.chunk_servers.contains_key(*l))
            .ok_or_else(|| format!("no live server holds block {}", block_id))?
            .clone();
        let total = (data + parity) as usize;
        let mut targets: Vec<String> = self
            .chunk_servers
            .iter()
            .filter(|(_, s)| s.available_space > 0)
            .map(|(addr, _)| addr.clone())
            .collect();
        targets.sort();
        if targets.len() < total {
            return Err(format!(
                "EC({},{}) needs {} servers, {} are live",
                data,
                parity,
                total,
                targets.len()
            ));
        }
        targets.truncate(total);
        // It keeps the block's BLAKE3, which readers check the decoded data
        // against; its shards' BLAKE3 come with the encode report.
        let ec_block = BlockInfo {
            block_id: dfs_common::ids::new_block_id(),
            blake3: block.blake3.clone(),
            size: block.size,
            locations: targets.clone(),
            ec_data_shards: data,
            ec_parity_shards: parity,
            original_size: block.size,
            ..Default::default()
        };
        let cmd = ChunkServerCommand {
            r#type: 5, // ENCODE_EC
            block_id: block_id.to_string(),
            blake3: block.blake3.clone(),
            ec_data_shards: data,
            ec_parity_shards: parity,
            command_id: Uuid::new_v4().to_string(),
            ec_block_id: ec_block.block_id.clone(),
            ec_shard_targets: targets,
            ..Default::default()
        };
        self.encodes.insert(
            cmd.command_id.clone(),
            PendingEncode {
                path: path.to_string(),
                generation: file.generation,
                block_id: block_id.to_string(),
                ec_block,
                encoder: source.clone(),
                verify: None,
                scheduled_at_ms: uptime_ms(),
            },
        );
        self.pending_commands.entry(source).or_default().push(cmd);
        Ok(())
    }

    /// Takes the report of an encode's shards from its encoder: if it
    /// matches a pending encode not reported yet, gives the EC block its
    /// shards' BLAKE3 from the report and sends a VERIFY_EC of the shards to
    /// a live server other than the encoder (a shard holder if one is live).
    /// The encode stays pending until the verifier reports
    /// (`take_verified_encode`): the encoder is the party being checked, so
    /// nothing it reports is trusted to delete the source replicas. Unknown,
    /// repeated or expired reports, reports from another server, and reports
    /// without the BLAKE3 of every shard, are refused.
    pub fn encode_reported(
        &mut self,
        report: &EcEncodeReport,
        reporter: &str,
    ) -> Result<(), String> {
        let encode = match self.encodes.get(&report.command_id) {
            Some(e)
                if e.verify.is_none()
                    && e.encoder == reporter
                    && e.block_id == report.block_id
                    && e.ec_block.block_id == report.ec_block_id
                    && report.shard_blake3.len()
                        == (e.ec_block.ec_data_shards + e.ec_block.ec_parity_shards) as usize
                    && report
                        .shard_blake3
                        .iter()
                        .all(|h| h.len() == dfs_common::integrity::HASH_LEN) =>
            {
                e
            }
            _ => return Err("not a pending encode of this server".to_string()),
        };
        let mut others: Vec<&String> = self
            .chunk_servers
            .keys()
            .filter(|s| **s != encode.encoder)
            .collect();
        others.sort();
        let verifier = encode
            .ec_block
            .locations
            .iter()
            .find(|l| **l != encode.encoder && self.chunk_servers.contains_key(*l))
            .or(others.first().copied())
            .cloned();
        let Some(verifier) = verifier else {
            // No other server can check the shards: discard them.
            let encode = self
                .encodes
                .remove(&report.command_id)
                .expect("the pending encode");
            self.discard_shards(&encode);
            return Err("no live server other than the encoder to verify the shards".into());
        };
        let encode = self
            .encodes
            .get_mut(&report.command_id)
            .expect("the pending encode");
        encode.ec_block.shard_blake3 = report.shard_blake3.clone();
        let cmd = ChunkServerCommand {
            r#type: 7, // VERIFY_EC
            block_id: encode.ec_block.block_id.clone(),
            blake3: encode.ec_block.blake3.clone(),
            ec_data_shards: encode.ec_block.ec_data_shards,
            ec_parity_shards: encode.ec_block.ec_parity_shards,
            ec_shard_sources: encode.ec_block.locations.clone(),
            ec_shard_blake3: report.shard_blake3.clone(),
            original_block_size: encode.ec_block.original_size,
            command_id: Uuid::new_v4().to_string(),
            ..Default::default()
        };
        encode.verify = Some(PendingVerify {
            command_id: cmd.command_id.clone(),
            verifier: verifier.clone(),
        });
        self.pending_commands.entry(verifier).or_default().push(cmd);
        Ok(())
    }

    /// Takes the report of an encode's VERIFY_EC from its verifier, and
    /// consumes the encode. Returns it, to be recorded (`Op::Encode`),
    /// only if the shards were verified; otherwise logs an error, deletes
    /// the shards and keeps the replicated block, which the EC scanner
    /// encodes again later, and returns None. Unknown, repeated or expired
    /// reports, and reports from another server, are refused.
    pub fn take_verified_encode(
        &mut self,
        report: &EcVerifyReport,
        reporter: &str,
    ) -> Result<Option<PendingEncode>, String> {
        let command_id =
            self.encodes
                .iter()
                .find(|(_, e)| {
                    e.verify.as_ref().is_some_and(|v| {
                        v.command_id == report.command_id && v.verifier == reporter
                    }) && e.ec_block.block_id == report.ec_block_id
                })
                .map(|(id, _)| id.clone())
                .ok_or_else(|| "not a pending verification of this server".to_string())?;
        let encode = self
            .encodes
            .remove(&command_id)
            .expect("the pending encode");
        if report.verified {
            return Ok(Some(encode));
        }
        tracing::error!(
            "{} found that the shards of EC block {} do not decode to block {} of {} (encoded by {}): the shards are deleted and the replicas kept",
            reporter,
            encode.ec_block.block_id,
            encode.block_id,
            encode.path,
            encode.encoder
        );
        self.discard_shards(&encode);
        Ok(None)
    }

    /// Has the shards of an encoding deleted that was not proposed: no file can
    /// list them.
    fn discard_shards(&mut self, encode: &PendingEncode) {
        for server in &encode.ec_block.locations {
            if self.chunk_servers.contains_key(server) {
                self.delete_copy(server, &encode.ec_block.block_id, None);
            }
        }
    }

    /// Forgets encodes scheduled more than `ttl_ms` ago, and deletes the
    /// shards they may have written: a later report is ignored, so nothing
    /// will list them.
    pub fn expire_pending_encodes(&mut self, now_ms: u64, ttl_ms: u64) {
        let expired: Vec<PendingEncode> = self
            .encodes
            .values()
            .filter(|e| now_ms.saturating_sub(e.scheduled_at_ms) > ttl_ms)
            .cloned()
            .collect();
        self.encodes
            .retain(|_, e| now_ms.saturating_sub(e.scheduled_at_ms) <= ttl_ms);
        for encode in expired {
            self.discard_shards(&encode);
        }
    }

    /// Tells `server` to delete its copy of `block_id`: with a name, only the
    /// copy that has it.
    pub fn delete_copy(&mut self, server: &str, block_id: &str, name: Option<u64>) {
        self.pending_commands
            .entry(server.to_string())
            .or_default()
            .push(ChunkServerCommand {
                r#type: 2, // DELETE
                block_id: block_id.to_string(),
                copy_name: name,
                ..Default::default()
            });
    }

    /// Schedules moving the copy of `block_id` (a block of `path`) on `source`
    /// to `target`, as the balancer does.
    pub fn schedule_move(
        &mut self,
        path: &str,
        block_id: &str,
        source: &str,
        target: &str,
    ) -> Result<(), String> {
        let block = self
            .files
            .get(path)
            .and_then(|f| f.blocks.iter().find(|b| b.block_id == block_id))
            .ok_or_else(|| format!("{} has no block {}", path, block_id))?;
        if block.ec_data_shards > 0 {
            return Err("EC shards are positional and cannot be moved".to_string());
        }
        if !block.locations.iter().any(|l| l == source) {
            return Err(format!("{} does not hold block {}", source, block_id));
        }
        if block.locations.iter().any(|l| l == target) {
            return Err(format!("{} already holds block {}", target, block_id));
        }
        for server in [source, target] {
            if !self.chunk_servers.contains_key(server) {
                return Err(format!("{} is not a live ChunkServer", server));
            }
        }
        if !self.may_move(block, source, target) {
            return Err(format!(
                "a copy to {}, or a copy that involves {}, is still pending for block {}, a server that holds it is dead, or the move would put its copies in fewer racks",
                target, source, block_id
            ));
        }
        let blake3 = block.blake3.clone();
        self.schedule_copy(
            source,
            ChunkServerCommand {
                r#type: 1, // REPLICATE
                block_id: block_id.to_string(),
                target_chunk_server_address: target.to_string(),
                replaces_location: source.to_string(),
                blake3,
                ..Default::default()
            },
        );
        Ok(())
    }

    /// What became of a copy that was reported (`Change::Copied`). It was
    /// verified as it was made, whatever was known of an earlier one on that
    /// server. The one that it replaces is deleted, by its name.
    pub fn copied(&mut self, copy: &PendingCopy, changed: Changed) {
        if self.waiting.remove(&copy.block_id) {
            self.heal_wanted = true;
        }
        if changed == Changed::No {
            tracing::info!(
                "The copy of block {} on {} was made for old locations",
                copy.block_id,
                copy.target
            );
            return;
        }
        if let Some(bad) = self.bad_block_locations.get_mut(&copy.block_id) {
            bad.remove(&copy.target);
            bad.remove(&copy.replaces);
            if bad.is_empty() {
                self.bad_block_locations.remove(&copy.block_id);
            }
        }
        if let Changed::Replaced { server, name } = changed {
            tracing::info!(
                "Block {} moved to {}; deleting copy {} on {}",
                copy.block_id,
                copy.target,
                name,
                server
            );
            self.delete_copy(&server, &copy.block_id, Some(name));
        }
    }

    /// A reader reports that the copy of `block_id` on `location` failed
    /// verification. Any client may say so, so the report only makes the
    /// copy a suspect, once, while there are fewer than MAX_SUSPECT_COPIES:
    /// verify_suspects asks the server to check it. Costs no scan of the
    /// files. Returns whether the report was kept.
    pub fn suspect_copy(&mut self, block_id: &str, location: &str) -> bool {
        if !dfs_common::ids::is_block_id(block_id)
            || !self.chunk_servers.contains_key(location)
            || self.suspect_copies.len() >= MAX_SUSPECT_COPIES
            || self
                .bad_block_locations
                .get(block_id)
                .is_some_and(|bad| bad.contains(location))
        {
            return false;
        }
        self.suspect_copies
            .insert((block_id.to_string(), location.to_string()))
    }

    /// Sends a VERIFY, with the recorded BLAKE3, to the server of every
    /// suspect copy that is a listed copy of a published block, and forgets
    /// the suspects. The server checks its copy and reports it as a bad
    /// block if it fails, so only a server marks its own copy bad. One scan
    /// of the files for all suspects.
    pub fn verify_suspects(&mut self) {
        if self.suspect_copies.is_empty() {
            return;
        }
        let suspects: Vec<_> = std::mem::take(&mut self.suspect_copies)
            .into_iter()
            .collect();
        self.verify_copies(&suspects);
    }

    /// Sends a VERIFY for each of `copies` (block, server) that is listed. The
    /// server reports it as bad if it fails, and otherwise as verified.
    fn verify_copies(&mut self, copies: &[(String, String)]) {
        if copies.is_empty() {
            return;
        }
        let mut by_block: HashMap<&str, Vec<&str>> = HashMap::new();
        for (block_id, location) in copies {
            by_block.entry(block_id).or_default().push(location);
        }
        let mut commands = Vec::new();
        for file in self.files.values() {
            for block in &file.blocks {
                let Some(locations) = by_block.get(block.block_id.as_str()) else {
                    continue;
                };
                for location in locations {
                    let Some(index) = block.locations.iter().position(|l| l == location) else {
                        continue;
                    };
                    let expected = if block.ec_data_shards > 0 {
                        block.shard_blake3.get(index).cloned().unwrap_or_default()
                    } else {
                        block.blake3.clone()
                    };
                    commands.push((
                        location.to_string(),
                        ChunkServerCommand {
                            r#type: 6, // VERIFY
                            block_id: block.block_id.clone(),
                            blake3: expected,
                            ..Default::default()
                        },
                    ));
                }
            }
        }
        for (location, command) in commands {
            self.pending_commands
                .entry(location)
                .or_default()
                .push(command);
        }
    }

    /// A heartbeat of `server`: asks for an audit of it if it has started
    /// since the last one, maybe with another disk.
    pub fn observe_incarnation(&mut self, server: &str, incarnation: &str) {
        if self.incarnations.get(server).map(String::as_str) != Some(incarnation) {
            self.incarnations
                .insert(server.to_string(), incarnation.to_string());
            self.audit_wanted.insert(server.to_string());
        }
    }

    /// Asks the live servers of `audit_wanted` which of the copies listed on
    /// them they do not hold (formal/tla/BlockAudit.tla). Nothing else would
    /// find such a copy: a server's scrubber checks only what is there.
    /// One scan of the files for all servers.
    pub fn audit_copies(&mut self) {
        let wanted = std::mem::take(&mut self.audit_wanted);
        // Copies believed bad: the belief may be wrong or out of date, and a
        // block whose only good copy is marked could not be healed (Recheck).
        let marked: Vec<(String, String)> = self
            .bad_block_locations
            .iter()
            .flat_map(|(block, servers)| servers.iter().map(move |s| (block.clone(), s.clone())))
            .filter(|(_, server)| wanted.contains(server))
            .collect();
        self.verify_copies(&marked);
        let mut listed: BTreeMap<&str, Vec<String>> = wanted
            .iter()
            .filter(|s| self.chunk_servers.contains_key(*s))
            .map(|s| (s.as_str(), Vec::new()))
            .collect();
        if listed.is_empty() {
            return;
        }
        for block in self.files.values().flat_map(|f| &f.blocks) {
            for location in &block.locations {
                if let Some(blocks) = listed.get_mut(location.as_str()) {
                    blocks.push(block.block_id.clone());
                }
            }
        }
        for (server, blocks) in listed {
            let commands = blocks.chunks(CHECK_BLOCKS).map(|ids| ChunkServerCommand {
                r#type: 8, // CHECK
                check_block_ids: ids.to_vec(),
                ..Default::default()
            });
            self.pending_commands
                .entry(server.to_string())
                .or_default()
                .extend(commands);
        }
    }

    /// The copies of `block_ids` on `server` are corrupt or gone: they no
    /// longer count, and the keeper heals the blocks soon.
    pub fn mark_bad(&mut self, server: &str, block_ids: &[String]) {
        for block_id in block_ids {
            self.bad_block_locations
                .entry(block_id.clone())
                .or_default()
                .insert(server.to_string());
        }
        self.heal_wanted |= !block_ids.is_empty();
    }

    /// `server` verified its copies of `block_ids` against the recorded
    /// BLAKE3: they count again if they were believed bad.
    pub fn mark_good(&mut self, server: &str, block_ids: &[String]) {
        for block_id in block_ids {
            if let Some(bad) = self.bad_block_locations.get_mut(block_id) {
                bad.remove(server);
                if bad.is_empty() {
                    self.bad_block_locations.remove(block_id);
                }
            }
        }
        self.heal_wanted |= !block_ids.is_empty();
    }
}

/// Select up to `n` chunk servers for replica placement, maximizing rack diversity.
///
/// Algorithm:
/// 1. Sort all candidates by available_space descending (best-first).
/// 2. Round-robin through racks: in each round, pick the best remaining server
///    from each rack that hasn't contributed yet in this round.
/// 3. Stop when `n` servers are selected or candidates exhausted.
///
/// Empty rack_id strings are each treated as a unique rack (address-keyed).
pub(crate) fn select_servers_rack_aware(
    servers: &[(String, ChunkServerStatus)],
    n: usize,
) -> Vec<String> {
    if n == 0 || servers.is_empty() {
        return vec![];
    }

    // Sort candidates by available_space descending
    let mut candidates: Vec<&(String, ChunkServerStatus)> = servers.iter().collect();
    candidates.sort_by_key(|b| std::cmp::Reverse(b.1.available_space));

    // Group by rack. Empty rack_id → use address as key to avoid grouping them.
    let mut rack_buckets: HashMap<String, Vec<&(String, ChunkServerStatus)>> = HashMap::new();
    for s in &candidates {
        let rack_key = if s.1.rack_id.is_empty() {
            format!("__addr__{}", s.0)
        } else {
            s.1.rack_id.clone()
        };
        rack_buckets.entry(rack_key).or_default().push(s);
    }

    // Collect racks ordered by their best (first) server's available_space.
    // Tie-breaking between racks with equal best-server space is non-deterministic
    // (HashMap iteration order), but this is benign — all racks still participate
    // in the round-robin and any server from a tied rack is equally valid.
    let racks: Vec<Vec<&(String, ChunkServerStatus)>> = {
        let mut r: Vec<Vec<&(String, ChunkServerStatus)>> = rack_buckets.into_values().collect();
        // Sort racks by best server descending
        r.sort_by_key(|a| std::cmp::Reverse(a[0].1.available_space));
        r
    };

    let mut selected: Vec<String> = Vec::with_capacity(n);
    let mut rack_positions: Vec<usize> = vec![0; racks.len()];

    // Round-robin: each round picks one server per rack
    'outer: loop {
        let mut picked_this_round = false;
        for (rack_idx, rack) in racks.iter().enumerate() {
            if selected.len() >= n {
                break 'outer;
            }
            let pos = rack_positions[rack_idx];
            if pos < rack.len() {
                selected.push(rack[pos].0.clone());
                rack_positions[rack_idx] += 1;
                picked_this_round = true;
            }
        }
        if !picked_this_round {
            break; // All candidates exhausted
        }
    }

    selected
}

/// Schedules copies of the blocks of `files` with fewer good ones than they should have.
/// Considers both dead chunk servers and known-bad block locations.
pub(crate) fn heal_under_replicated_blocks(state: &mut Blocks) {
    const REPLICATION_FACTOR: usize = 3;

    let live_servers: Vec<String> = state.chunk_servers.keys().cloned().collect();
    if live_servers.is_empty() {
        return;
    }

    // (recipient, command), scheduled after the scan.
    let mut copies: Vec<(String, ChunkServerCommand)> = Vec::new();
    for file in state.files.values() {
        for block in &file.blocks {
            if block.ec_data_shards > 0 {
                // ── EC block: detect missing shards and issue RECONSTRUCT_EC_SHARD ──
                // Reconstructions already scheduled must report first.
                if state.pending_copy_count(&block.block_id) > 0 {
                    continue;
                }
                let k = block.ec_data_shards as usize;
                // A shard on a dead server, or one that failed verification.
                let bad_on = state
                    .bad_block_locations
                    .get(&block.block_id)
                    .cloned()
                    .unwrap_or_default();
                let usable =
                    |loc: &String| state.chunk_servers.contains_key(loc) && !bad_on.contains(loc);

                let total = (block.ec_data_shards + block.ec_parity_shards) as usize;
                if block.locations.len() != total {
                    tracing::error!(
                        "EC block {} has {} locations but EC({},{}) expects {}; skipping heal",
                        block.block_id,
                        block.locations.len(),
                        block.ec_data_shards,
                        block.ec_parity_shards,
                        total
                    );
                    continue; // skip this block
                }

                // Count usable shards
                let live_count = block.locations.iter().filter(|loc| usable(loc)).count();

                // For each shard position, check if its shard is usable
                for (shard_idx, loc) in block.locations.iter().enumerate() {
                    if usable(loc) {
                        // Shard is on a live server — nothing to do for this shard
                        continue;
                    }

                    // Shard is missing
                    if live_count < k {
                        tracing::error!(
                            "EC block {} is unrecoverable: only {}/{} shards available (need {} to recover)",
                            block.block_id,
                            live_count,
                            block.ec_data_shards + block.ec_parity_shards,
                            k
                        );
                        // Can't recover any shard; skip all remaining shards too
                        break;
                    }

                    // A server without a shard of this block, in a rack with few
                    // of them. With none left, the one whose shard is corrupt or
                    // gone gets it again.
                    let taken = |s: &String| {
                        state.copy_target_blocked(&block.block_id, s)
                            || copies.iter().any(|(_, c)| {
                                c.block_id == block.block_id && c.target_chunk_server_address == *s
                            })
                    };
                    let free: Vec<&String> = live_servers
                        .iter()
                        .filter(|s| !block.locations.contains(s) && !taken(s))
                        .collect();
                    let mut held: Vec<String> = block
                        .locations
                        .iter()
                        .filter(|l| usable(l))
                        .cloned()
                        .collect();
                    let coming = copies.iter().filter(|(_, c)| c.block_id == block.block_id);
                    held.extend(coming.map(|(_, c)| c.target_chunk_server_address.clone()));
                    // The shards that are coming may not arrive. In the rack of
                    // the old one a new one does no harm.
                    let there = &held[..live_count];
                    let free: Vec<&String> = free
                        .into_iter()
                        .filter(|s| {
                            let same = state.last_racks.get(loc);
                            same.is_some_and(|r| r == state.rack(s))
                                || state.may_replace(loc, s, there, k)
                        })
                        .collect();
                    let in_place = state.chunk_servers.contains_key(loc) && !taken(loc);
                    let target = state.best_target(&free, &held).or(in_place.then_some(loc));
                    let target = match target {
                        Some(t) => t.clone(),
                        None => {
                            tracing::warn!(
                                "EC heal: no CS that may hold reconstructed shard {} of block {} now; \
                                 cluster may need more nodes, or more racks",
                                shard_idx,
                                block.block_id
                            );
                            continue;
                        }
                    };

                    // Build sources list: usable address or empty string
                    let sources: Vec<String> = block
                        .locations
                        .iter()
                        .map(|l| if usable(l) { l.clone() } else { String::new() })
                        .collect();

                    copies.push((
                        target.clone(),
                        ChunkServerCommand {
                            r#type: 3, // RECONSTRUCT_EC_SHARD
                            block_id: block.block_id.clone(),
                            target_chunk_server_address: target.clone(),
                            shard_index: shard_idx as i32,
                            ec_data_shards: block.ec_data_shards,
                            ec_parity_shards: block.ec_parity_shards,
                            ec_shard_sources: sources,
                            blake3: block.blake3.clone(),
                            ec_shard_blake3: block.shard_blake3.clone(),
                            original_block_size: block.original_size,
                            // The reconstructed shard takes the dead host's position.
                            replaces_location: loc.clone(),
                            command_id: String::new(), // set by schedule_copy
                            ..Default::default()
                        },
                    ));
                    tracing::info!(
                        "Healer: scheduled EC reconstruction of shard {} of block {} to {}",
                        shard_idx,
                        block.block_id,
                        target
                    );
                }
            } else {
                // ── Replicated block ──
                let bad_on = state
                    .bad_block_locations
                    .get(&block.block_id)
                    .cloned()
                    .unwrap_or_default();

                let live_locs: Vec<String> = block
                    .locations
                    .iter()
                    .filter(|loc| state.chunk_servers.contains_key(*loc) && !bad_on.contains(*loc))
                    .cloned()
                    .collect();

                // Copies already scheduled count as replicas on their way.
                let needed = REPLICATION_FACTOR
                    .saturating_sub(live_locs.len() + state.pending_copy_count(&block.block_id));
                if needed == 0 {
                    // Whole; but not if one loss could take all of it.
                    // Behind every repair, and some at a time.
                    if state.copies.len() + copies.len() >= MAX_SPREAD_COPIES {
                        continue;
                    }
                    if live_locs.len() < block.locations.len() {
                        if let Some((target, lost)) = state.copy_apart(block, &live_locs) {
                            tracing::info!(
                                "Healer: copying block {} to {}, in another rack, in place of {}",
                                block.block_id,
                                target,
                                lost
                            );
                            copies.push((
                                live_locs[0].clone(),
                                ChunkServerCommand {
                                    r#type: 1, // REPLICATE
                                    block_id: block.block_id.clone(),
                                    target_chunk_server_address: target.clone(),
                                    replaces_location: lost.clone(),
                                    blake3: block.blake3.clone(),
                                    ..Default::default()
                                },
                            ));
                        }
                    } else {
                        if let Some((source, target)) = state.spread_move(block) {
                            tracing::info!(
                                "Healer: moving a copy of block {} from {} to {}, in another rack",
                                block.block_id,
                                source,
                                target
                            );
                            copies.push((
                                source.clone(),
                                ChunkServerCommand {
                                    r#type: 1, // REPLICATE
                                    block_id: block.block_id.clone(),
                                    target_chunk_server_address: target,
                                    replaces_location: source,
                                    blake3: block.blake3.clone(),
                                    ..Default::default()
                                },
                            ));
                        }
                    }
                    continue;
                }

                if live_locs.is_empty() {
                    tracing::error!(
                        "Healer: block {} has NO live replicas — data may be lost",
                        block.block_id
                    );
                    continue;
                }

                let source = &live_locs[0];
                let free = |s: &&String| !state.copy_target_blocked(&block.block_id, s);
                let involved = |s: &String| state.copy_involves(&block.block_id, s);
                // Each in a rack without a copy, while there is one.
                let mut unlisted: Vec<&String> = live_servers
                    .iter()
                    .filter(|s| !block.locations.contains(s))
                    .filter(free)
                    .collect();
                let mut held = live_locs.clone();
                held.extend(state.pending_targets(&block.block_id));
                let mut chosen = Vec::new();
                while chosen.len() < needed {
                    let Some(target) = state.best_target(&unlisted, &held) else {
                        break;
                    };
                    unlisted.retain(|s| *s != target);
                    held.push(target.clone());
                    chosen.push(target);
                }
                let targets: Vec<String> = chosen
                    .into_iter()
                    // With no other server left, one whose copy is corrupt or
                    // gone gets a new one in its place.
                    .chain(
                        block
                            .locations
                            .iter()
                            .filter(|s| state.chunk_servers.contains_key(*s) && bad_on.contains(*s))
                            .filter(|s| !involved(s))
                            .filter(free),
                    )
                    .take(needed)
                    .cloned()
                    .collect();

                // Replicas a new copy should replace (dead server or corrupt copy).
                let mut lost_locs: Vec<&String> = block
                    .locations
                    .iter()
                    .filter(|l| !live_locs.contains(*l) && !targets.contains(*l) && !involved(l))
                    .collect();

                for target in &targets {
                    // Listed beside the others if it may replace none: the other
                    // new copies do not count, as they may not arrive.
                    let replaced = if block.locations.contains(target) {
                        None // in its place
                    } else {
                        lost_locs
                            .iter()
                            .position(|l| state.may_replace(l, target, &live_locs, 1))
                            .map(|i| lost_locs.remove(i).clone())
                    };
                    copies.push((
                        source.clone(),
                        ChunkServerCommand {
                            r#type: 1, // REPLICATE
                            block_id: block.block_id.clone(),
                            target_chunk_server_address: target.clone(),
                            shard_index: -1,
                            ec_data_shards: 0,
                            ec_parity_shards: 0,
                            ec_shard_sources: vec![],
                            original_block_size: 0,
                            replaces_location: replaced.unwrap_or_default(),
                            blake3: block.blake3.clone(),
                            command_id: String::new(), // set by schedule_copy
                            ..Default::default()
                        },
                    ));
                    tracing::info!(
                        "Healer: scheduled replication of block {} from {} to {}",
                        block.block_id,
                        source,
                        target
                    );
                }
            }
        }
    }
    for (recipient, cmd) in copies {
        state.schedule_copy(&recipient, cmd);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_heal_under_replicated_blocks_schedules_replication() {
        let mut state = Blocks::default();
        let now = 9_999_999_999_999u64;
        for addr in ["cs1:50055", "cs2:50056", "cs3:50057"] {
            state.chunk_servers.insert(
                addr.to_string(),
                ChunkServerStatus {
                    last_heartbeat: now,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 1,
                    rack_id: String::new(),
                },
            );
        }
        state.files.insert(
            "/test/file".to_string(),
            FileMetadata {
                path: "/test/file".to_string(),
                size: 100,
                blocks: vec![BlockInfo {
                    block_id: "block-1".to_string(),
                    size: 100,
                    locations: vec!["cs1:50055".to_string()],
                    blake3: vec![],
                    shard_blake3: vec![],
                    ec_data_shards: 0,
                    ec_parity_shards: 0,
                    original_size: 0,
                    ..Default::default()
                }],
                etag_md5: String::new(),
                created_at_ms: 0,
                ec_data_shards: 0,
                ec_parity_shards: 0,
                last_access_ms: 0,
                access_count: 0,
                moved_to_cold_at_ms: 0,
                generation: 0,
                attributes: Default::default(),
                sealed: false,
                writer_id: String::new(),
            },
        );
        heal_under_replicated_blocks(&mut state);
        let cmds = state
            .pending_commands
            .get("cs1:50055")
            .expect("commands expected");
        // Two copies are missing: one at a time.
        assert_eq!(cmds.len(), 1);
        assert!(["cs2:50056", "cs3:50057"].contains(&cmds[0].target_chunk_server_address.as_str()));
        assert_eq!(cmds[0].copy_name, Some(1));
        // No replica is lost, so the new copy is an addition.
        assert!(cmds[0].replaces_location.is_empty());
        assert!(state.waiting.contains("block-1"));
    }

    fn state_with_block(locations: &[&str], ec: bool) -> Blocks {
        let mut state = Blocks::default();
        state.files.insert(
            "/f".to_string(),
            FileMetadata {
                path: "/f".to_string(),
                blocks: vec![BlockInfo {
                    block_id: "b".to_string(),
                    locations: locations.iter().map(|l| l.to_string()).collect(),
                    ec_data_shards: if ec { 2 } else { 0 },
                    ec_parity_shards: if ec { 1 } else { 0 },
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        state
    }

    #[test]
    fn test_heal_replaces_dead_replica_location() {
        let mut state = Blocks::default();
        for addr in ["cs1:1", "cs2:1", "cs4:1"] {
            state.chunk_servers.insert(
                addr.to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    available_space: 1_000_000,
                    ..Default::default()
                },
            );
        }
        state.files.insert(
            "/f".to_string(),
            FileMetadata {
                path: "/f".to_string(),
                blocks: vec![BlockInfo {
                    block_id: "b".to_string(),
                    // cs3 is dead: its copy must be replaced, not kept forever.
                    locations: vec!["cs1:1".into(), "cs2:1".into(), "cs3:1".into()],
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        heal_under_replicated_blocks(&mut state);
        let cmds: Vec<_> = state.pending_commands.values().flatten().collect();
        assert_eq!(cmds.len(), 1, "{:?}", cmds);
        assert_eq!(cmds[0].target_chunk_server_address, "cs4:1");
        assert_eq!(cmds[0].replaces_location, "cs3:1");
    }

    fn live(state: &mut Blocks, addrs: &[&str]) {
        for addr in addrs {
            state.chunk_servers.insert(
                addr.to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    available_space: 1_000_000,
                    ..Default::default()
                },
            );
        }
    }

    fn commands_for<'a>(state: &'a Blocks, addr: &str) -> Vec<&'a ChunkServerCommand> {
        state
            .pending_commands
            .get(addr)
            .map(|c| c.iter().collect())
            .unwrap_or_default()
    }

    #[test]
    fn test_schedule_move_validates_and_tracks_the_copy() {
        let mut state = state_with_block(&["a", "b", "c"], false);
        live(&mut state, &["a", "b", "c", "d"]);
        assert!(state.schedule_move("/nope", "b", "a", "d").is_err());
        assert!(
            state.schedule_move("/f", "b", "x", "d").is_err(),
            "source not listed"
        );
        assert!(
            state.schedule_move("/f", "b", "a", "b").is_err(),
            "target listed"
        );
        assert!(
            state.schedule_move("/f", "b", "a", "e").is_err(),
            "target not live"
        );
        assert!(state.schedule_move("/f", "b", "a", "d").is_ok());
        let cmd = commands_for(&state, "a")[0].clone();
        assert_eq!(
            (
                cmd.r#type,
                cmd.target_chunk_server_address.as_str(),
                cmd.replaces_location.as_str()
            ),
            (1, "d", "a")
        );
        assert!(
            state.schedule_move("/f", "b", "b", "d").is_err(),
            "copy to d pending"
        );

        let mut ec = state_with_block(&["a", "b", "c"], true);
        live(&mut ec, &["a", "b", "c", "d"]);
        assert!(
            ec.schedule_move("/f", "b", "a", "d").is_err(),
            "EC shards stay put"
        );
    }

    #[test]
    fn test_heal_counts_pending_copies_and_expires_them() {
        let mut state = state_with_block(&["cs1:1", "cs2:1", "cs3:1"], false);
        live(&mut state, &["cs1:1", "cs2:1", "cs4:1", "cs5:1"]);
        heal_under_replicated_blocks(&mut state);
        heal_under_replicated_blocks(&mut state);
        let copies: Vec<_> = state.pending_commands.values().flatten().collect();
        assert_eq!(copies.len(), 1, "the second run waits for the first copy");

        // An expired copy is forgotten and its late report rejected.
        let id = copies[0].command_id.clone();
        let target = copies[0].target_chunk_server_address.clone();
        state.expire_pending_copies(u64::MAX, 1);
        let late = ReplicaReport {
            block_id: "b".into(),
            location: target,
            command_id: id,
            ..Default::default()
        };
        assert!(state.take_pending_copy(&late).is_none());
        heal_under_replicated_blocks(&mut state);
        assert_eq!(state.pending_commands.values().flatten().count(), 2);
    }

    #[test]
    fn test_heal_skips_fully_replicated_blocks() {
        let mut state = Blocks::default();
        let now = 9_999_999_999_999u64;
        for addr in ["cs1:50055", "cs2:50056", "cs3:50057"] {
            state.chunk_servers.insert(
                addr.to_string(),
                ChunkServerStatus {
                    last_heartbeat: now,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 1,
                    rack_id: String::new(),
                },
            );
        }
        state.files.insert(
            "/test/full".to_string(),
            FileMetadata {
                path: "/test/full".to_string(),
                size: 100,
                blocks: vec![BlockInfo {
                    block_id: "block-full".to_string(),
                    size: 100,
                    locations: vec![
                        "cs1:50055".to_string(),
                        "cs2:50056".to_string(),
                        "cs3:50057".to_string(),
                    ],
                    blake3: vec![],
                    shard_blake3: vec![],
                    ec_data_shards: 0,
                    ec_parity_shards: 0,
                    original_size: 0,
                    ..Default::default()
                }],
                etag_md5: String::new(),
                created_at_ms: 0,
                ec_data_shards: 0,
                ec_parity_shards: 0,
                last_access_ms: 0,
                access_count: 0,
                moved_to_cold_at_ms: 0,
                generation: 0,
                attributes: Default::default(),
                sealed: false,
                writer_id: String::new(),
            },
        );
        heal_under_replicated_blocks(&mut state);
        assert!(state.pending_commands.is_empty());
    }

    #[test]
    fn test_heal_treats_bad_block_location_as_missing() {
        let mut state = Blocks::default();
        let now = 9_999_999_999_999u64;
        for addr in ["cs1:50055", "cs2:50056", "cs3:50057"] {
            state.chunk_servers.insert(
                addr.to_string(),
                ChunkServerStatus {
                    last_heartbeat: now,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 1,
                    rack_id: String::new(),
                },
            );
        }
        state.files.insert(
            "/test/bad".to_string(),
            FileMetadata {
                path: "/test/bad".to_string(),
                size: 100,
                blocks: vec![BlockInfo {
                    block_id: "block-bad".to_string(),
                    size: 100,
                    locations: vec![
                        "cs1:50055".to_string(),
                        "cs2:50056".to_string(),
                        "cs3:50057".to_string(),
                    ],
                    blake3: vec![],
                    shard_blake3: vec![],
                    ec_data_shards: 0,
                    ec_parity_shards: 0,
                    original_size: 0,
                    ..Default::default()
                }],
                etag_md5: String::new(),
                created_at_ms: 0,
                ec_data_shards: 0,
                ec_parity_shards: 0,
                last_access_ms: 0,
                access_count: 0,
                moved_to_cold_at_ms: 0,
                generation: 0,
                attributes: Default::default(),
                sealed: false,
                writer_id: String::new(),
            },
        );
        state
            .bad_block_locations
            .entry("block-bad".to_string())
            .or_default()
            .insert("cs2:50056".to_string());
        // Two good copies, and no server that does not hold the block: the bad
        // copy is made again where it is, and replaces nothing.
        heal_under_replicated_blocks(&mut state);
        let commands: Vec<_> = state.pending_commands.iter().collect();
        assert_eq!(commands.len(), 1);
        let (source, copies) = commands[0];
        assert_ne!(source, "cs2:50056", "copied from the bad copy");
        assert_eq!(copies.len(), 1);
        assert_eq!(copies[0].target_chunk_server_address, "cs2:50056");
        assert_eq!(copies[0].replaces_location, "");
        // Once is enough while it is under way.
        heal_under_replicated_blocks(&mut state);
        assert_eq!(state.pending_copy_count("block-bad"), 1);
    }

    /// A reader's report of a copy failing verification only makes it a
    /// suspect: the Master asks its server to VERIFY it against the recorded
    /// BLAKE3 (an EC shard against its shard's), with no scan per report,
    /// and drops repeats. Once the server reports the copy bad, the healer
    /// copies the block from a good replica (REPLICATE with the recorded
    /// BLAKE3), or reconstructs a bad EC shard from the others (with every
    /// shard's recorded BLAKE3).
    #[test]
    fn a_reported_bad_copy_is_healed_with_the_recorded_hashes() {
        const REP: &str = "00000000-0000-4000-8000-000000000001";
        const EC: &str = "00000000-0000-4000-8000-000000000002";
        const NOPE: &str = "00000000-0000-4000-8000-000000000003";
        let mut state = Blocks::default();
        let servers: Vec<String> = (1..=5).map(|i| format!("cs{}:5005{}", i, i)).collect();
        for addr in &servers {
            state.chunk_servers.insert(
                addr.clone(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 1,
                    rack_id: String::new(),
                },
            );
        }
        let shard_blake3: Vec<Vec<u8>> = (0..3u8).map(|i| vec![i; 32]).collect();
        state.files.insert(
            "/f".to_string(),
            FileMetadata {
                path: "/f".to_string(),
                blocks: vec![
                    BlockInfo {
                        block_id: REP.to_string(),
                        locations: servers[..3].to_vec(),
                        blake3: vec![9; 32],
                        ..Default::default()
                    },
                    BlockInfo {
                        block_id: EC.to_string(),
                        locations: servers[..3].to_vec(),
                        ec_data_shards: 2,
                        ec_parity_shards: 1,
                        blake3: vec![8; 32],
                        shard_blake3: shard_blake3.clone(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        );
        let verifies = |state: &mut Blocks| {
            state.verify_suspects();
            let mut verifies: Vec<(String, ChunkServerCommand)> = state
                .pending_commands
                .drain()
                .flat_map(|(server, commands)| {
                    commands.into_iter().map(move |c| (server.clone(), c))
                })
                .collect();
            verifies.sort_by(|a, b| a.0.cmp(&b.0));
            verifies
        };
        assert!(!state.suspect_copy("../x", &servers[0]), "not a block id");
        assert!(!state.suspect_copy(REP, "cs9:1"), "not a ChunkServer");
        assert!(state.suspect_copy(REP, &servers[4]));
        assert!(state.suspect_copy(NOPE, &servers[0]));
        assert!(state.suspect_copy(REP, &servers[1]));
        assert!(!state.suspect_copy(REP, &servers[1]), "a repeat is dropped");
        assert!(state.suspect_copy(EC, &servers[2]));
        let sent = verifies(&mut state);
        assert_eq!(sent.len(), 2, "only listed copies are verified: {:?}", sent);
        assert_eq!(sent[0].0, servers[1]);
        assert_eq!(sent[0].1.r#type, 6);
        assert_eq!(sent[0].1.block_id, REP);
        assert_eq!(sent[0].1.blake3, vec![9; 32]);
        assert_eq!(sent[1].0, servers[2]);
        assert_eq!((sent[1].1.r#type, sent[1].1.block_id.as_str()), (6, EC));
        assert_eq!(sent[1].1.blake3, shard_blake3[2], "the shard's own hash");
        assert!(state.suspect_copies.is_empty());
        assert!(
            state.bad_block_locations.is_empty(),
            "a reader does not mark a copy bad"
        );
        assert!(verifies(&mut state).is_empty());
        for i in 0..MAX_SUSPECT_COPIES {
            state
                .suspect_copies
                .insert((format!("{:036}", i), String::new()));
        }
        assert!(!state.suspect_copy(REP, &servers[1]), "past the cap");
        state.suspect_copies.clear();

        // The servers verified and reported both copies bad (heartbeat).
        for (block, server) in [(REP, &servers[1]), (EC, &servers[2])] {
            state
                .bad_block_locations
                .entry(block.to_string())
                .or_default()
                .insert(server.clone());
        }
        heal_under_replicated_blocks(&mut state);
        let commands: Vec<&ChunkServerCommand> =
            state.pending_commands.values().flatten().collect();
        let replicate = commands.iter().find(|c| c.block_id == REP).unwrap();
        assert_eq!(replicate.r#type, 1);
        assert_eq!(replicate.blake3, vec![9; 32]);
        assert_eq!(replicate.replaces_location, servers[1]);
        let reconstruct = commands.iter().find(|c| c.block_id == EC).unwrap();
        assert_eq!(reconstruct.r#type, 3);
        assert_eq!(reconstruct.shard_index, 2);
        assert_eq!(reconstruct.ec_shard_blake3, shard_blake3);
        assert_eq!(reconstruct.blake3, vec![8; 32], "the data's hash");
        assert_eq!(
            reconstruct.ec_shard_sources[2], "",
            "the bad shard is not a source"
        );
        assert_eq!(reconstruct.replaces_location, servers[2]);
    }

    #[test]
    fn test_rack_aware_selection_spreads_across_racks() {
        // 3 servers on 3 different racks — should pick one per rack
        let servers = vec![
            (
                "cs1:50051".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: "rack-a".to_string(),
                },
            ),
            (
                "cs2:50052".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 900_000,
                    chunk_count: 0,
                    rack_id: "rack-b".to_string(),
                },
            ),
            (
                "cs3:50053".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 800_000,
                    chunk_count: 0,
                    rack_id: "rack-c".to_string(),
                },
            ),
        ];
        let selected = select_servers_rack_aware(&servers, 3);
        assert_eq!(selected.len(), 3);
        // All 3 racks represented
        let racks: std::collections::HashSet<String> = selected
            .iter()
            .map(|addr| {
                servers
                    .iter()
                    .find(|(a, _)| a == addr)
                    .unwrap()
                    .1
                    .rack_id
                    .clone()
            })
            .collect();
        assert_eq!(racks.len(), 3, "All 3 racks should be represented");
    }

    #[test]
    fn test_rack_aware_selection_fallback_to_same_rack() {
        // 3 servers on only 2 racks — need 3 replicas, must pick 2 from one rack
        let servers = vec![
            (
                "cs1:50051".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: "rack-a".to_string(),
                },
            ),
            (
                "cs2:50052".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 900_000,
                    chunk_count: 0,
                    rack_id: "rack-a".to_string(),
                },
            ),
            (
                "cs3:50053".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 800_000,
                    chunk_count: 0,
                    rack_id: "rack-b".to_string(),
                },
            ),
        ];
        let selected = select_servers_rack_aware(&servers, 3);
        assert_eq!(selected.len(), 3);
        // All 3 servers picked (no duplicates)
        let unique: std::collections::HashSet<&String> = selected.iter().collect();
        assert_eq!(unique.len(), 3);
    }

    #[test]
    fn test_rack_aware_selection_empty_rack_id_treated_as_distinct() {
        // Servers with empty rack_id should each be treated as their own rack
        let servers = vec![
            (
                "cs1:50051".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: "".to_string(),
                },
            ),
            (
                "cs2:50052".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 900_000,
                    chunk_count: 0,
                    rack_id: "".to_string(),
                },
            ),
        ];
        let selected = select_servers_rack_aware(&servers, 2);
        assert_eq!(selected.len(), 2);
    }

    #[test]
    fn test_rack_aware_selection_fewer_servers_than_replicas() {
        // Only 2 servers but want 3 replicas — return all 2
        let servers = vec![
            (
                "cs1:50051".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: "rack-a".to_string(),
                },
            ),
            (
                "cs2:50052".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 900_000,
                    chunk_count: 0,
                    rack_id: "rack-b".to_string(),
                },
            ),
        ];
        let selected = select_servers_rack_aware(&servers, 3);
        assert_eq!(selected.len(), 2);
    }

    #[test]
    fn test_heal_ec_block_issues_reconstruct_command() {
        let mut state = Blocks::default();

        // 7 CSes registered: cs0, cs1, cs3, cs4, cs5 are live; cs2 is dead (not registered);
        // cs6 is a spare node not holding any shard of the block, so it can serve as the
        // reconstruction target (required by the no-fallback target selection policy).
        for i in [0usize, 1, 3, 4, 5, 6] {
            state.chunk_servers.insert(
                format!("cs{}:50052", i),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: String::new(),
                },
            );
        }

        // EC(4,2) file with one block; shard 2 was on the now-dead cs2
        state.files.insert(
            "/ec-file".to_string(),
            FileMetadata {
                path: "/ec-file".to_string(),
                size: 100,
                blocks: vec![BlockInfo {
                    block_id: "blk-1".to_string(),
                    size: 100,
                    locations: vec![
                        "cs0:50052".to_string(),
                        "cs1:50052".to_string(),
                        "cs2:50052".to_string(), // dead
                        "cs3:50052".to_string(),
                        "cs4:50052".to_string(),
                        "cs5:50052".to_string(),
                    ],
                    blake3: vec![],
                    shard_blake3: vec![],
                    ec_data_shards: 4,
                    ec_parity_shards: 2,
                    original_size: 100,
                    ..Default::default()
                }],
                etag_md5: "".to_string(),
                created_at_ms: 0,
                ec_data_shards: 4,
                ec_parity_shards: 2,
                last_access_ms: 0,
                access_count: 0,
                moved_to_cold_at_ms: 0,
                generation: 0,
                attributes: Default::default(),
                sealed: false,
                writer_id: String::new(),
            },
        );

        heal_under_replicated_blocks(&mut state);

        // Should issue exactly one RECONSTRUCT_EC_SHARD for shard 2
        let all_cmds: Vec<_> = state.pending_commands.values().flatten().collect();
        assert!(
            all_cmds
                .iter()
                .any(|c| c.r#type == 3 && c.block_id == "blk-1" && c.shard_index == 2),
            "Expected RECONSTRUCT_EC_SHARD for shard 2, got: {:?}",
            all_cmds
        );
        // The reconstructed shard takes the dead host's position.
        assert!(all_cmds
            .iter()
            .any(|c| c.shard_index == 2 && c.replaces_location == "cs2:50052"));
    }

    #[test]
    fn test_a_silent_chunk_server_is_dropped_after_15_seconds() {
        let mut state = Blocks::default();
        let mut heartbeat = HeartbeatRequest {
            chunk_server_address: "cs1:50055".to_string(),
            ..Default::default()
        };
        state.observe_heartbeat(&mut heartbeat, 1_000);
        assert!(!state.drop_dead_servers(16_000));
        assert_eq!(state.chunk_servers.len(), 1);
        assert!(state.drop_dead_servers(16_001));
        assert!(state.chunk_servers.is_empty());
    }

    /// A clock that is set must not end them: their times are of `uptime_ms`,
    /// not of the clock.
    #[test]
    fn test_copies_under_way_are_timed_since_the_start() {
        let mut state = Blocks::default();
        let block = BlockInfo {
            block_id: "blk-1".to_string(),
            ..Default::default()
        };
        let file = FileMetadata {
            blocks: vec![block],
            ..Default::default()
        };
        state.files.insert("/a".to_string(), file);
        let command = ChunkServerCommand {
            block_id: "blk-1".to_string(),
            ..Default::default()
        };
        state.schedule_copy("cs1:50055", command);
        let mut copies = state.copies.values();
        assert!(copies.next().unwrap().scheduled_at_ms <= uptime_ms());
        state.expire_pending_copies(uptime_ms(), 10 * 60 * 1000);
        assert_eq!(state.copies.len(), 1);
    }
}
