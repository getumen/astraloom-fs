//! Looks after the copies of the blocks of the ranges that a node leads.
//!
//! Every Master hears from every ChunkServer, and remembers what it heard in
//! `Blocks` (blocks.rs), which schedules healing, checks, balancing and
//! encoding for the files in `Blocks::files`. A round takes the files of the
//! node's ranges into it a page at a time, and forgets them again.
//!
//! What was scheduled is remembered in memory, and lost with the node or when
//! another one leads the range. This is safe, because copies have names
//! (formal/tla/CopyNames.tla): whatever comes late does nothing wrong.

use super::blocks::{heal_under_replicated_blocks, uptime_ms, Blocks, PendingCopy, PendingEncode};
use super::change::Change;
use super::step::{Done, Load, Sample, Step, Steps};
use super::*;
use crate::dfs::{ChunkServerCommand, HeartbeatRequest};
use raftstore::multi::node::MultiNode;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Files taken in at a time.
const PAGE: usize = 1_000;
/// A range is merged when it has less than this part of what splits one.
const SMALL: usize = 8;
/// How often the load is looked at.
const LOAD_EVERY: Duration = Duration::from_secs(10);
/// Copies and encodings that nobody reported are forgotten after this.
const PENDING_MS: u64 = 10 * 60 * 1000;

#[derive(Debug, Clone)]
pub struct Config {
    /// After a start, how long to wait for the ChunkServers to report before
    /// copies count as missing.
    pub settle: Duration,
    pub heal_every: Duration,
    pub audit_every: Duration,
    pub balance_every: Duration,
    pub tier_every: Duration,
    pub collect_every: Duration,
    pub limits: sweep::Limits,
    /// Without reads for this long, a file is moved to the cold tier.
    pub cold_ms: u64,
    /// This long after that, its blocks are encoded, with this many data and
    /// parity shards.
    pub encode_ms: u64,
    pub encoding: (i32, i32),
    /// A range whose files have more metadata than this is split.
    pub split_bytes: usize,
    /// So is one with more steps than this in a second.
    pub split_steps: usize,
    /// Whether each block has to outlive the loss of any one rack.
    pub survive_rack_loss: bool,
    /// How far the floor of a range stays behind the clock.
    pub floor_ms: u64,
}

/// What a round does with the files it goes through.
#[derive(Default)]
struct Round {
    heal: bool,
    balance: bool,
    tier: bool,
    /// Copies to be verified: block and server.
    suspects: Vec<(String, String)>,
    /// Servers to be asked for the blocks listed on them.
    audit: std::collections::BTreeSet<String>,
    /// What a round that heals has seen.
    found: Found,
}

/// How the blocks of the ranges that this node leads are, at the last round
/// that healed them.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Found {
    pub blocks: usize,
    /// With fewer copies, or shards, on live servers than they should have.
    pub short: usize,
    /// With too few to be read.
    pub lost: usize,
}

impl Found {
    fn look(&mut self, block: &BlockInfo, good: impl Fn(&str) -> bool) {
        let good = block.locations.iter().filter(|l| good(l)).count();
        let (wanted, needed) = match block.ec_data_shards as usize {
            0 => (3, 1),
            data => (data + block.ec_parity_shards as usize, data),
        };
        self.blocks += 1;
        self.short += usize::from(good < wanted);
        self.lost += usize::from(good < needed);
    }
}

impl Round {
    fn is_empty(&self) -> bool {
        let work = self.heal || self.balance || self.tier;
        !work && self.suspects.is_empty() && self.audit.is_empty()
    }
}

pub struct Keeper {
    pub state: Mutex<Blocks>,
    /// Discarded blocks whose copies are being deleted: their path, and the
    /// servers that have not said that theirs is gone.
    collecting: Mutex<HashMap<String, (String, HashSet<String>)>>,
    /// Reads of files that are not in their metadata yet: how many, and when
    /// the last one was.
    reads: Mutex<HashMap<String, (u64, u64)>>,
    found: Mutex<Found>,
    /// The last sample of the steps here, and the seconds it is of.
    sample: Mutex<Option<(Sample, usize)>>,
    pub config: Config,
}

impl Keeper {
    pub fn new(config: Config) -> Self {
        let state = Blocks {
            survive_rack_loss: config.survive_rack_loss,
            ..Default::default()
        };
        Keeper {
            state: Mutex::new(state),
            collecting: Default::default(),
            reads: Default::default(),
            found: Default::default(),
            sample: Default::default(),
            config,
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, Blocks> {
        self.state.lock().expect("Mutex poisoned")
    }

    pub fn found(&self) -> Found {
        *self.found.lock().expect("Mutex poisoned")
    }

    /// Notes that a file was read. This is for tiering, and may be lost.
    pub fn read(&self, path: &str, at_ms: u64) {
        let mut reads = self.reads.lock().expect("Mutex poisoned");
        if reads.len() < 100_000 || reads.contains_key(path) {
            let read = reads.entry(path.to_string()).or_default();
            *read = (read.0 + 1, at_ms);
        }
    }

    /// Takes a heartbeat in, and gives the commands for that server.
    pub async fn heartbeat(
        &self,
        steps: &impl Steps,
        mut req: HeartbeatRequest,
    ) -> Vec<ChunkServerCommand> {
        let server = req.chunk_server_address.clone();
        let mut converted = Vec::new();
        let mut copied = Vec::new();
        {
            let mut state = self.state();
            state.observe_heartbeat(&mut req, uptime_ms());
            for report in req.new_replicas {
                copied.extend(state.take_pending_copy(&report));
            }
            for report in &req.encoded_blocks {
                if let Err(e) = state.encode_reported(report, &server) {
                    tracing::warn!("Ignoring the encoding of block {}: {e}", report.block_id);
                }
            }
            for report in &req.verified_encodes {
                match state.take_verified_encode(report, &server) {
                    Ok(encode) => converted.extend(encode),
                    Err(e) => tracing::warn!("Ignoring the check of {}: {e}", report.ec_block_id),
                }
            }
        }
        for copy in copied {
            self.record_copy(steps, copy).await;
        }
        for encode in converted {
            self.encoded(steps, encode).await;
        }
        self.deleted(steps, &server, req.deleted_blocks).await;
        let mut state = self.state();
        state.pending_commands.remove(&server).unwrap_or_default()
    }

    /// Whatever comes of it, nothing is deleted here: what no version has
    /// afterwards, the replicated copies or the shards, is garbage by the same
    /// write. If the outcome is unknown, the shards may be all there is.
    async fn encoded(&self, steps: &impl Steps, encode: PendingEncode) {
        let block_id = encode.block_id.clone();
        let done = match now_ms() {
            Ok(now) => steps.run(record_encoding(encode, now)).await,
            Err(e) => Err(failed(e)),
        };
        match done {
            Ok(Done::Answer(Ok(Reply::Encoded(true)))) => {}
            Ok(Done::Answer(Ok(Reply::Encoded(false)))) => {
                tracing::info!("Block {block_id} was encoded for a version that has changed");
            }
            other => tracing::warn!("Encoding block {block_id}: {other:?}"),
        }
    }

    async fn record_copy(&self, steps: &impl Steps, copy: PendingCopy) {
        let change = Change::Copied {
            block_id: copy.block_id.clone(),
            version: copy.version,
            location: copy.target.clone(),
            replaces: copy.replaces.clone(),
        };
        let path = copy.path.clone();
        let changed = match steps.run(Step::Change { path, change }).await {
            Ok(Done::Changed(changed)) => changed,
            // It stays unlisted, or an old one stays on its server.
            other => {
                tracing::warn!("The copy of block {}: {other:?}", copy.block_id);
                return;
            }
        };
        self.state().copied(&copy, changed);
    }

    /// Discarded blocks whose last copy is gone are forgotten.
    async fn deleted(&self, steps: &impl Steps, server: &str, blocks: Vec<String>) {
        let mut gone: BTreeMap<String, Vec<String>> = BTreeMap::new();
        {
            let mut collecting = self.collecting.lock().expect("Mutex poisoned");
            for block_id in blocks {
                let Some((path, left)) = collecting.get_mut(&block_id) else {
                    continue;
                };
                left.remove(server);
                if left.is_empty() {
                    gone.entry(path.clone()).or_default().push(block_id.clone());
                    collecting.remove(&block_id);
                }
            }
        }
        for (path, block_ids) in gone {
            let change = Change::Collected { block_ids };
            if let Err(e) = steps.run(Step::Change { path, change }).await {
                tracing::debug!("Garbage is collected again later: {e:?}");
            }
        }
    }

    /// Works until the node stops.
    pub async fn run(&self, node: &MultiNode, steps: &impl Steps, load: &Load) {
        let started = Instant::now();
        let mut healed = started;
        let mut audited = started;
        let mut balanced = started;
        let mut tiered = started;
        let mut collected = started;
        let mut measured = started;
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        let due = |last: &mut Instant, every: Duration| {
            let due = last.elapsed() >= every;
            if due {
                *last = Instant::now();
            }
            due
        };
        loop {
            interval.tick().await;
            let settled = started.elapsed() >= self.config.settle;
            let mut round = Round {
                balance: settled && due(&mut balanced, self.config.balance_every),
                tier: due(&mut tiered, self.config.tier_every),
                ..Default::default()
            };
            let heal = due(&mut healed, self.config.heal_every);
            let audit = due(&mut audited, self.config.audit_every);
            {
                let now = uptime_ms();
                let mut state = self.state();
                let lost = state.drop_dead_servers(now);
                state.expire_pending_copies(now, PENDING_MS);
                state.expire_pending_encodes(now, PENDING_MS);
                if settled {
                    let wanted = std::mem::take(&mut state.heal_wanted);
                    round.heal = heal || lost || wanted;
                }
                if audit {
                    state.audit_wanted = state.chunk_servers.keys().cloned().collect();
                }
                round.suspects = std::mem::take(&mut state.suspect_copies)
                    .into_iter()
                    .collect();
                round.audit = std::mem::take(&mut state.audit_wanted);
            }
            if round.tier {
                self.write_reads(steps).await;
            }
            let seconds = measured.elapsed().as_secs() as usize;
            if due(&mut measured, LOAD_EVERY) {
                let (sample, seconds) = (load.take(), seconds.max(1));
                self.split_busy(node, &sample, seconds).await;
                *self.sample.lock().expect("Mutex poisoned") = Some((sample, seconds));
            }
            let collect = due(&mut collected, self.config.collect_every);
            for (range, start) in led(node).await {
                if !round.is_empty() {
                    let done = self.go_through(node, steps, (range, &start), &mut round);
                    if let Err(e) = done.await {
                        tracing::info!("Range {range} is looked at again later: {e:?}");
                    }
                }
                if collect {
                    if let Err(e) = self.collect(node, steps, start).await {
                        tracing::info!("Range {range} is swept again later: {e:?}");
                    }
                }
            }
            if round.heal {
                *self.found.lock().expect("Mutex poisoned") = round.found;
            }
        }
    }

    /// Splits ranges that this node leads and that have too many steps.
    async fn split_busy(&self, node: &MultiNode, sample: &Sample, seconds: usize) {
        let limit = self.config.split_steps * seconds;
        if sample.steps <= limit {
            return;
        }
        let status = node.status().await.unwrap_or_default();
        for range in status.into_iter().filter(|r| r.leads && r.settled) {
            let bounds = &range.descriptor.bounds;
            let Some(at) = busy_middle(sample, limit, |key| bounds.contains(key)) else {
                continue;
            };
            let name = String::from_utf8_lossy(&at).into_owned();
            tracing::info!("Splitting a busy range at {name}");
            let right = rand::random::<u64>() | 1 << 63;
            if let Err(e) = node.split(at, right).await {
                tracing::info!("It is not split now: {e:?}");
            }
        }
    }

    /// Goes through the files of the range from `start` on.
    async fn go_through(
        &self,
        node: &MultiNode,
        steps: &impl Steps,
        (range, start): (u64, &[u8]),
        round: &mut Round,
    ) -> std::result::Result<(), KvError> {
        let mut from = start.to_vec();
        let mut size = Size::default();
        loop {
            let (view, _) = node.view(std::slice::from_ref(&from)).await?;
            let reader = Reader(&view);
            let (files, old, last) = reader.versions_from(from, PAGE).map_err(failed)?;
            let mut page = BTreeMap::new();
            for file in files {
                size.add(&file);
                // A rename has it: nothing would be recorded.
                if !reader.held(&file.path).map_err(failed)? {
                    page.insert(file.path.clone(), file);
                }
            }
            // Old versions that are kept, under keys that no file has.
            for old in old {
                let generation = old.version.generation;
                page.insert(format!("{}\0{generation}", old.version.path), old.version);
            }
            drop(view);
            let cold = self.look_at(page, round);
            for (path, generation) in cold {
                let at_ms = now_ms().map_err(failed)?;
                let change = Change::MovedToCold { generation, at_ms };
                steps.run(Step::Change { path, change }).await?;
            }
            match last {
                Some(last) => from = last,
                _ => break,
            }
        }
        // Every round that heals has gone through all of it, so this is often
        // enough.
        if let Some(at) = size.middle(self.config.split_bytes) {
            // An id that no range ever had.
            let right = rand::random::<u64>() | 1 << 63;
            tracing::info!("Splitting the range of {} bytes at {at}", size.bytes);
            node.split(at.into_bytes(), right).await?;
        } else if !start.is_empty() && self.is_small(&size, node, range).await {
            tracing::info!("Merging range {range} of {} bytes to the left", size.bytes);
            node.merge_left(range);
        }
        Ok(())
    }

    /// Whether a range is to be merged into its neighbour: it has little
    /// metadata and few steps. The halves of a split have more of what it was
    /// split for, so they are not merged again.
    async fn is_small(&self, size: &Size, node: &MultiNode, range: u64) -> bool {
        if size.bytes >= self.config.split_bytes / SMALL {
            return false;
        }
        let status = node.status().await.unwrap_or_default();
        let Some(status) = status.iter().find(|r| r.descriptor.range == range) else {
            return false;
        };
        let bounds = &status.descriptor.bounds;
        let sample = self.sample.lock().expect("Mutex poisoned");
        let quiet = |(sample, seconds): &(Sample, usize)| {
            let steps = steps_in(sample, |key| bounds.contains(key));
            steps < (self.config.split_steps * seconds / SMALL).max(1)
        };
        sample.as_ref().is_some_and(quiet)
    }

    /// Schedules what there is to do for a page of files. Gives those that were
    /// sent to the cold tier, and their generation.
    fn look_at(&self, page: Files, round: &mut Round) -> Vec<(String, u64)> {
        let now = now_ms().unwrap_or_default();
        let mut state = self.state();
        state.files = page;
        // What was reported since the round began is for the next one.
        let suspects = std::mem::take(&mut state.suspect_copies);
        let audit = std::mem::take(&mut state.audit_wanted);
        state.suspect_copies = round.suspects.iter().cloned().collect();
        state.verify_suspects();
        if !round.audit.is_empty() {
            state.audit_wanted = round.audit.clone();
            state.audit_copies();
        }
        if round.heal {
            let good = |block: &str, server: &str| {
                let bad = state.bad_block_locations.get(block);
                state.chunk_servers.contains_key(server) && !bad.is_some_and(|b| b.contains(server))
            };
            for block in state.files.values().flat_map(|f| &f.blocks) {
                round.found.look(block, |s| good(&block.block_id, s));
            }
            heal_under_replicated_blocks(&mut state);
        }
        if round.balance && state.balance_a_block() {
            round.balance = false;
        }
        let cold = if round.tier {
            self.tier(&mut state, now)
        } else {
            vec![]
        };
        state.files.clear();
        state.suspect_copies = suspects;
        state.audit_wanted = audit;
        cold
    }

    fn tier(&self, state: &mut Blocks, now: u64) -> Vec<(String, u64)> {
        let old = |at: u64, limit: u64| at > 0 && now.saturating_sub(at) > limit;
        let mut cold = Vec::new();
        let mut encode = Vec::new();
        for (path, file) in &state.files {
            if *path != file.path {
                continue; // an old version
            }
            let hot = file.moved_to_cold_at_ms == 0 && file.ec_data_shards == 0;
            if hot && old(file.last_access_ms, self.config.cold_ms) {
                cold.push(file.clone());
            }
            if old(file.moved_to_cold_at_ms, self.config.encode_ms) {
                let replicated = file.blocks.iter().filter(|b| b.ec_data_shards == 0);
                encode.extend(replicated.map(|b| (file.path.clone(), b.block_id.clone())));
            }
        }
        for block in cold.iter().flat_map(|f| &f.blocks) {
            for location in &block.locations {
                let commands = state.pending_commands.entry(location.clone());
                commands.or_default().push(ChunkServerCommand {
                    r#type: crate::dfs::chunk_server_command::CommandType::MoveToCold as i32,
                    block_id: block.block_id.clone(),
                    ..Default::default()
                });
            }
        }
        let (data, parity) = self.config.encoding;
        for (path, block_id) in encode {
            if let Err(e) = state.schedule_ec_encode(&path, &block_id, data, parity) {
                tracing::debug!("Not encoding block {block_id} of {path}: {e}");
            }
        }
        cold.into_iter().map(|f| (f.path, f.generation)).collect()
    }

    /// Writes down the reads that were noted.
    async fn write_reads(&self, steps: &impl Steps) {
        let reads = std::mem::take(&mut *self.reads.lock().expect("Mutex poisoned"));
        for (path, (times, at_ms)) in reads {
            let change = Change::Read { times, at_ms };
            if let Err(e) = steps.run(Step::Change { path, change }).await {
                tracing::debug!("Reads are not counted: {e:?}");
            }
        }
    }

    /// Sweeps the range from `start` on, raises its floor, and has the copies
    /// of old garbage deleted.
    async fn collect(
        &self,
        node: &MultiNode,
        steps: &impl Steps,
        start: Key,
    ) -> std::result::Result<(), KvError> {
        let floor = now_ms().map_err(failed)?;
        let floor = floor.saturating_sub(self.config.floor_ms);
        let (view, _) = node.view(std::slice::from_ref(&start)).await?;
        // In steps of a hundredth, as it is an entry in the log.
        if floor > view.floor() + self.config.floor_ms / 100 {
            node.raise_floor(start.clone(), floor).await?;
        }
        drop(view);
        let mut from = Some(start);
        while let Some(at) = from {
            let swept = sweep::sweep(node, steps, &at, self.config.limits).await?;
            from = swept.next;
            let mut empty: BTreeMap<String, Vec<String>> = BTreeMap::new();
            {
                let mut state = self.state();
                let mut collecting = self.collecting.lock().expect("Mutex poisoned");
                for garbage in swept.garbage {
                    let left: HashSet<String> = garbage.locations.into_iter().collect();
                    if left.is_empty() {
                        empty
                            .entry(garbage.path)
                            .or_default()
                            .push(garbage.block_id);
                        continue;
                    }
                    // Those that are down are asked in a later round.
                    for server in &left {
                        if state.chunk_servers.contains_key(server) {
                            state.delete_copy(server, &garbage.block_id, None);
                        }
                    }
                    let waits = collecting.entry(garbage.block_id);
                    waits.or_insert((garbage.path, left));
                }
            }
            for (path, block_ids) in empty {
                let change = Change::Collected { block_ids };
                steps.run(Step::Change { path, change }).await?;
            }
        }
        Ok(())
    }
}

/// The step that puts an encoded block into its version. Each encoding has a
/// new block id, so this is one request, however often it is sent.
pub(super) fn record_encoding(encode: PendingEncode, now_ms: u64) -> Step {
    Step::Request {
        path: encode.path,
        id: RequestId {
            client: encode.ec_block.block_id.clone(),
            stamp: now_ms,
        },
        op: Op::Encode {
            generation: encode.generation,
            block_id: encode.block_id,
            ec_block: Box::new(encode.ec_block),
        },
    }
}

type Files = BTreeMap<String, FileMetadata>;

/// Where to split a range that has more than `limit` of the steps: at a path
/// that has about half of them before it. None if one path has most of them:
/// no split would help.
fn busy_middle(sample: &Sample, limit: usize, has: impl Fn(&[u8]) -> bool) -> Option<Key> {
    let mut paths: Vec<&[u8]> = sample
        .keys
        .iter()
        .filter(|key| has(key))
        .map(|key| key.split(|b| *b == 0).next().unwrap_or_default())
        .collect();
    if steps_in(sample, &has) <= limit {
        return None;
    }
    paths.sort();
    let middle = paths[paths.len() / 2];
    // All steps of a path stay together.
    let before = paths.partition_point(|p| *p < middle);
    let quarter = paths.len() / 4;
    (before >= quarter.max(1) && has(middle)).then(|| middle.to_vec())
}

/// How many steps a range has, by the keys of the sample.
fn steps_in(sample: &Sample, has: impl Fn(&[u8]) -> bool) -> usize {
    let here = sample.keys.iter().filter(|key| has(key)).count();
    sample.steps * here / sample.keys.len().max(1)
}

/// How much metadata the files of a range have, and where its middle is.
#[derive(Default)]
struct Size {
    bytes: usize,
    /// Some of the files, in order, and the bytes before each.
    marks: Vec<(usize, String)>,
    files: usize,
    every: usize,
}

impl Size {
    fn add(&mut self, file: &FileMetadata) {
        const MARKS: usize = 1_024;
        self.every = self.every.max(1);
        if self.files.is_multiple_of(self.every) {
            if self.marks.len() == MARKS {
                // Every other one, from here on.
                let mut nth = 0;
                self.marks.retain(|_| {
                    nth += 1;
                    nth % 2 == 1
                });
                self.every *= 2;
            }
            if self.files.is_multiple_of(self.every) {
                self.marks.push((self.bytes, file.path.clone()));
            }
        }
        self.files += 1;
        self.bytes += file.encoded_len() + 2 * file.path.len();
    }

    /// The path to split at if there are more than `limit` bytes: the first one
    /// that has half of them before it, or the last one.
    fn middle(&self, limit: usize) -> Option<String> {
        if self.bytes <= limit {
            return None;
        }
        let half = |(before, _): &&(usize, String)| *before >= self.bytes / 2;
        let at = self.marks.iter().find(half).or(self.marks.last())?;
        // Not at the start: one half would be empty.
        (at.0 > 0).then(|| at.1.clone())
    }
}

/// The ranges that the node leads, and where they start.
async fn led(node: &MultiNode) -> Vec<(u64, Key)> {
    let status = node.status().await.unwrap_or_default();
    let led = status.into_iter().filter(|r| r.leads);
    led.map(|r| (r.descriptor.range, r.descriptor.bounds.start))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_range_is_split_in_its_middle_when_it_is_too_large() {
        let file = |i: usize| FileMetadata {
            path: format!("/{i:06}"),
            etag_md5: "e".repeat(80),
            ..Default::default()
        };
        for files in [0, 1, 2, 3, 100, 5_000] {
            let mut size = Size::default();
            (0..files).for_each(|i| size.add(&file(i)));
            assert_eq!(size.middle(size.bytes), None, "not too large");
            let at = size.middle(0).map(|at| at[1..].parse::<usize>().unwrap());
            if files < 2 {
                assert_eq!(at, None, "nothing to split");
                continue;
            }
            let at = at.expect("a path");
            assert!(at.abs_diff(files / 2) <= 1 + files / 100, "{at} of {files}");
            assert!(size.marks.len() <= 1_024);
        }
    }

    #[test]
    fn a_busy_range_is_split_where_its_steps_are() {
        let sample = |paths: &[(&str, usize)]| {
            let keys = paths.iter().flat_map(|(p, n)| vec![path_key(p); *n]);
            let keys: Vec<Key> = keys.collect();
            Sample {
                steps: 10 * keys.len(),
                keys,
            }
        };
        let at = |s: &Sample, limit| busy_middle(s, limit, |k| k >= b"/b".as_slice());
        let even = sample(&[("/a", 50), ("/b", 25), ("/c", 25), ("/d", 25), ("/e", 25)]);
        assert_eq!(
            at(&even, 999),
            Some(b"/d".to_vec()),
            "half of what the range has"
        );
        assert_eq!(at(&even, 1_000), None, "not too many");
        let one = sample(&[("/b", 10), ("/c", 80), ("/d", 10)]);
        assert_eq!(at(&one, 1), None, "all about one path");
        assert_eq!(at(&sample(&[]), 0), None);
    }

    #[test]
    fn blocks_that_are_short_of_copies_are_counted() {
        let block = |locations: usize, data, parity| BlockInfo {
            locations: (0..locations).map(|i| i.to_string()).collect(),
            ec_data_shards: data,
            ec_parity_shards: parity,
            ..Default::default()
        };
        // Server 0 is gone.
        let look = |block: BlockInfo| {
            let mut found = Found::default();
            found.look(&block, |s| s != "0");
            (found.short, found.lost)
        };
        assert_eq!(look(block(4, 0, 0)), (0, 0));
        assert_eq!(look(block(3, 0, 0)), (1, 0));
        assert_eq!(look(block(1, 0, 0)), (1, 1));
        assert_eq!(look(block(3, 2, 1)), (1, 0));
        assert_eq!(look(block(2, 2, 1)), (1, 1));
    }

    /// Which answer the keeper gets of a step that is done twice, as a `Router`
    /// may do it.
    #[derive(Clone, Copy)]
    enum Gets {
        /// The one to the first attempt was lost.
        Second,
        /// An attempt that was given up arrives late.
        First,
    }

    /// Does each step twice. In between, `then` happens.
    struct Again<F> {
        local: step::Local<raftstore::kv::MemKv>,
        then: F,
        gets: Gets,
    }

    impl<F: Fn(&raftstore::kv::MemKv) + Send + Sync> Steps for Again<F> {
        async fn run(&self, step: Step) -> std::result::Result<Done, KvError> {
            let first = self.local.run(step.clone()).await;
            (self.then)(&self.local.kv);
            let second = self.local.run(step).await;
            match self.gets {
                Gets::First => first,
                Gets::Second => second,
            }
        }
    }

    fn does(kv: &raftstore::kv::MemKv, step: Step) -> Done {
        let (batch, done) = step.evaluate(&kv.now(), now_ms().unwrap()).unwrap();
        kv.apply(batch);
        done
    }

    /// Reports the encoding of the block "r" of "/f" as "e". Gives the blocks
    /// that are to be deleted then.
    async fn encoded_twice(
        gets: Gets,
        before: impl Fn(&raftstore::kv::MemKv),
        then: impl Fn(&raftstore::kv::MemKv) + Send + Sync,
    ) -> Vec<String> {
        let kv = Arc::new(raftstore::kv::MemKv::default());
        let block = |id: &str, servers: &[&str], ec: (i32, i32)| BlockInfo {
            block_id: id.into(),
            locations: servers.iter().map(|s| s.to_string()).collect(),
            ec_data_shards: ec.0,
            ec_parity_shards: ec.1,
            ..Default::default()
        };
        let servers = ["s1", "s2", "s3"];
        let file = FileMetadata {
            path: "/f".into(),
            generation: 1,
            blocks: vec![block("r", &servers, (0, 0))],
            ..Default::default()
        };
        let mut batch = raftstore::kv::WriteBatch::default();
        batch.put(key("/f", kind::FILE, b""), file.encode_to_vec());
        kv.apply(batch);
        before(&kv);

        let second = Duration::from_secs(1);
        let keeper = Keeper::new(Config {
            settle: second,
            heal_every: second,
            audit_every: second,
            balance_every: second,
            tier_every: second,
            collect_every: second,
            limits: sweep::Limits {
                staged_ms: 0,
                upload_ms: 0,
                keep_ms: 0,
                garbage_ms: 0,
                keys: 100,
            },
            cold_ms: 0,
            encode_ms: 0,
            encoding: (2, 1),
            split_bytes: 1,
            split_steps: 1,
            survive_rack_loss: false,
            floor_ms: 0,
        });
        for server in servers {
            let status = super::super::blocks::ChunkServerStatus::default();
            let mut state = keeper.state();
            state.chunk_servers.insert(server.into(), status);
        }
        let verify = super::super::blocks::PendingVerify {
            command_id: "v".into(),
            verifier: "s2".into(),
        };
        let encode = super::super::blocks::PendingEncode {
            path: "/f".into(),
            generation: 1,
            block_id: "r".into(),
            ec_block: block("e", &servers, (2, 1)),
            encoder: "s1".into(),
            verify: Some(verify),
            scheduled_at_ms: 0,
        };
        keeper.state().encodes.insert("c".into(), encode);
        let report = HeartbeatRequest {
            chunk_server_address: "s2".into(),
            verified_encodes: vec![crate::dfs::EcVerifyReport {
                command_id: "v".into(),
                ec_block_id: "e".into(),
                verified: true,
            }],
            ..Default::default()
        };
        let local = step::Local::new(kv.clone());
        let mut commands = keeper.heartbeat(&Again { local, then, gets }, report).await;
        let queued = std::mem::take(&mut keeper.state().pending_commands);
        commands.extend(queued.into_values().flatten());
        let mut deleted: Vec<String> = commands.into_iter().map(|c| c.block_id).collect();
        let (garbage, _) = Reader(&kv.now()).garbage(b"", 100).unwrap();
        let name = |at: Key| String::from_utf8(at[b"/f\0g".len()..].to_vec()).unwrap();
        deleted.extend(garbage.into_iter().map(|(at, _)| name(at)));
        deleted.sort();
        deleted.dedup();
        deleted
    }

    /// Only the copies of the replicated block may go: a version consists of
    /// the shards, wherever it is by the time of the second attempt.
    #[tokio::test]
    async fn shards_stay_if_the_answer_that_they_are_recorded_was_lost() {
        let id = |stamp| RequestId {
            client: "a client".into(),
            stamp,
        };
        let prepare = move |kv: &raftstore::kv::MemKv| {
            let (from, to) = ("/f".to_string(), "/g".to_string());
            let id = id(1);
            does(kv, Step::Prepare { from, to, id })
        };
        let nothing = |_: &raftstore::kv::MemKv| {};
        assert_eq!(encoded_twice(Gets::Second, nothing, nothing).await, ["r"]);
        let held = move |kv: &raftstore::kv::MemKv| {
            prepare(kv);
        };
        assert_eq!(encoded_twice(Gets::Second, nothing, held).await, ["r"]);
        // The version is kept, and can be restored.
        let deleted = move |kv: &raftstore::kv::MemKv| {
            let (path, op) = ("/f".to_string(), Op::Delete);
            let done = does(
                kv,
                Step::Request {
                    path,
                    id: id(1),
                    op,
                },
            );
            assert_eq!(done, Done::Answer(Ok(Reply::Done)));
        };
        assert_eq!(encoded_twice(Gets::Second, nothing, deleted).await, ["r"]);
        let renamed = move |kv: &raftstore::kv::MemKv| {
            let Done::Prepared(rename::Prepared::Locked(moving)) = prepare(kv) else {
                panic!("not locked");
            };
            let (from, id) = ("/f".to_string(), id(1));
            let place = Step::Place {
                from: from.clone(),
                id: id.clone(),
                moving,
                undecided: None,
            };
            let Done::Placed(rename::Placed::Decided(decided)) = does(kv, place) else {
                panic!("not decided");
            };
            does(kv, Step::Finish { from, id, decided });
            assert!(Reader(&kv.now()).file("/g").unwrap().is_some());
        };
        assert_eq!(encoded_twice(Gets::Second, nothing, renamed).await, ["r"]);
    }

    /// The first attempt is refused, as a rename holds the file, and a late one
    /// is not. It must not list shards that are being deleted.
    #[tokio::test]
    async fn an_encoding_that_was_refused_stays_refused() {
        let id = RequestId {
            client: "a client".into(),
            stamp: 1,
        };
        let (rename, end) = (id.clone(), id);
        let held = move |kv: &raftstore::kv::MemKv| {
            let (from, to) = ("/f".to_string(), "/g".to_string());
            let id = rename.clone();
            does(kv, Step::Prepare { from, to, id });
        };
        let free = move |kv: &raftstore::kv::MemKv| {
            let (from, id) = ("/f".to_string(), end.clone());
            let decided = Err("refused".to_string());
            does(kv, Step::Finish { from, id, decided });
            let blocks = Reader(&kv.now()).file("/f").unwrap().unwrap().blocks;
            assert_eq!(blocks[0].block_id, "r");
        };
        for gets in [Gets::First, Gets::Second] {
            let deleted = encoded_twice(gets, held.clone(), free.clone()).await;
            assert_eq!(deleted, ["e"]);
        }
    }
}
