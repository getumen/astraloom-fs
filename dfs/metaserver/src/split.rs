//! Moving a key range from one shard to a standby shard.
//!
//! The protocol is the one checked by `formal/tla/ShardSplit.tla` (its case
//! without a bulk copy before the freeze):
//!
//! 1. The source asks the Config Server to record a pending split to a standby
//!    shard, then freezes the range in its Raft log: it stops serving it.
//! 2. The source sends the frozen range to the target in chunks; the target
//!    applies them through its Raft log. A transfer restarts from chunk 0
//!    after a failure, but once one is complete the target keeps it.
//! 3. The source asks the Config Server to commit the split (or to abort it,
//!    if it cannot finish); the first decision wins.
//! 4. The source learns the decision: on commit it drops the range, on abort
//!    it unfreezes it. The target serves the range once it learns the commit,
//!    or drops what it received on abort.
//!
//! All state here is replicated through Raft, so any leader can resume a
//! split where the previous one stopped.

use crate::dfs::FileMetadata;
use dfs_common::sharding::KeyRange;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// A shard's file metadata that moves with a range: published files (by
/// path) and staged writes (by writer id).
pub struct Meta<'a> {
    pub files: &'a mut BTreeMap<String, FileMetadata>,
    pub writes: &'a mut BTreeMap<String, FileMetadata>,
}

impl Meta<'_> {
    fn drop_range(&mut self, range: &KeyRange) {
        self.files.retain(|path, _| !range.contains(path));
        self.writes.retain(|_, w| !range.contains(&w.path));
    }

    fn add(&mut self, files: &[FileMetadata], writes: &[FileMetadata]) {
        self.files
            .extend(files.iter().map(|f| (f.path.clone(), f.clone())));
        self.writes
            .extend(writes.iter().map(|w| (w.writer_id.clone(), w.clone())));
    }
}

/// Prefix of errors for a path this shard cannot serve right now; clients
/// treat them as retryable.
pub const RANGE_UNAVAILABLE: &str = "RANGE_UNAVAILABLE";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RangeState {
    /// Ranges this shard serves; None until learned from the Config Server.
    pub owned: Option<Vec<KeyRange>>,
    /// A range this shard is moving away; frozen while set.
    pub outgoing: Option<OutgoingSplit>,
    /// A range this shard is receiving; not served until accepted.
    pub incoming: Option<IncomingSplit>,
    /// Incoming splits already accepted or dropped.
    pub finished: BTreeSet<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutgoingSplit {
    pub split_id: String,
    pub range: KeyRange,
    pub target_shard: String,
    pub target_peers: Vec<String>,
    pub frozen_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncomingSplit {
    pub split_id: String,
    pub range: KeyRange,
    pub transfer_id: String,
    pub next_seq: u64,
    pub complete: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Serve,
    /// Owned but being moved away.
    Frozen,
    NotOwned,
    /// Owned ranges not known yet.
    Unknown,
}

fn overlaps(a: &KeyRange, b: &KeyRange) -> bool {
    let a_before_b_end = b.end.as_deref().is_none_or(|end| a.start.as_str() < end);
    let b_before_a_end = a.end.as_deref().is_none_or(|end| b.start.as_str() < end);
    a_before_b_end && b_before_a_end
}

impl RangeState {
    pub fn access(&self, path: &str) -> Access {
        let Some(owned) = &self.owned else {
            return Access::Unknown;
        };
        if !owned.iter().any(|r| r.contains(path)) {
            return Access::NotOwned;
        }
        if self
            .outgoing
            .as_ref()
            .is_some_and(|o| o.range.contains(path))
        {
            return Access::Frozen;
        }
        Access::Serve
    }

    /// Sets the owned ranges once, from the Config Server's layout.
    pub fn set_owned(&mut self, ranges: Vec<KeyRange>) -> Result<(), String> {
        if self.owned.is_some() {
            return Err("owned ranges are already set".to_string());
        }
        self.owned = Some(ranges);
        Ok(())
    }

    /// Freezes `range` for a split. It must be the upper part of an owned
    /// range; `busy` reports whether an unfinished transaction touches it.
    pub fn freeze(
        &mut self,
        split: OutgoingSplit,
        busy: impl Fn(&KeyRange) -> bool,
    ) -> Result<(), String> {
        let owned = self.owned.as_ref().ok_or("owned ranges are not known")?;
        if let Some(o) = &self.outgoing {
            return Err(format!("split {} is in progress", o.split_id));
        }
        let range = &split.range;
        if !owned
            .iter()
            .any(|r| r.contains(&range.start) && r.start < range.start && r.end == range.end)
        {
            return Err(format!(
                "[{}, {:?}) is not the upper part of an owned range",
                range.start, range.end
            ));
        }
        if busy(range) {
            return Err("a transaction on the range is unfinished".to_string());
        }
        self.outgoing = Some(split);
        Ok(())
    }

    /// Ends the outgoing split: on commit, drops the range, its files and
    /// its staged writes; on abort, unfreezes it. Returns whether `split_id`
    /// was the outgoing split.
    pub fn finish_outgoing(&mut self, split_id: &str, committed: bool, mut meta: Meta) -> bool {
        let Some(out) = self.outgoing.take_if(|o| o.split_id == split_id) else {
            return false;
        };
        if committed {
            meta.drop_range(&out.range);
            if let Some(owned) = self.owned.as_mut() {
                for r in owned.iter_mut() {
                    if r.contains(&out.range.start) {
                        r.end = Some(out.range.start.clone());
                    }
                }
            }
        }
        true
    }

    /// Applies one chunk of a range transfer: files, and staged writes.
    #[allow(clippy::too_many_arguments)]
    pub fn ingest(
        &mut self,
        split_id: &str,
        transfer_id: &str,
        seq: u64,
        range: &KeyRange,
        chunk: &[FileMetadata],
        chunk_writes: &[FileMetadata],
        last: bool,
        mut meta: Meta,
    ) -> Result<(), String> {
        if self.finished.contains(split_id) {
            return Err(format!("split {} is finished", split_id));
        }
        let owned = self.owned.as_ref().ok_or("owned ranges are not known")?;
        if owned.iter().any(|r| overlaps(r, range)) {
            return Err("the range overlaps a range this shard owns".to_string());
        }
        if let Some(path) = chunk
            .iter()
            .chain(chunk_writes)
            .map(|f| &f.path)
            .find(|p| !range.contains(p))
        {
            return Err(format!("{} is outside the range", path));
        }
        match self.incoming.as_mut() {
            Some(inc) if inc.split_id != split_id => {
                Err(format!("split {} is in progress", inc.split_id))
            }
            Some(inc) if inc.complete => {
                // Any complete transfer holds the whole frozen range: keep it.
                if inc.transfer_id == transfer_id {
                    Ok(()) // a retried chunk
                } else {
                    Err("a transfer of this split is already complete".to_string())
                }
            }
            Some(inc) if seq > 0 => {
                if inc.transfer_id != transfer_id {
                    return Err("chunk of a replaced transfer".to_string());
                }
                if seq + 1 == inc.next_seq {
                    return Ok(()); // a retried chunk
                }
                if seq != inc.next_seq {
                    return Err(format!("expected chunk {}, got {}", inc.next_seq, seq));
                }
                meta.add(chunk, chunk_writes);
                inc.next_seq += 1;
                inc.complete = last;
                Ok(())
            }
            None if seq > 0 => Err("transfer not started".to_string()),
            _ => {
                if self
                    .incoming
                    .as_ref()
                    .is_some_and(|inc| inc.transfer_id == transfer_id)
                {
                    return Ok(()); // a retried first chunk
                }
                // Start (or restart) the transfer from scratch.
                meta.drop_range(range);
                meta.add(chunk, chunk_writes);
                self.incoming = Some(IncomingSplit {
                    split_id: split_id.to_string(),
                    range: range.clone(),
                    transfer_id: transfer_id.to_string(),
                    next_seq: 1,
                    complete: last,
                });
                Ok(())
            }
        }
    }

    /// The split was committed: serve the received range.
    pub fn accept(&mut self, split_id: &str) -> Result<(), String> {
        let inc = self
            .incoming
            .as_ref()
            .filter(|inc| inc.split_id == split_id)
            .ok_or_else(|| format!("split {} is not incoming", split_id))?;
        if !inc.complete {
            return Err(format!("split {} is not completely received", split_id));
        }
        let owned = self.owned.as_mut().ok_or("owned ranges are not known")?;
        owned.push(inc.range.clone());
        owned.sort_by(|a, b| a.start.cmp(&b.start));
        self.finished.insert(split_id.to_string());
        self.incoming = None;
        Ok(())
    }

    /// The split was aborted: drop what was received.
    pub fn drop_incoming(&mut self, split_id: &str, mut meta: Meta) {
        if let Some(inc) = self.incoming.take_if(|inc| inc.split_id == split_id) {
            meta.drop_range(&inc.range);
        }
        self.finished.insert(split_id.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(start: &str, end: Option<&str>) -> KeyRange {
        KeyRange {
            start: start.to_string(),
            end: end.map(str::to_string),
        }
    }

    fn meta<'a>(
        files: &'a mut BTreeMap<String, FileMetadata>,
        writes: &'a mut BTreeMap<String, FileMetadata>,
    ) -> Meta<'a> {
        Meta { files, writes }
    }

    fn file(path: &str) -> FileMetadata {
        FileMetadata {
            path: path.to_string(),
            ..Default::default()
        }
    }

    fn files(paths: &[&str]) -> BTreeMap<String, FileMetadata> {
        paths.iter().map(|p| (p.to_string(), file(p))).collect()
    }

    fn outgoing(id: &str, r: KeyRange) -> OutgoingSplit {
        OutgoingSplit {
            split_id: id.to_string(),
            range: r,
            target_shard: "t".to_string(),
            target_peers: vec![],
            frozen_at_ms: 0,
        }
    }

    fn source() -> RangeState {
        let mut s = RangeState::default();
        s.set_owned(vec![range("/m", None)]).unwrap();
        s
    }

    #[test]
    fn test_access_before_and_during_a_split() {
        let mut s = RangeState::default();
        assert_eq!(s.access("/a"), Access::Unknown);
        s.set_owned(vec![range("/m", None)]).unwrap();
        assert!(s.set_owned(vec![]).is_err());
        assert_eq!(s.access("/a"), Access::NotOwned);
        assert_eq!(s.access("/n"), Access::Serve);
        s.freeze(outgoing("s1", range("/t", None)), |_| false)
            .unwrap();
        assert_eq!(s.access("/n"), Access::Serve);
        assert_eq!(s.access("/t"), Access::Frozen);
        assert_eq!(s.access("/z"), Access::Frozen);
    }

    #[test]
    fn test_freeze_requires_the_upper_part_of_an_owned_range() {
        let mut s = source();
        let busy = |_: &KeyRange| false;
        assert!(s.freeze(outgoing("s", range("/a", None)), busy).is_err());
        assert!(
            s.freeze(outgoing("s", range("/m", None)), busy).is_err(),
            "whole range"
        );
        assert!(
            s.freeze(outgoing("s", range("/t", Some("/u"))), busy)
                .is_err(),
            "middle"
        );
        assert!(
            s.freeze(outgoing("s", range("/t", None)), |_| true)
                .is_err(),
            "busy"
        );
        s.freeze(outgoing("s1", range("/t", None)), busy).unwrap();
        assert!(
            s.freeze(outgoing("s2", range("/u", None)), busy).is_err(),
            "one at a time"
        );
    }

    #[test]
    fn test_commit_drops_the_range_and_abort_unfreezes_it() {
        let mut fs = files(&["/n", "/t", "/z"]);
        let mut ws = BTreeMap::new();
        let mut s = source();
        s.freeze(outgoing("s1", range("/t", None)), |_| false)
            .unwrap();
        assert!(!s.finish_outgoing("other", true, meta(&mut fs, &mut ws)));
        assert!(s.finish_outgoing("s1", false, meta(&mut fs, &mut ws)));
        assert_eq!(fs.len(), 3);
        assert_eq!(s.access("/t"), Access::Serve);

        s.freeze(outgoing("s2", range("/t", None)), |_| false)
            .unwrap();
        assert!(s.finish_outgoing("s2", true, meta(&mut fs, &mut ws)));
        assert_eq!(fs.keys().collect::<Vec<_>>(), vec!["/n"]);
        assert_eq!(s.owned, Some(vec![range("/m", Some("/t"))]));
        assert_eq!(s.access("/t"), Access::NotOwned);
    }

    #[test]
    fn test_ingest_in_order_then_accept() {
        let r = range("/t", None);
        let mut fs = files(&["/t-stale"]); // left by an earlier attempt
        let mut ws = BTreeMap::new();
        let mut n = RangeState::default();
        assert!(
            n.ingest("s1", "x", 0, &r, &[], &[], false, meta(&mut fs, &mut ws))
                .is_err(),
            "unknown owned"
        );
        n.set_owned(vec![]).unwrap();
        assert!(
            n.ingest("s1", "x", 1, &r, &[], &[], false, meta(&mut fs, &mut ws))
                .is_err(),
            "not started"
        );
        assert!(n
            .ingest(
                "s1",
                "x",
                0,
                &r,
                &[file("/a")],
                &[],
                false,
                meta(&mut fs, &mut ws)
            )
            .is_err());
        n.ingest(
            "s1",
            "x",
            0,
            &r,
            &[file("/t1")],
            &[],
            false,
            meta(&mut fs, &mut ws),
        )
        .unwrap();
        assert!(!fs.contains_key("/t-stale"), "a new transfer starts clean");
        n.ingest(
            "s1",
            "x",
            0,
            &r,
            &[file("/t1")],
            &[],
            false,
            meta(&mut fs, &mut ws),
        )
        .unwrap(); // retry
        assert!(
            n.ingest("s1", "x", 2, &r, &[], &[], false, meta(&mut fs, &mut ws))
                .is_err(),
            "gap"
        );
        assert!(n.accept("s1").is_err(), "incomplete");
        n.ingest(
            "s1",
            "x",
            1,
            &r,
            &[file("/t2")],
            &[],
            true,
            meta(&mut fs, &mut ws),
        )
        .unwrap();
        n.ingest(
            "s1",
            "x",
            1,
            &r,
            &[file("/t2")],
            &[],
            true,
            meta(&mut fs, &mut ws),
        )
        .unwrap(); // retry
        assert_eq!(
            n.access("/t1"),
            Access::NotOwned,
            "not served before the commit"
        );
        n.accept("s1").unwrap();
        assert_eq!(n.access("/t1"), Access::Serve);
        assert_eq!(fs.len(), 2);
        assert!(
            n.ingest("s1", "y", 0, &r, &[], &[], true, meta(&mut fs, &mut ws))
                .is_err(),
            "finished"
        );
    }

    #[test]
    fn test_restart_replaces_an_incomplete_transfer_but_not_a_complete_one() {
        let r = range("/t", None);
        let mut fs = BTreeMap::new();
        let mut ws = BTreeMap::new();
        let mut n = RangeState::default();
        n.set_owned(vec![]).unwrap();
        n.ingest(
            "s1",
            "x",
            0,
            &r,
            &[file("/t1")],
            &[],
            false,
            meta(&mut fs, &mut ws),
        )
        .unwrap();
        n.ingest(
            "s1",
            "y",
            0,
            &r,
            &[file("/t2")],
            &[],
            false,
            meta(&mut fs, &mut ws),
        )
        .unwrap();
        assert!(!fs.contains_key("/t1"));
        assert!(
            n.ingest("s1", "x", 1, &r, &[], &[], true, meta(&mut fs, &mut ws))
                .is_err(),
            "replaced"
        );
        n.ingest("s1", "y", 1, &r, &[], &[], true, meta(&mut fs, &mut ws))
            .unwrap();
        // A late first chunk from a deposed source leader must not reset it.
        assert!(n
            .ingest("s1", "z", 0, &r, &[], &[], false, meta(&mut fs, &mut ws))
            .is_err());
        assert!(fs.contains_key("/t2"));
        assert!(
            n.ingest("s2", "w", 0, &r, &[], &[], false, meta(&mut fs, &mut ws))
                .is_err(),
            "one at a time"
        );
    }

    #[test]
    fn test_abort_drops_the_received_range() {
        let r = range("/t", None);
        let mut fs = files(&["/a"]);
        let mut ws = BTreeMap::new();
        let mut n = RangeState::default();
        n.set_owned(vec![range("", Some("/m"))]).unwrap();
        assert!(n
            .ingest(
                "s1",
                "x",
                0,
                &range("/l", None),
                &[],
                &[],
                false,
                meta(&mut fs, &mut ws)
            )
            .is_err());
        n.ingest(
            "s1",
            "x",
            0,
            &r,
            &[file("/t1")],
            &[],
            true,
            meta(&mut fs, &mut ws),
        )
        .unwrap();
        n.drop_incoming("s1", meta(&mut fs, &mut ws));
        assert_eq!(fs.keys().collect::<Vec<_>>(), vec!["/a"]);
        assert!(n.accept("s1").is_err());
        assert!(n
            .ingest("s1", "x", 0, &r, &[], &[], true, meta(&mut fs, &mut ws))
            .is_err());
    }
}
