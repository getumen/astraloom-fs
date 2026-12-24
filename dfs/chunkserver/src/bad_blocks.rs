//! The copies on this server that failed verification, and which Masters have
//! acknowledged that they were told.
//!
//! A Master schedules a good copy only for the ranges that it leads, and only if
//! it knows. So each is told until it has answered, and one that is new is told
//! of all there are.

use std::collections::{HashMap, HashSet};

#[derive(Debug, Default)]
pub struct BadBlocks {
    bad: Vec<String>,
    told: HashMap<String, HashSet<String>>,
}

impl BadBlocks {
    /// The copy of the block is bad; also one that was good again since.
    pub fn found(&mut self, block_id: &str) {
        if !self.bad.iter().any(|b| b == block_id) {
            self.bad.push(block_id.to_string());
        }
    }

    /// The copy was made anew, or is gone.
    pub fn ended(&mut self, block_id: &str) {
        self.bad.retain(|b| b != block_id);
        for told in self.told.values_mut() {
            told.remove(block_id);
        }
    }

    pub fn all(&self) -> &[String] {
        &self.bad
    }

    /// What the Master at this address has not acknowledged.
    pub fn for_master(&self, master: &str) -> Vec<String> {
        let told = self.told.get(master);
        let new = |b: &&String| !told.is_some_and(|t| t.contains(*b));
        self.bad.iter().filter(new).cloned().collect()
    }

    /// The Master has answered a heartbeat with these.
    pub fn acknowledged(&mut self, master: &str, blocks: Vec<String>) {
        let bad: HashSet<&String> = self.bad.iter().collect();
        let blocks = blocks.into_iter().filter(|b| bad.contains(b));
        let told = self.told.entry(master.to_string()).or_default();
        told.extend(blocks.collect::<Vec<_>>());
    }

    /// The Master did not answer. If it was started again, or another one is
    /// there in its place, it knows of nothing.
    pub fn silent(&mut self, master: &str) {
        self.told.remove(master);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_master_is_told_until_it_answers() {
        let mut bad = BadBlocks::default();
        bad.found("x");
        bad.found("x");
        bad.found("y");
        assert_eq!(bad.for_master("m1"), ["x", "y"]);
        assert_eq!(bad.for_master("m1"), ["x", "y"], "not acknowledged");
        bad.acknowledged("m1", vec!["x".into()]);
        assert_eq!(bad.for_master("m1"), ["y"]);
        assert_eq!(bad.for_master("m2"), ["x", "y"], "a new one");
        bad.silent("m1");
        assert_eq!(bad.for_master("m1"), ["x", "y"], "it may have forgotten");
    }

    #[test]
    fn a_copy_that_is_bad_again_is_reported_again() {
        let mut bad = BadBlocks::default();
        bad.found("x");
        bad.acknowledged("m1", vec!["x".into()]);
        bad.ended("x");
        assert!(bad.all().is_empty());
        // An answer that comes late.
        bad.acknowledged("m1", vec!["x".into()]);
        bad.found("x");
        assert_eq!(bad.for_master("m1"), ["x"]);
    }
}
