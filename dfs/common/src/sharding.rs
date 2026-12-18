use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// ShardId is a unique identifier for a Raft Group (Shard).
pub type ShardId = String;

/// A key range `[start, end)`; `end == None` means unbounded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyRange {
    pub start: String,
    pub end: Option<String>,
}

impl KeyRange {
    pub fn contains(&self, key: &str) -> bool {
        key >= self.start.as_str() && self.end.as_deref().is_none_or(|end| key < end)
    }
}

/// Maps file paths to shards by lexicographic key ranges.
///
/// Each range starts at a key in `starts` and ends where the next one begins.
/// Once a layout is set the first range starts at "", so every key has an
/// owner. A registered shard that owns no range is a standby: a split can
/// move a range to it.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ShardMap {
    starts: BTreeMap<String, ShardId>,
    shard_peers: HashMap<ShardId, Vec<String>>,
}

impl ShardMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds a map from range starts (one must be "") and shard peers.
    pub fn from_parts(
        starts: BTreeMap<String, ShardId>,
        shard_peers: HashMap<ShardId, Vec<String>>,
    ) -> Result<Self, String> {
        if !starts.is_empty() && !starts.contains_key("") {
            return Err("the first range must start at \"\"".to_string());
        }
        if let Some(shard) = starts.values().find(|s| !shard_peers.contains_key(*s)) {
            return Err(format!("range owner {} is not a registered shard", shard));
        }
        Ok(Self {
            starts,
            shard_peers,
        })
    }

    /// Registers a shard (initially a standby) or replaces its peers.
    pub fn add_shard(&mut self, shard_id: ShardId, peers: Vec<String>) {
        self.shard_peers.insert(shard_id, peers);
    }

    pub fn has_shard(&self, shard_id: &str) -> bool {
        self.shard_peers.contains_key(shard_id)
    }

    /// Whether any range is assigned yet.
    pub fn has_layout(&self) -> bool {
        !self.starts.is_empty()
    }

    /// Sets the initial layout. Fails if one is already set.
    pub fn set_layout(&mut self, starts: BTreeMap<String, ShardId>) -> Result<(), String> {
        if self.has_layout() {
            return Err("the layout is already set".to_string());
        }
        let map = Self::from_parts(starts, self.shard_peers.clone())?;
        if !map.has_layout() {
            return Err("the layout is empty".to_string());
        }
        self.starts = map.starts;
        Ok(())
    }

    /// The shard responsible for `key`.
    pub fn get_shard(&self, key: &str) -> Option<ShardId> {
        self.starts
            .range::<str, _>((std::ops::Bound::Unbounded, std::ops::Bound::Included(key)))
            .next_back()
            .map(|(_, shard)| shard.clone())
    }

    /// The range that contains `key`, and its owner.
    pub fn range_containing(&self, key: &str) -> Option<(ShardId, KeyRange)> {
        use std::ops::Bound::{Excluded, Unbounded};
        let (start, shard) = self
            .starts
            .range::<str, _>((std::ops::Bound::Unbounded, std::ops::Bound::Included(key)))
            .next_back()?;
        let end = self
            .starts
            .range::<str, _>((Excluded(start.as_str()), Unbounded))
            .next()
            .map(|(k, _)| k.clone());
        Some((
            shard.clone(),
            KeyRange {
                start: start.clone(),
                end,
            },
        ))
    }

    /// Ranges owned by `shard_id`, in key order.
    pub fn ranges_of(&self, shard_id: &str) -> Vec<KeyRange> {
        self.starts
            .iter()
            .filter(|(_, s)| *s == shard_id)
            .filter_map(|(start, _)| self.range_containing(start).map(|(_, r)| r))
            .collect()
    }

    /// Moves `[split_key, end of its range)` from `source` to `target`.
    pub fn split(&mut self, split_key: &str, source: &str, target: &str) -> Result<(), String> {
        let (owner, range) = self
            .range_containing(split_key)
            .ok_or_else(|| "no layout".to_string())?;
        if owner != source {
            return Err(format!(
                "{} is owned by {}, not {}",
                split_key, owner, source
            ));
        }
        if range.start == split_key {
            return Err(format!("{} already starts a range", split_key));
        }
        if !self.has_shard(target) {
            return Err(format!("{} is not a registered shard", target));
        }
        self.starts
            .insert(split_key.to_string(), target.to_string());
        Ok(())
    }

    /// Range starts and their owners.
    pub fn range_starts(&self) -> &BTreeMap<String, ShardId> {
        &self.starts
    }

    pub fn get_all_shards(&self) -> Vec<ShardId> {
        let mut shards: Vec<ShardId> = self.shard_peers.keys().cloned().collect();
        shards.sort();
        shards
    }

    /// Registered shards that own no range.
    pub fn standby_shards(&self) -> Vec<ShardId> {
        self.get_all_shards()
            .into_iter()
            .filter(|s| !self.starts.values().any(|owner| owner == s))
            .collect()
    }

    pub fn get_shard_peers(&self, shard_id: &str) -> Option<Vec<String>> {
        self.shard_peers.get(shard_id).cloned()
    }

    pub fn shard_peers(&self) -> &HashMap<ShardId, Vec<String>> {
        &self.shard_peers
    }

    /// All master addresses across all shards.
    pub fn get_all_masters(&self) -> Vec<String> {
        let mut masters: Vec<String> = self.shard_peers.values().flatten().cloned().collect();
        masters.sort();
        masters.dedup();
        masters
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn two_shards() -> ShardMap {
        let mut map = ShardMap::new();
        map.add_shard("shard-1".into(), vec!["a".into()]);
        map.add_shard("shard-2".into(), vec!["b".into()]);
        map.add_shard("shard-3".into(), vec!["c".into()]);
        map.set_layout(BTreeMap::from([
            ("".into(), "shard-1".into()),
            ("/m".into(), "shard-2".into()),
        ]))
        .unwrap();
        map
    }

    #[test]
    fn test_ranges_route_by_start() {
        let map = two_shards();
        assert_eq!(map.get_shard("").unwrap(), "shard-1");
        assert_eq!(map.get_shard("/apple").unwrap(), "shard-1");
        assert_eq!(map.get_shard("/m").unwrap(), "shard-2");
        assert_eq!(map.get_shard("/zebra").unwrap(), "shard-2");
        assert_eq!(map.standby_shards(), vec!["shard-3".to_string()]);
        assert_eq!(
            map.ranges_of("shard-1"),
            vec![KeyRange {
                start: "".into(),
                end: Some("/m".into())
            }]
        );
    }

    #[test]
    fn test_split_moves_the_upper_part_of_a_range() {
        let mut map = two_shards();
        assert!(
            map.split("/t", "shard-1", "shard-3").is_err(),
            "not the owner"
        );
        assert!(
            map.split("/m", "shard-2", "shard-3").is_err(),
            "already a start"
        );
        assert!(
            map.split("/t", "shard-2", "shard-9").is_err(),
            "unknown target"
        );
        map.split("/t", "shard-2", "shard-3").unwrap();
        assert_eq!(map.get_shard("/s").unwrap(), "shard-2");
        assert_eq!(map.get_shard("/t").unwrap(), "shard-3");
        assert_eq!(map.get_shard("/zz").unwrap(), "shard-3");
        assert_eq!(
            map.ranges_of("shard-2"),
            vec![KeyRange {
                start: "/m".into(),
                end: Some("/t".into())
            }]
        );
        assert!(map.standby_shards().is_empty());
    }

    #[test]
    fn test_layout_is_set_once_and_must_cover_everything() {
        let mut map = ShardMap::new();
        map.add_shard("shard-1".into(), vec![]);
        assert!(map.get_shard("/a").is_none());
        assert!(map
            .set_layout(BTreeMap::from([("/a".into(), "shard-1".into())]))
            .is_err());
        assert!(map
            .set_layout(BTreeMap::from([("".into(), "shard-9".into())]))
            .is_err());
        map.set_layout(BTreeMap::from([("".into(), "shard-1".into())]))
            .unwrap();
        assert!(map
            .set_layout(BTreeMap::from([("".into(), "shard-1".into())]))
            .is_err());
    }
}
