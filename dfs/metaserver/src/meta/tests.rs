use super::*;
use crate::dfs::write_precondition::Condition;
use raftstore::kv::MemKv;

/// A store with a clock and requests that are all different.
#[derive(Default)]
struct Store {
    kv: MemKv,
    now_ms: u64,
    seq: u64,
}

impl Store {
    fn run(&mut self, path: &str, op: Op) -> Answer {
        self.seq += 1;
        self.attempt(path, self.seq, op)
    }

    fn attempt(&mut self, path: &str, seq: u64, op: Op) -> Answer {
        let client = "c".to_string();
        let view = self.kv.now();
        let id = RequestId { client, stamp: seq };
        let (batch, answer) = evaluate(&view, path, &id, op, self.now_ms).unwrap();
        // One path's keys, so one range, and one latch.
        assert!(batch
            .ops
            .iter()
            .all(|(k, _)| k.starts_with(&path_key(path))));
        self.kv.apply(batch);
        answer
    }

    fn create(&mut self, path: &str, writer: &str) -> Answer {
        self.run(
            path,
            Op::Create {
                writer_id: writer.into(),
                ec: (0, 0),
                precondition: None,
            },
        )
    }

    fn put(&mut self, path: &str, writer: &str, precondition: Option<Condition>) -> Answer {
        self.create(path, writer).unwrap();
        let block_id = format!("{writer}-block");
        self.run(
            path,
            Op::Allocate {
                writer_id: writer.into(),
                block_id: block_id.clone(),
                locations: vec!["cs1".into(), "cs2".into()],
            },
        )
        .unwrap();
        self.run(path, complete(writer, &block_id, precondition))
    }

    fn file(&self, path: &str) -> Option<FileMetadata> {
        Reader(&self.kv.now()).file(path).unwrap()
    }

    /// What is garbage once no old version is kept.
    fn garbage(&self) -> Vec<String> {
        forget_old(&self.kv, "/f");
        // A few keys at a time, as a leader goes through its range.
        let (view, mut garbage, mut start) = (self.kv.now(), vec![], Some(vec![]));
        while let Some(from) = start {
            let (found, next) = Reader(&view).garbage(&from, 2).unwrap();
            garbage.extend(found);
            start = next;
        }
        let block = |k: &Key| k.rsplit(|b| *b == 0).next().unwrap()[1..].to_vec();
        garbage
            .iter()
            .map(|(k, _)| String::from_utf8(block(k)).unwrap())
            .collect()
    }
}

/// As a sweep does when old versions need not be kept any longer.
pub(super) fn forget_old(kv: &MemKv, path: &str) {
    for old in Reader(&kv.now()).old(path).unwrap() {
        let (path, generation) = (path.to_string(), old.version.generation);
        let forget = Step::Forget { path, generation };
        let (batch, _) = forget.evaluate(&kv.now(), 0).unwrap();
        kv.apply(batch);
    }
}

fn complete(writer: &str, block_id: &str, precondition: Option<Condition>) -> Op {
    Op::Complete {
        writer_id: writer.into(),
        size: 3,
        etag_md5: format!("etag-{writer}"),
        created_at_ms: 1,
        blocks: vec![BlockReport {
            block_id: block_id.into(),
            blake3: vec![1; 32],
            shard_blake3: vec![],
            actual_size: 3,
            locations: vec!["cs1".into()],
        }],
        precondition: precondition.map(|c| WritePrecondition { condition: Some(c) }),
        attributes: HashMap::from([("k".into(), "v".into())]),
    }
}

/// Seals an empty write.
fn seal(writer: &str, keys: &str) -> Op {
    Op::Seal {
        writer_id: writer.into(),
        size: 0,
        etag_md5: "e".into(),
        blocks: vec![],
        attributes: HashMap::from([("keys".into(), keys.into())]),
        part_of: String::new(),
    }
}

#[test]
fn a_write_shows_when_it_is_published_and_replaces_the_version_before() {
    let mut s = Store::default();
    s.create("/f", "w1").unwrap();
    assert_eq!(s.file("/f"), None, "staged");
    s.put("/f", "w1", None).unwrap();
    let first = s.file("/f").unwrap();
    assert_eq!((first.size, first.etag_md5.as_str()), (3, "etag-w1"));
    assert_eq!(
        first.blocks[0].locations,
        ["cs1"],
        "only what was acknowledged"
    );
    assert!(s.garbage().is_empty());

    s.put("/f", "w2", None).unwrap();
    let second = s.file("/f").unwrap();
    assert!(second.generation > first.generation);
    assert_eq!(s.garbage(), ["w1-block"]);
    // To complete it again, in another request, changes nothing.
    let again = s.run("/f", complete("w1", "w1-block", None));
    assert_eq!(again, Ok(Reply::Version(Box::new(first))));
    assert_eq!(s.file("/f"), Some(second.clone()));

    s.run("/f", Op::Delete).unwrap();
    assert_eq!(s.file("/f"), None);
    assert_eq!(s.garbage(), ["w1-block", "w2-block"]);
    assert!(s.run("/f", Op::Delete).is_err());
    // The clock stands still, yet the new version has a higher generation.
    s.put("/f", "w3", None).unwrap();
    assert!(s.file("/f").unwrap().generation > second.generation);
}

#[test]
fn versions_that_were_replaced_or_deleted_can_be_restored() {
    let mut s = Store::default();
    for writer in ["w1", "w2"] {
        s.now_ms += 10;
        s.put("/f", writer, None).unwrap();
    }
    s.run("/f", Op::Delete).unwrap();
    let old = |s: &Store| {
        let old = Reader(&s.kv.now()).old("/f").unwrap();
        old.into_iter()
            .map(|v| (v.version.etag_md5, v.version.generation))
            .collect::<Vec<_>>()
    };
    let kept = old(&s);
    let etags: Vec<_> = kept.iter().map(|v| v.0.as_str()).collect();
    assert_eq!(etags, ["etag-w1", "etag-w2"]);
    // Their blocks are no garbage, and new copies of them are recorded.
    let nothing = Reader(&s.kv.now()).garbage(b"", 99).unwrap().0;
    assert!(nothing.is_empty());
    let copied = change::Change::Copied {
        block_id: "w1-block".into(),
        version: 0,
        location: "cs9".into(),
        replaces: "cs1".into(),
    };
    let (batch, changed) = change::change(&s.kv.now(), "/f", copied).unwrap();
    assert!(matches!(changed, change::Changed::Replaced { .. }));
    s.kv.apply(batch);

    let restore = |generation| Op::Restore { generation };
    assert!(s.run("/f", restore(7)).is_err());
    s.run("/f", restore(kept[0].1)).unwrap();
    let file = s.file("/f").unwrap();
    assert_eq!(
        (file.etag_md5.as_str(), file.blocks[0].locations[0].as_str()),
        ("etag-w1", "cs9")
    );
    assert!(file.generation > kept[1].1, "it is a new version");
    assert_eq!(old(&s), kept[1..]);
    // What it replaces is kept in turn.
    s.run("/f", restore(kept[1].1)).unwrap();
    assert_eq!(s.file("/f").unwrap().etag_md5, "etag-w2");
    assert_eq!(old(&s), [("etag-w1".to_string(), file.generation)]);
    assert_eq!(s.garbage(), ["w1-block"], "once it is not kept any more");
}

#[test]
fn a_refused_write_changes_nothing_and_stays_refused() {
    let mut s = Store::default();
    let must_not_exist = || Some(Condition::MustNotExist(true));
    s.put("/f", "w1", must_not_exist()).unwrap();
    let before = s.file("/f");
    let refused = s.put("/f", "w2", must_not_exist());
    assert!(refused.unwrap_err().contains("already exists"));
    assert_eq!(s.file("/f"), before);
    let refusal = s.seq;
    // The write that was refused could be published now; its attempt was
    // answered, and gets the same answer.
    s.run("/f", Op::Delete).unwrap();
    let again = s.attempt("/f", refusal, complete("w2", "w2-block", must_not_exist()));
    assert!(again.unwrap_err().contains("already exists"));
    assert_eq!(s.file("/f"), None);

    // Reports that do not fit the write, and an abort.
    s.create("/f", "w3").unwrap();
    assert!(s.run("/f", complete("w3", "other", None)).is_err());
    s.run(
        "/f",
        Op::Abort {
            writer_id: "w2".into(),
            prefix: false,
        },
    )
    .unwrap();
    assert!(s.garbage().contains(&"w2-block".to_string()));
}

/// The arrays hold the keys that parts are encrypted with: a version without
/// them could not be read.
#[test]
fn a_file_has_a_limit_of_blocks() {
    let mut s = Store::default();
    // Two parts with just as many blocks together as a file may have.
    for (name, blocks) in [("part1", MAX_BLOCKS - 1), ("part2", 1)] {
        put_sealed(&mut s, name, blocks);
    }
    let compose = |s: &mut Store, writer: &str| {
        let part = |name: &str| crate::dfs::ComposePart {
            writer_id_prefix: name.into(),
            etag_md5: "e".into(),
        };
        let request = ComposeFileRequest {
            path: "/f".into(),
            writer_id: writer.into(),
            parts: vec![part("part1"), part("part2")],
            ..Default::default()
        };
        s.run("/f", Op::Compose(Box::new(request)))
    };
    compose(&mut s, "fits").unwrap();
    assert_eq!(s.file("/f").unwrap().blocks.len(), MAX_BLOCKS);

    // One more is refused, and the file stays as it was.
    for (name, blocks) in [("part1", MAX_BLOCKS), ("part2", 1)] {
        put_sealed(&mut s, name, blocks);
    }
    let refused = compose(&mut s, "too long").unwrap_err();
    assert!(refused.starts_with(TOO_MANY_BLOCKS), "{refused}");
    assert_eq!(s.file("/f").unwrap().writer_id, "fits");
}

#[test]
fn no_block_is_given_to_a_file_that_has_the_most() {
    let mut s = Store::default();
    put_write(&mut s, "w", MAX_BLOCKS - 1, false);
    let allocate = |s: &mut Store, block: &str| {
        s.run(
            "/f",
            Op::Allocate {
                writer_id: "w".into(),
                block_id: block.into(),
                locations: vec!["cs1".into()],
            },
        )
    };
    allocate(&mut s, "last").unwrap();
    let refused = allocate(&mut s, "one more").unwrap_err();
    assert!(refused.starts_with(TOO_MANY_BLOCKS), "{refused}");
}

/// Stages a write of `/f` that has `blocks` blocks already.
fn put_write(s: &mut Store, writer: &str, blocks: usize, sealed: bool) {
    let block = |n| BlockInfo {
        block_id: format!("{writer}-{n}"),
        ..Default::default()
    };
    let write = FileMetadata {
        path: "/f".into(),
        writer_id: writer.into(),
        blocks: (0..blocks).map(block).collect(),
        etag_md5: "e".into(),
        sealed,
        ..Default::default()
    };
    let mut batch = WriteBatch::default();
    put_staged(&mut batch, &write);
    s.kv.apply(batch);
}

fn put_sealed(s: &mut Store, writer: &str, blocks: usize) {
    put_write(s, writer, blocks, true);
}

#[test]
fn a_composition_is_refused_if_the_attributes_of_a_part_cannot_be_joined() {
    for (keys, joined) in [("[1]", Some("[1]")), ("1", None)] {
        let mut s = Store::default();
        s.create("/f", "part").unwrap();
        s.run("/f", seal("part", keys)).unwrap();
        let request = ComposeFileRequest {
            path: "/f".into(),
            parts: vec![crate::dfs::ComposePart {
                writer_id_prefix: "part".into(),
                etag_md5: "e".into(),
            }],
            concat_attributes: vec!["keys".into()],
            ..Default::default()
        };
        let composed = s.run("/f", Op::Compose(Box::new(request)));
        assert_eq!(composed.is_ok(), joined.is_some());
        let file = s.file("/f");
        let found = file.as_ref().map(|f| f.attributes["keys"].as_str());
        assert_eq!(found, joined);
    }
}

#[test]
fn a_transaction_holds_its_path() {
    let mut s = Store::default();
    s.put("/f", "w1", None).unwrap();
    s.create("/f", "w2").unwrap();
    let mut batch = WriteBatch::default();
    batch.put(key("/f", kind::LOCK, b"tx"), "");
    s.kv.apply(batch);
    for op in [
        Op::Delete,
        Op::Complete {
            writer_id: "w2".into(),
            size: 0,
            etag_md5: String::new(),
            created_at_ms: 0,
            blocks: vec![],
            precondition: None,
            attributes: HashMap::new(),
        },
    ] {
        assert_eq!(s.run("/f", op), Err(PATH_LOCKED_ERROR.to_string()));
    }
    // Not its neighbours.
    s.put("/f/g", "w3", None).unwrap();
    s.put("/e", "w4", None).unwrap();
}

#[test]
fn a_listing_has_published_files_in_the_order_of_their_paths() {
    let mut s = Store::default();
    let paths = ["/a", "/a!", "/a/1", "/a/2", "/ab", "/b"];
    for path in paths.iter().rev() {
        s.put(path, &format!("w{path}"), None).unwrap();
    }
    s.create("/a/0", "staged").unwrap();
    s.run("/a/1", Op::Delete).unwrap();
    let list = |prefix: &str, after: &str, limit: usize| -> Vec<String> {
        let files = Reader(&s.kv.now()).list(prefix, after, limit).unwrap();
        files.into_iter().map(|f| f.path).collect()
    };
    assert_eq!(list("", "", 9), ["/a", "/a!", "/a/2", "/ab", "/b"]);
    assert_eq!(list("/a/", "", 9), ["/a/2"]);
    assert_eq!(list("/a", "", 2), ["/a", "/a!"]);
    assert_eq!(list("/a", "/a!", 9), ["/a/2", "/ab"]);
    assert_eq!(list("/c", "", 9), [""; 0]);
}

#[test]
fn the_floor_ends_requests_and_their_records() {
    let mut s = Store::default();
    s.put("/f", "w1", None).unwrap();
    s.run("/f", Op::Delete).unwrap();
    let records = |s: &Store| expire(&s.kv.now(), "/f").unwrap().ops.len();
    assert_eq!(records(&s), 0);
    // Create, allocate and complete, of the stamps 1 to 3, and the deletion's
    // generation, which is 1, and that w1 was published. The deletion has the
    // stamp 4.
    s.kv.raise_floor(3);
    assert_eq!(records(&s), 5);
    let gone = expire(&s.kv.now(), "/f").unwrap();
    s.kv.apply(gone);
    assert_eq!(records(&s), 0);
    let late = |s: &mut Store, stamp| s.attempt("/f", stamp, Op::Delete);
    assert!(late(&mut s, 3).unwrap_err().starts_with(STALE_REQUEST));
    assert_eq!(late(&mut s, 4), Ok(Reply::Done), "its answer is kept");
    s.put("/f", "w2", None).unwrap();
    assert!(s.file("/f").unwrap().generation > 3);

    // A clock that was far ahead: nothing is above the floor, or breaks.
    s.kv.raise_floor(u64::MAX - 1);
    assert!(late(&mut s, 99).unwrap_err().starts_with(STALE_REQUEST));
    assert!(records(&s) > 0);
}

#[test]
fn a_path_has_no_zero_byte_and_is_not_empty() {
    let mut s = Store::default();
    assert!(s.create("/f\0g", "w").is_err());
    assert!(s.create("", "w").is_err());
}

/// The garbage is given out after its grace period, until it is reported as
/// collected. An upload in parts has a limit of its own.
#[tokio::test]
async fn a_sweep_gives_out_garbage_and_aborts_writes_that_are_left() {
    let mut s = Store::default();
    s.put("/f", "w1", None).unwrap();
    s.put("/f", "w2", None).unwrap();
    s.create("/f", "mpu:1:init").unwrap();
    s.run("/f", seal("mpu:1:init", "[]")).unwrap();
    s.create("/f", "mpu:1:00001:a").unwrap();
    s.create("/f", "lost").unwrap();
    let kv = Arc::new(std::mem::take(&mut s.kv));
    let local = step::Local::new(kv.clone());
    let sweep_with = |garbage_ms, staged_ms, upload_ms| {
        let limits = sweep::Limits {
            staged_ms,
            upload_ms,
            keep_ms: garbage_ms,
            garbage_ms,
            keys: 100,
        };
        let (kv, local) = (kv.clone(), local.clone());
        async move { sweep::sweep(&*kv, &local, b"", limits).await.unwrap() }
    };
    let sweep = |garbage_ms, staged_ms| sweep_with(garbage_ms, staged_ms, u64::MAX);
    let writers = || {
        let staged = Reader(&kv.now()).all_staged("/f", "").unwrap();
        staged.into_iter().map(|w| w.writer_id).collect::<Vec<_>>()
    };
    assert_eq!(sweep(u64::MAX, u64::MAX).await, sweep::Swept::default());
    assert_eq!(writers(), ["lost", "mpu:1:00001:a", "mpu:1:init"]);
    // The first one lets go of the old version.
    assert_eq!(sweep(1000, 1000).await, sweep::Swept::default());
    for _ in 0..2 {
        let swept = sweep(1000, 1000).await;
        let blocks: Vec<_> = swept.garbage.iter().map(|g| g.block_id.as_str()).collect();
        assert_eq!(blocks, ["w1-block"]);
        assert_eq!(swept.garbage[0].locations, ["cs1"]);
    }
    assert_eq!(writers(), ["mpu:1:init"], "a finished one stays");
    let block_ids = vec!["w1-block".to_string()];
    let (batch, _) =
        change::change(&kv.now(), "/f", change::Change::Collected { block_ids }).unwrap();
    kv.apply(batch);
    assert_eq!(sweep(1000, 1000).await, sweep::Swept::default());
    sweep_with(1000, u64::MAX, 1000).await;
    assert!(writers().is_empty(), "an abandoned upload");
}

/// An upload is told from others by its whole id.
#[test]
fn the_writes_of_an_upload_begin_alike() {
    use checks::upload_of;
    assert_eq!(upload_of("mpu:1:init"), Some("mpu:1:"));
    assert_eq!(upload_of("mpu:12:00001:a"), Some("mpu:12:"));
    for other in ["mpu:1", "w", "", "xmpu:1:init"] {
        assert_eq!(upload_of(other), None, "{other}");
    }
}

/// The age of an upload does not depend on the clocks of gateways.
#[test]
fn a_sealed_write_has_the_time_of_the_leader() {
    let mut s = Store::default();
    s.create("/f", "part").unwrap();
    s.now_ms = 7;
    s.run("/f", seal("part", "[]")).unwrap();
    let write = Reader(&s.kv.now()).staged("/f", "part").unwrap().unwrap();
    assert_eq!((write.sealed, write.created_at_ms), (true, 7));
}

/// Requests of several paths through `request`, over real Raft groups with a
/// split between the paths.
#[tokio::test(flavor = "multi_thread")]
async fn files_live_in_the_ranges_of_a_node() {
    use raftstore::multi::{node::MultiNode, node::Transport, MultiRaft, RangeMessage};
    use raftstore::range_disk::Bounds;
    struct Alone;
    impl Transport for Alone {
        fn send(&self, _: RangeMessage) {}
    }
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(rocksdb::DB::open_default(dir.path()).unwrap());
    let mut raft = MultiRaft::new(1, db, 1);
    let all = Bounds {
        start: vec![],
        end: None,
    };
    raft.open(1, all, &[1]).unwrap();
    let kv = Arc::new(MultiNode::start(raft, Alone).unwrap());
    let local = step::Local::new(kv.clone());
    let latches = &local.latches;
    let run = |path: &'static str, stamp: u64, op: Op| {
        let local = local.clone();
        async move {
            let client = "c".to_string();
            let id = RequestId { client, stamp };
            let path = path.to_string();
            let step = Step::Request { path, id, op };
            loop {
                match local.run(step.clone()).await {
                    Err(KvError::NotLeader(_)) => {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await
                    }
                    done => return step::answer(done.unwrap()).unwrap(),
                }
            }
        }
    };
    let create = |writer: &str| Op::Create {
        writer_id: writer.into(),
        ec: (0, 0),
        precondition: None,
    };
    let empty = |writer: &str| Op::Complete {
        writer_id: writer.into(),
        size: 0,
        etag_md5: writer.into(),
        created_at_ms: 0,
        blocks: vec![],
        precondition: None,
        attributes: HashMap::new(),
    };
    run("/a", 1, create("wa")).await.unwrap();
    run("/z", 1, create("wz")).await.unwrap();
    let published = run("/z", 2, empty("wz")).await;
    kv.raise_floor(b"/a".to_vec(), 1).await.unwrap();
    kv.split(b"/m".to_vec(), 2).await.unwrap();
    // The staged write and the answers went with their paths.
    run("/a", 2, empty("wa")).await.unwrap();
    assert_eq!(run("/z", 2, empty("wz")).await, published, "a late attempt");
    let late = run("/z", 1, Op::Delete).await;
    assert_eq!(late, Ok(Reply::Done), "the answer to the creation");
    for (path, range) in [("/a", 1), ("/z", 2)] {
        let (view, _) = kv.view(&[path_key(path)]).await.unwrap();
        assert_eq!(view.descriptor().range, range);
        assert_eq!(view.floor(), 1, "both have the floor");
        assert!(Reader(&view).file(path).unwrap().is_some());
    }
    // A rename to the other range, and one that another node has begun.
    let id = |stamp| RequestId {
        client: "r".into(),
        stamp,
    };
    run("/z", 3, Op::Delete).await.unwrap();
    let renamed = rename::rename(&local, "/a", "/z", &id(5)).await;
    assert!(matches!(renamed, Ok(Ok(Reply::Version(_)))), "{renamed:?}");
    let again = rename::rename(&local, "/a", "/z", &id(5)).await;
    assert_eq!(again, renamed);
    let keys = vec![path_key("/z")];
    let begun = update(
        &kv,
        latches,
        keys,
        move |view: &raftstore::range_disk::DiskView| rename::prepare(view, "/z", "/b", &id(6)),
    );
    let rename::Prepared::Locked(moving) = begun.await.unwrap() else {
        panic!("not locked");
    };
    let refused = run("/z", 7, Op::Delete).await;
    assert_eq!(refused, Err(PATH_LOCKED_ERROR.to_string()));
    let ended = rename::resolve(&local, "/z", &id(6), moving).await;
    assert!(ended.unwrap().is_ok());
    for (path, there) in [("/a", false), ("/z", false), ("/b", true)] {
        let (view, _) = kv.view(&[path_key(path)]).await.unwrap();
        assert_eq!(Reader(&view).file(path).unwrap().is_some(), there, "{path}");
        assert!(!Reader(&view).locked(path).unwrap());
    }
    // A listing, and the deletion of a bucket, over both ranges.
    let of = |name: &str| format!("w{name}");
    let paths = ["/k/.keep", "/k/1", "/n/1", "/q/1"];
    for (i, path) in paths.into_iter().enumerate() {
        run(path, 10 + i as u64, create(&of(path))).await.unwrap();
        run(path, 20 + i as u64, empty(&of(path))).await.unwrap();
    }
    let list = |prefix: &'static str, after: &'static str, limit| {
        let local = local.clone();
        async move {
            let files = super::list(&local, prefix, after, limit).await.unwrap();
            files.into_iter().map(|f| f.path).collect::<Vec<_>>()
        }
    };
    assert_eq!(
        list("/", "", 9).await,
        ["/b", "/k/.keep", "/k/1", "/n/1", "/q/1"]
    );
    assert_eq!(list("/", "/k/1", 1).await, ["/n/1"]);
    assert_eq!(list("/", "", 3).await, ["/b", "/k/.keep", "/k/1"]);
    // The bucket "/" with the marker in the first range.
    run("/b", 30, Op::Delete).await.unwrap();
    run("/k/1", 31, Op::Delete).await.unwrap();
    run("/n/1", 32, Op::Delete).await.unwrap();
    run("/n/2", 33, create("late")).await.unwrap();
    let delete = |stamp| bucket::delete(&local, "/k/.keep", "/", &[], id(stamp));
    let refused = delete(40).await.unwrap().unwrap_err();
    assert!(refused.contains("/q/1"), "{refused}");
    assert_eq!(delete(40).await.unwrap(), Err(refused), "the same request");
    run("/q/1", 41, Op::Delete).await.unwrap();
    run("/q/2", 42, create("late")).await.unwrap();
    assert_eq!(delete(43).await.unwrap(), Ok(Reply::Done));
    for path in ["/n/2", "/q/2"] {
        assert!(
            run(path, 44, empty("late")).await.is_err(),
            "it was aborted"
        );
    }
    assert_eq!(list("/", "", 9).await, [""; 0]);

    // Things left half way are ended by a sweep of each range.
    run("/a", 50, create("wa")).await.unwrap();
    run("/a", 51, empty("wa")).await.unwrap();
    run("/c", 52, create("lost")).await.unwrap();
    run("/y", 53, create("lost")).await.unwrap();
    run("/b2/.keep", 54, create("wb")).await.unwrap();
    run("/b2/.keep", 55, empty("wb")).await.unwrap();
    let keys = vec![path_key("/a")];
    let begun = update(
        &kv,
        latches,
        keys,
        move |view: &raftstore::range_disk::DiskView| rename::prepare(view, "/a", "/z", &id(56)),
    );
    assert!(matches!(begun.await, Ok(rename::Prepared::Locked(_))));
    let keys = vec![path_key("/b2/.keep")];
    let begun = update(
        &kv,
        latches,
        keys,
        move |view: &raftstore::range_disk::DiskView| {
            let prefix = "/b2/".to_string();
            bucket::close(
                view,
                "/b2/.keep",
                &bucket::Closing {
                    prefix,
                    with: vec![],
                },
                &id(57),
            )
        },
    );
    assert!(matches!(begun.await, Ok(bucket::Closed::Closing(_))));
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let limits = sweep::Limits {
        staged_ms: 0,
        upload_ms: 0,
        keep_ms: 0,
        garbage_ms: 0,
        keys: 3,
    };
    let sweep_all = || async {
        let mut pieces = 0;
        for start in ["", "/m"] {
            let mut from = Some(start.as_bytes().to_vec());
            while let Some(at) = from {
                let swept = sweep::sweep(&*kv, &local, &at, limits).await.unwrap();
                from = swept.next;
                pieces += 1;
            }
        }
        pieces
    };
    assert!(sweep_all().await > 4, "a few keys at a time");
    // A listing ends a rename, too, whose file it would show twice.
    // One is decided and not finished, and another goes back at once: also
    // when nobody has looked at the file in between.
    for (n, look) in [(58, true), (60, false)] {
        let (keys, id_of) = (vec![path_key("/z")], id(n));
        let begun = update(
            &kv,
            latches,
            keys,
            move |view: &raftstore::range_disk::DiskView| {
                rename::prepare(view, "/z", "/a2", &id_of)
            },
        );
        let Ok(rename::Prepared::Locked(moving)) = begun.await else {
            panic!("not locked");
        };
        let place = Step::Place {
            from: "/z".into(),
            id: id(n),
            moving,
            undecided: None,
        };
        local.run(place).await.unwrap();
        if look {
            assert_eq!(list("/", "", 9).await, ["/a2"]);
        }
        rename::rename(&local, "/a2", "/z", &id(n + 1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(list("/", "", 9).await, ["/z"]);
    }
    for path in ["/c", "/y"] {
        let (view, _) = kv.view(&[path_key(path)]).await.unwrap();
        assert!(Reader(&view).all_staged(path, "").unwrap().is_empty());
    }
    // Records go once the floor is above them, and decisions with them.
    for at in ["/a", "/z"] {
        let at = at.as_bytes().to_vec();
        kv.raise_floor(at, u64::MAX / 2).await.unwrap();
    }
    sweep_all().await;
    for (start, file) in [("", None), ("/m", Some("/z\0f"))] {
        let (view, _) = kv.view(&[start.as_bytes().to_vec()]).await.unwrap();
        let left = view.scan(start.as_bytes(), None, 99).unwrap();
        let left = left.iter().map(|(k, _)| std::str::from_utf8(k).unwrap());
        assert!(left.eq(file), "from {start:?}");
    }
}
