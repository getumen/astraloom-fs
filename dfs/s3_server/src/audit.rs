use anyhow::Context;
use dfs_common::auth::audit::{AuditRecord, RECORDS_LOST};
use hmac::{Hmac, Mac};
use prometheus::{IntCounter, Registry};
use rocksdb::{ColumnFamilyDescriptor, DBCompressionType, Options, WriteBatch, DB};
use sha2::Sha256;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{self, Duration, Instant};
use tracing::{error, info, warn};

// Use HMAC-SHA256
type HmacSha256 = Hmac<Sha256>;

pub const CF_LOGS: &str = "logs";
pub const CF_IDX_USER: &str = "idx_user";
pub const CF_IDX_RESOURCE: &str = "idx_resource";

// Prometheus metrics for Audit Logging
pub static AUDIT_LOG_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    IntCounter::new(
        "audit_log_total",
        "Total number of audit logs sent to the logger",
    )
    .unwrap()
});
pub static AUDIT_LOG_DROPPED: LazyLock<IntCounter> = LazyLock::new(|| {
    IntCounter::new(
        "audit_log_dropped_total",
        "Total number of audit logs dropped due to full buffer",
    )
    .unwrap()
});
pub static AUDIT_LOG_FLUSH_ERRORS: LazyLock<IntCounter> = LazyLock::new(|| {
    IntCounter::new(
        "audit_log_flush_errors_total",
        "Total number of audit log flush failures",
    )
    .unwrap()
});

/// Records that wait for the worker. Those that find it full are counted, and
/// the log says how many are missing.
const QUEUE: usize = 10_000;
const FLUSH_EVERY: Duration = Duration::from_secs(5);
/// How often a write is tried when the gateway is to stop. Before that it is
/// tried until it succeeds.
const LAST_ATTEMPTS: u32 = 3;
/// Anybody can have a refusal recorded, so their records may not come as fast
/// as they are sent: this many at once, and then one a second. The others are
/// counted, as `RECORDS_LOST`.
const REFUSALS_AT_ONCE: f64 = 100.0;
const REFUSALS_A_SECOND: f64 = 1.0;
/// Bytes of a text that the caller chose.
const MAX_TEXT: usize = 512;
const MAX_RESOURCE: usize = 1536;

struct Allowance {
    left: f64,
    since: std::time::Instant,
}

impl Allowance {
    fn new(now: std::time::Instant) -> Self {
        Self {
            left: REFUSALS_AT_ONCE,
            since: now,
        }
    }

    fn take(&mut self, now: std::time::Instant) -> bool {
        let passed = now.saturating_duration_since(self.since).as_secs_f64();
        self.left = (self.left + passed * REFUSALS_A_SECOND).min(REFUSALS_AT_ONCE);
        self.since = now;
        let has = self.left >= 1.0;
        if has {
            self.left -= 1.0;
        }
        has
    }
}

fn cut(text: &mut String, max: usize) {
    if text.len() > max {
        let end = (0..=max).rev().find(|&i| text.is_char_boundary(i));
        text.truncate(end.unwrap_or(0));
    }
}

/// A record and the time in its key, which orders the log.
type Keyed = (u64, AuditRecord);

pub struct AuditLogger {
    tx: mpsc::Sender<AuditRecord>,
    /// How many records were dropped since the last batch.
    lost: Arc<AtomicU64>,
    refusals: std::sync::Mutex<Allowance>,
    stop: watch::Sender<bool>,
    /// The worker, and what deletes old records.
    tasks: tokio::sync::Mutex<Option<(JoinHandle<()>, JoinHandle<()>)>>,
    /// Held to keep RocksDB handle alive for the background worker task.
    #[allow(dead_code)]
    db: Arc<DB>,
}

/// Where the chain of hashes ends.
struct Chain {
    secret: String,
    last_hash: Option<String>,
    last_key_ts: u64,
}

impl Chain {
    /// Continues the chain in the log.
    fn recover(db: &DB, secret: String) -> anyhow::Result<Self> {
        let cf = db
            .cf_handle(CF_LOGS)
            .ok_or_else(|| anyhow::anyhow!("Missing CF logs"))?;
        let mut chain = Self {
            secret,
            last_hash: None,
            last_key_ts: 0,
        };
        if let Some(last) = db.iterator_cf(cf, rocksdb::IteratorMode::End).next() {
            let (key, record) = last?;
            let record: AuditRecord = serde_json::from_slice(&record)?;
            let ts = key.get(1..9).and_then(|ts| ts.try_into().ok());
            chain.last_key_ts =
                u64::from_be_bytes(ts.ok_or_else(|| anyhow::anyhow!("Malformed audit log key"))?);
            chain.last_hash = record.record_hash;
            info!(
                "The audit log continues after key time {}",
                chain.last_key_ts
            );
        }
        Ok(chain)
    }

    /// Links the records, in the order of their times. The time in the key of
    /// each is later than the one before, so the log has them in this order,
    /// too.
    fn seal(&mut self, mut records: Vec<AuditRecord>) -> Vec<Keyed> {
        records
            .sort_by(|a, b| (a.timestamp_ms, &a.request_id).cmp(&(b.timestamp_ms, &b.request_id)));
        let link = |mut record: AuditRecord| {
            self.last_key_ts = record.timestamp_ms.max(self.last_key_ts + 1);
            record.previous_hash = self.last_hash.take();
            record.record_hash = Some(AuditLogger::compute_hmac(&record, &self.secret));
            self.last_hash = record.record_hash.clone();
            (self.last_key_ts, record)
        };
        records.into_iter().map(link).collect()
    }
}

/// Writes the records, one batch after the other.
struct Worker<W> {
    write: Arc<W>,
    chain: Chain,
    batch_size: usize,
    lost: Arc<AtomicU64>,
    stop: watch::Receiver<bool>,
    stopping: bool,
}

impl<W: Fn(&[Keyed]) -> anyhow::Result<()> + Send + Sync + 'static> Worker<W> {
    async fn run(mut self, mut rx: mpsc::Receiver<AuditRecord>) {
        let mut open = true;
        while open {
            let mut batch = Vec::new();
            open = self.gather(&mut rx, &mut batch).await;
            let lost = self.lost.swap(0, Ordering::Relaxed);
            if lost > 0 {
                batch.push(records_lost(lost));
            }
            if !batch.is_empty() {
                let batch = self.chain.seal(batch);
                self.persist(batch).await;
            }
        }
        info!("The audit log is closed");
    }

    /// Waits for a batch. False when no record can follow.
    async fn gather(
        &mut self,
        rx: &mut mpsc::Receiver<AuditRecord>,
        batch: &mut Vec<AuditRecord>,
    ) -> bool {
        let deadline = Instant::now() + FLUSH_EVERY;
        while batch.len() < self.batch_size {
            if self.stopping {
                // Those in the queue still come.
                rx.close();
            }
            tokio::select! {
                record = rx.recv() => match record {
                    Some(record) => batch.push(record),
                    None => return false,
                },
                _ = self.stop.changed(), if !self.stopping => self.stopping = true,
                _ = time::sleep_until(deadline) => break,
            }
        }
        true
    }

    /// Writes the batch, however long that takes: without it the chain would
    /// not show that records are missing. What comes meanwhile waits in the
    /// queue.
    async fn persist(&mut self, batch: Vec<Keyed>) {
        let batch = Arc::new(batch);
        for attempt in 1.. {
            let (write, records) = (self.write.clone(), batch.clone());
            match tokio::task::spawn_blocking(move || write(&records)).await {
                Ok(Ok(())) => return,
                Ok(Err(e)) => error!("Writing the audit log failed (attempt {attempt}): {e:#}"),
                Err(e) => error!("Writing the audit log panicked (attempt {attempt}): {e}"),
            }
            AUDIT_LOG_FLUSH_ERRORS.inc();
            if self.stopping && attempt >= LAST_ATTEMPTS {
                error!("{} audit records are lost", batch.len());
                return;
            }
            let pause = Duration::from_millis(500 * u64::from(attempt.min(20)));
            tokio::select! {
                _ = time::sleep(pause) => {}
                _ = self.stop.changed(), if !self.stopping => self.stopping = true,
            }
        }
    }
}

/// Says in the log that `n` records are not in it.
fn records_lost(n: u64) -> AuditRecord {
    let now = chrono::Utc::now();
    AuditRecord {
        timestamp: now.to_rfc3339(),
        timestamp_ms: now.timestamp_millis() as u64,
        request_id: uuid::Uuid::new_v4().to_string(),
        remote_ip: String::new(),
        user_id: "s3-server".to_string(),
        role_arn: None,
        action: RECORDS_LOST.to_string(),
        resource: n.to_string(),
        status_code: 0,
        error_code: None,
        user_agent: None,
        duration_ms: None,
        previous_hash: None,
        record_hash: None,
    }
}

/// Only this user may read the log: it says who did what.
fn private_dir(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(path)
        .and_then(|()| std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)))
        .with_context(|| format!("The audit log directory {}", path.display()))
}

impl AuditLogger {
    pub fn new<P: AsRef<Path>>(
        db_path: P,
        retention_days: u32,
        batch_size: usize,
        hmac_secret: String,
    ) -> anyhow::Result<Self> {
        private_dir(db_path.as_ref())?;
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        // Use Zstd compression for high efficiency with JSON logs
        opts.set_compression_type(DBCompressionType::Zstd);

        let cf_logs = ColumnFamilyDescriptor::new(CF_LOGS, opts.clone());
        let cf_idx_user = ColumnFamilyDescriptor::new(CF_IDX_USER, opts.clone());
        let cf_idx_resource = ColumnFamilyDescriptor::new(CF_IDX_RESOURCE, opts.clone());

        let cfs = vec![
            ColumnFamilyDescriptor::new(rocksdb::DEFAULT_COLUMN_FAMILY_NAME, opts.clone()),
            cf_logs,
            cf_idx_user,
            cf_idx_resource,
        ];

        let db = Arc::new(DB::open_cf_descriptors(&opts, db_path, cfs)?);
        let (tx, rx) = mpsc::channel::<AuditRecord>(QUEUE);
        let (stop, stopped) = watch::channel(false);
        let lost = Arc::new(AtomicU64::new(0));
        let to = db.clone();
        let worker = Worker {
            write: Arc::new(move |records: &[Keyed]| Self::flush_batch(&to, records)),
            chain: Chain::recover(&db, hmac_secret)?,
            batch_size,
            lost: lost.clone(),
            stop: stopped,
            stopping: false,
        };
        let worker = tokio::spawn(worker.run(rx));

        // TTL cleanup task
        let db_cleanup = db.clone();
        let cleanup = tokio::spawn(async move {
            let start = Instant::now() + Duration::from_secs(3600);
            let mut cleanup_interval = time::interval_at(start, Duration::from_secs(3600));

            loop {
                cleanup_interval.tick().await;
                let db_ref = db_cleanup.clone();
                let days = retention_days;
                match tokio::task::spawn_blocking(move || Self::cleanup_old_logs(&db_ref, days))
                    .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => {
                        error!("Failed to cleanup old audit logs: {}", e);
                    }
                    Err(e) => {
                        error!("Cleanup task panicked: {}", e);
                    }
                }
            }
        });

        Ok(Self {
            tx,
            lost,
            refusals: std::sync::Mutex::new(Allowance::new(std::time::Instant::now())),
            stop,
            tasks: tokio::sync::Mutex::new(Some((worker, cleanup))),
            db,
        })
    }

    /// Writes what is queued. Records that come later are not taken.
    pub async fn close(&self) {
        let _ = self.stop.send(true);
        if let Some((worker, cleanup)) = self.tasks.lock().await.take() {
            cleanup.abort();
            let _ = cleanup.await;
            if let Err(e) = worker.await {
                error!("The audit log worker panicked: {e}");
            }
        }
    }

    /// Register audit-specific Prometheus metrics. Available for explicit registry setup.
    #[allow(dead_code)]
    pub fn register_metrics(registry: &Registry) -> anyhow::Result<()> {
        registry.register(Box::new(AUDIT_LOG_TOTAL.clone()))?;
        registry.register(Box::new(AUDIT_LOG_DROPPED.clone()))?;
        registry.register(Box::new(AUDIT_LOG_FLUSH_ERRORS.clone()))?;
        Ok(())
    }

    /// Records a refusal of somebody who has not shown who they are.
    pub fn log_refused(&self, record: AuditRecord) {
        let allowed = self
            .refusals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take(std::time::Instant::now());
        if allowed {
            self.log(record);
        } else {
            AUDIT_LOG_TOTAL.inc();
            AUDIT_LOG_DROPPED.inc();
            self.lost.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn log(&self, mut record: AuditRecord) {
        AUDIT_LOG_TOTAL.inc();
        cut(&mut record.user_id, MAX_TEXT);
        cut(&mut record.resource, MAX_RESOURCE);
        for text in [&mut record.user_agent, &mut record.role_arn]
            .into_iter()
            .flatten()
        {
            cut(text, MAX_TEXT);
        }
        if let Err(e) = self.tx.try_send(record) {
            AUDIT_LOG_DROPPED.inc();
            self.lost.fetch_add(1, Ordering::Relaxed);
            warn!("Audit log channel full or closed, dropping record: {}", e);
        }
    }

    /// Direct DB access for testing and audit log queries.
    #[allow(dead_code)]
    pub fn db(&self) -> &DB {
        &self.db
    }

    pub fn compute_hmac(record: &AuditRecord, secret: &str) -> String {
        let mut mac =
            HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC can take key of any size");

        // Canonical JSON serialization excluding hashes for tamper-evidence
        let mut rec_clone = record.clone();
        rec_clone.record_hash = None; // record_hash must not be tied into its own computation
        let payload = serde_json::to_string(&rec_clone).unwrap_or_default();

        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    fn extract_bucket_name(resource: &str) -> &str {
        let parts: Vec<&str> = resource.split(':').collect();
        let bucket_id = if let Some(&part) = parts.get(5) {
            part
        } else {
            resource
        };
        bucket_id.split('/').next().unwrap_or(bucket_id)
    }

    fn flush_batch(db: &DB, records: &[(u64, AuditRecord)]) -> anyhow::Result<()> {
        let mut batch = WriteBatch::default();
        let cf_logs = db
            .cf_handle(CF_LOGS)
            .ok_or_else(|| anyhow::anyhow!("Missing CF logs"))?;
        let cf_user = db
            .cf_handle(CF_IDX_USER)
            .ok_or_else(|| anyhow::anyhow!("Missing CF idx_user"))?;
        let cf_resource = db
            .cf_handle(CF_IDX_RESOURCE)
            .ok_or_else(|| anyhow::anyhow!("Missing CF idx_resource"))?;

        for (key_ts, record) in records {
            let ts_bytes = key_ts.to_be_bytes();
            let req_id_bytes = record.request_id.as_bytes();

            // 1. Primary Record Key (logs CF): :<ts_be>:<req_id>
            let mut key = Vec::with_capacity(1 + 8 + 1 + req_id_bytes.len());
            key.extend_from_slice(b":");
            key.extend_from_slice(&ts_bytes);
            key.extend_from_slice(b":");
            key.extend_from_slice(req_id_bytes);

            let val = serde_json::to_vec(record)?;
            batch.put_cf(cf_logs, &key, val);

            // 2. User Index: <user_id>:<ts_be>:<req_id> -> key
            let mut user_idx_key = Vec::with_capacity(32);
            user_idx_key.extend_from_slice(record.user_id.as_bytes());
            user_idx_key.extend_from_slice(b":");
            user_idx_key.extend_from_slice(&key);
            batch.put_cf(cf_user, user_idx_key, &key);

            // 3. Resource Index (bucket level): <bucket_name>:<ts_be>:<req_id> -> key
            let bucket_name = Self::extract_bucket_name(&record.resource);

            let mut res_idx_key = Vec::with_capacity(64);
            res_idx_key.extend_from_slice(bucket_name.as_bytes());
            res_idx_key.extend_from_slice(b":");
            res_idx_key.extend_from_slice(&key);
            batch.put_cf(cf_resource, res_idx_key, &key);
        }

        Ok(db.write(batch)?)
    }

    fn cleanup_old_logs(db: &DB, retention_days: u32) -> anyhow::Result<()> {
        let cutoff = chrono::Utc::now() - chrono::Duration::days(retention_days as i64);
        let cutoff_ms = cutoff.timestamp_millis();
        let ts_cutoff_bytes = cutoff_ms.to_be_bytes();

        let mut end_key = Vec::with_capacity(16);
        end_key.extend_from_slice(b":");
        end_key.extend_from_slice(&ts_cutoff_bytes);

        let cf_logs = db.cf_handle(CF_LOGS).unwrap();
        let cf_user = db.cf_handle(CF_IDX_USER).unwrap();
        let cf_resource = db.cf_handle(CF_IDX_RESOURCE).unwrap();

        let mut batch = rocksdb::WriteBatch::default();

        let mut iter_opts = rocksdb::ReadOptions::default();
        iter_opts.set_iterate_upper_bound(end_key.as_slice());
        let iter = db.iterator_cf_opt(cf_logs, iter_opts, rocksdb::IteratorMode::Start);

        let mut deleted_count = 0;
        for result in iter {
            let (key, val) = result?;

            if let Ok(record) = serde_json::from_slice::<AuditRecord>(&val) {
                // Delete user index
                let mut user_idx_key = Vec::with_capacity(32);
                user_idx_key.extend_from_slice(record.user_id.as_bytes());
                user_idx_key.extend_from_slice(b":");
                user_idx_key.extend_from_slice(&key);
                batch.delete_cf(cf_user, user_idx_key);

                // Delete resource index
                let bucket_name = Self::extract_bucket_name(&record.resource);

                let mut res_idx_key = Vec::with_capacity(64);
                res_idx_key.extend_from_slice(bucket_name.as_bytes());
                res_idx_key.extend_from_slice(b":");
                res_idx_key.extend_from_slice(&key);
                batch.delete_cf(cf_resource, res_idx_key);

                deleted_count += 1;

                // Avoid too large batches: Execute intermediate chunks if huge
                if deleted_count % 10000 == 0 {
                    db.write(std::mem::take(&mut batch))?;
                }
            }
        }

        // Finally range delete from the primary CF
        batch.delete_range_cf(cf_logs, b":".as_slice(), end_key.as_slice());
        db.write(batch)?;

        info!(
            "Cleaned up audit logs and indexes older than {} days (cutoff: {})",
            retention_days, cutoff
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_record(timestamp: &str, request_id: &str, user_id: &str) -> AuditRecord {
        let ts_ms = chrono::DateTime::parse_from_rfc3339(timestamp)
            .map(|dt| dt.timestamp_millis() as u64)
            .unwrap_or(0);
        AuditRecord {
            timestamp: timestamp.to_string(),
            timestamp_ms: ts_ms,
            request_id: request_id.to_string(),
            remote_ip: "127.0.0.1".to_string(),
            user_id: user_id.to_string(),
            role_arn: None,
            action: "s3:GetObject".to_string(),
            resource: "arn:dfs:s3:::test-bucket/key".to_string(),
            status_code: 200,
            error_code: None,
            user_agent: Some("test-agent".to_string()),
            duration_ms: Some(10),
            previous_hash: None,
            record_hash: None,
        }
    }

    #[test]
    fn refusals_are_recorded_at_a_bounded_rate() {
        let start = std::time::Instant::now();
        let mut allowance = Allowance::new(start);
        let at_once = (0..200).filter(|_| allowance.take(start)).count();
        assert_eq!(at_once, 100);
        let later = start + Duration::from_secs(3);
        assert_eq!((0..10).filter(|_| allowance.take(later)).count(), 3);
    }

    #[tokio::test]
    async fn a_flood_of_refusals_is_counted_and_long_texts_are_cut() {
        let tmp = tempfile::tempdir().unwrap();
        let logger = AuditLogger::new(tmp.path(), 30, 1000, "secret".to_string()).unwrap();
        for i in 0..300 {
            let mut record = make_record("2026-03-13T10:00:00+00:00", &format!("r{i}"), "a");
            record.user_agent = Some("é".repeat(10_000));
            logger.log_refused(record);
        }
        logger.close().await;
        let cf = logger.db.cf_handle(CF_LOGS).unwrap();
        let records: Vec<AuditRecord> = logger
            .db
            .iterator_cf(cf, rocksdb::IteratorMode::Start)
            .map(|r| serde_json::from_slice(&r.unwrap().1).unwrap())
            .collect();
        let (lost, kept): (Vec<_>, Vec<_>) = records.iter().partition(|r| r.action == RECORDS_LOST);
        assert!((100..110).contains(&kept.len()), "{}", kept.len());
        let counted: usize = lost
            .iter()
            .map(|r| r.resource.parse::<usize>().unwrap())
            .sum();
        assert_eq!(kept.len() + counted, 300);
        assert!(kept
            .iter()
            .all(|r| r.user_agent.as_ref().unwrap().len() <= 512));
    }

    #[tokio::test]
    async fn test_cf_write_and_secondary_index() {
        let tmp = tempfile::tempdir().unwrap();
        let db = AuditLogger::new(tmp.path(), 30, 10, "secret".to_string())
            .unwrap()
            .db;

        let record_1 = make_record("2026-03-13T10:00:00+00:00", "req1", "user-a");
        let record_2 = make_record("2026-03-13T11:00:00+00:00", "req2", "user-b");
        let record_3 = make_record("2026-03-13T12:00:00+00:00", "req3", "user-a");

        let records = vec![
            (record_1.timestamp_ms, record_1),
            (record_2.timestamp_ms, record_2),
            (record_3.timestamp_ms, record_3),
        ];

        AuditLogger::flush_batch(&db, &records).unwrap();

        let cf_user = db.cf_handle(CF_IDX_USER).unwrap();
        let cf_logs = db.cf_handle(CF_LOGS).unwrap();

        let prefix = b"user-a:";
        let iter = db.prefix_iterator_cf(cf_user, prefix);
        let mut found = Vec::new();
        for result in iter {
            let (key, primary_key) = result.unwrap();
            if !key.starts_with(prefix) {
                break;
            }
            let val = db.get_cf(cf_logs, primary_key).unwrap().unwrap();
            let record: AuditRecord = serde_json::from_slice(&val).unwrap();
            found.push(record.request_id);
        }
        assert_eq!(found, vec!["req1", "req3"]);

        let cf_resource = db.cf_handle(CF_IDX_RESOURCE).unwrap();
        let res_prefix = b"test-bucket:";
        let mut res_found = 0;
        let iter_res = db.prefix_iterator_cf(cf_resource, res_prefix);
        for result in iter_res {
            let (key, _) = result.unwrap();
            if key.starts_with(res_prefix) {
                res_found += 1;
            } else {
                break;
            }
        }
        assert_eq!(res_found, 3);
    }

    const SECRET: &str = "secret";

    /// All records of the log, whose chain has to be whole.
    fn verified(db: &DB) -> Vec<AuditRecord> {
        let cf = db.cf_handle(CF_LOGS).unwrap();
        let mut last = None;
        let entries = db.iterator_cf(cf, rocksdb::IteratorMode::Start);
        let entries = entries.map(|entry| {
            let (_, record) = entry.unwrap();
            let record: AuditRecord = serde_json::from_slice(&record).unwrap();
            assert_eq!(record.previous_hash, last, "{}", record.request_id);
            last = Some(AuditLogger::compute_hmac(&record, SECRET));
            assert_eq!(record.record_hash, last);
            record
        });
        entries.collect()
    }

    fn ids(records: &[AuditRecord]) -> Vec<&str> {
        records.iter().map(|r| r.request_id.as_str()).collect()
    }

    #[tokio::test]
    async fn the_chain_is_whole_when_batches_have_the_same_time() {
        let tmp = tempfile::tempdir().unwrap();
        let at = "2026-03-13T10:00:00+00:00";
        for id in ["c", "a"] {
            let log = AuditLogger::new(tmp.path(), 30, 1, SECRET.to_string()).unwrap();
            log.log(make_record(at, id, "u"));
            log.log(make_record(at, "b", "u"));
            log.close().await;
        }
        let log = AuditLogger::new(tmp.path(), 30, 1, SECRET.to_string()).unwrap();
        assert_eq!(ids(&verified(log.db())), ["c", "b", "a", "b"]);
    }

    #[tokio::test]
    async fn closing_writes_what_is_queued() {
        let tmp = tempfile::tempdir().unwrap();
        let log = AuditLogger::new(tmp.path(), 30, 100, SECRET.to_string()).unwrap();
        for i in 0..250 {
            log.log(make_record(
                "2026-03-13T10:00:00+00:00",
                &format!("{i:03}"),
                "u",
            ));
        }
        log.close().await;
        assert_eq!(verified(log.db()).len(), 250);
    }

    #[tokio::test]
    async fn the_log_says_how_many_records_are_missing() {
        let tmp = tempfile::tempdir().unwrap();
        let log = AuditLogger::new(tmp.path(), 30, 100, SECRET.to_string()).unwrap();
        // The worker does not run before the first await.
        for i in 0..QUEUE + 7 {
            log.log(make_record(
                "2026-03-13T10:00:00+00:00",
                &i.to_string(),
                "u",
            ));
        }
        log.close().await;
        let records = verified(log.db());
        assert_eq!(records.len(), QUEUE + 1);
        let gap: Vec<_> = records
            .iter()
            .filter(|r| r.action == RECORDS_LOST)
            .collect();
        assert_eq!(gap.len(), 1);
        assert_eq!(gap[0].resource, "7");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_write_is_repeated_until_it_succeeds() {
        let tmp = tempfile::tempdir().unwrap();
        let log = AuditLogger::new(tmp.path(), 30, 1, SECRET.to_string()).unwrap();
        let (tx, rx) = mpsc::channel(10);
        let (stop, stopped) = watch::channel(false);
        let failures = AtomicU64::new(5);
        let to = log.db.clone();
        let write = move |records: &[Keyed]| {
            let left = failures.load(Ordering::Relaxed);
            if left > 0 {
                failures.store(left - 1, Ordering::Relaxed);
                anyhow::bail!("no space left");
            }
            AuditLogger::flush_batch(&to, records)
        };
        let worker = Worker {
            write: Arc::new(write),
            chain: Chain::recover(&log.db, SECRET.to_string()).unwrap(),
            batch_size: 1,
            lost: Arc::default(),
            stop: stopped,
            stopping: false,
        };
        let worker = tokio::spawn(worker.run(rx));
        for id in ["1", "2"] {
            let record = make_record("2026-03-13T10:00:00+00:00", id, "u");
            tx.send(record).await.unwrap();
        }
        drop(tx);
        worker.await.unwrap();
        drop(stop);
        assert_eq!(ids(&verified(&log.db)), ["1", "2"]);
    }

    #[tokio::test]
    async fn only_the_owner_may_read_the_log() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("audit");
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        let _log = AuditLogger::new(&dir, 30, 1, SECRET.to_string()).unwrap();
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
    }
}
