//! Checks cross-shard rename with lost replies, crashes and recovery against
//! formal/tla/Rename.tla (Rename.cfg: one rename of a file to an empty
//! destination; NoDataLoss). With CONFORMANCE_FULL, two faults (crashes or
//! failures mid-request) and two UNKNOWN inquiries before the participant
//! presumes abort (the code allows MAX_INQUIRY_RETRIES; more UNKNOWN answers
//! only raise a counter); without it, no such fault and one inquiry. Lost
//! requests and replies are not bounded.
//!
//! The source shard A (the coordinator) and the destination shard B (the
//! participant) are MasterStates driven by `apply_master_command`. Every
//! step is one Raft entry, or one read of Raft state, of a process of the
//! real code, in that process's order:
//!
//! - the rename handler on A: CreateTransactionRecord
//!   (`TransactionRecord::new_rename`), UpdateTransactionState(Prepared),
//!   and if A's record is then prepared PrepareTransaction to B; on success
//!   CommitTransaction to B, and on its success
//!   ApplyTransactionOperation(Delete), Committed and SetParticipantAcked on
//!   A, then it replies success if A's record is committed; on a failed prepare
//!   AbortTransaction to B, then Aborted on A; on a failed commit it replies
//!   failure and leaves the record to recovery. The test builds these
//!   entries the way the handler does;
//! - B's PrepareTransaction (`existing_prepare_reply`, then
//!   CreateTransactionRecord with `TransactionRecord::new_participant`),
//!   CommitTransaction (`commit_check`, then ApplyTransactionOperation and
//!   Committed as separate entries, then the `CommitCheck::reply` of the
//!   record's state) and AbortTransaction (Aborted) handlers, and A's
//!   InquireTransaction (Aborted for an undecided record, then
//!   `inquiry_status`);
//! - A's recovery task: `transactions_to_recover`, CommitTransaction to B,
//!   and the entries of `TransactionRecord::recovery_commands` if B
//!   committed, of `recovery_refused_commands` if B refused, for the record
//!   it read;
//! - the cleanup task on each shard: `cleanup_actions` (Abort proposes
//!   `cleanup_abort_command`; Inquire asks A and proposes
//!   `TransactionRecord::inquiry_commands` for B's record as read).
//!
//! Faults: a request or a reply can be lost (the caller sees a failure); a
//! caller can see a failure while its request is still being served; a
//! shard can crash, which stops the processes on it (the rename handler
//! for good, the periodic tasks restart from Raft state) and the handlers
//! serving their requests or running there, but keeps its Raft state. The
//! tasks may run at any time: every record counts as timed out (10 s), and
//! none as stale (1 h), so records are never garbage collected.
//!
//! Model to code:
//! - CoordinatorPrepare: UpdateTransactionState(Prepared) on A;
//! - ParticipantPrepare: B's CreateTransactionRecord;
//! - ParticipantCommit: B's ApplyTransactionOperation(Create) and Committed,
//!   by CommitTransaction from the handler or from recovery, or by B's
//!   cleanup after an inquiry answered COMMITTED;
//! - ReceiveReply, LoseReply: a CommitTransaction reply received or lost;
//! - DeleteSource: ApplyTransactionOperation(Delete) on A, by the handler or
//!   by recovery, after a successful CommitTransaction reply;
//! - Finish: Committed (and SetParticipantAcked) on A;
//! - Crash: a crash of A or of B, or a failed RPC;
//! - Abort: Aborted on A by the handler after a failed prepare, or by
//!   recovery after B refused its commit.
//!
//! The code has steps the model lacks: the participant aborts (by
//! AbortTransaction, or by its cleanup after an inquiry answered ABORTED or
//! too many UNKNOWN), the cleanup aborts a pending coordinator record, and
//! CommitTransaction is three steps (a check, then two Raft entries) rather
//! than one, so an abort can land between its check and its apply. The
//! model's ParticipantCommit is atomic and its participant never aborts.
//!
//! Checked on every reachable state: NoDataLoss (the source or the
//! destination holds the file); a rename that replied success has deleted
//! the source and created the destination; and termination: from every
//! reachable state, steps without faults reach a state where neither record
//! is pending or prepared and A's committed record is acknowledged.
//!
//! The test found three bugs, now fixed: CommitTransaction replied success
//! although an abort had landed between its check and its apply (data
//! loss: recovery deleted the source); the cleanup's abort of a pending
//! record landed after the handler prepared it, and the handler replied
//! success with the source in place; and a coordinator record whose
//! participant never prepared or presumed abort stayed prepared forever.
//! Now CommitTransaction answers with the record's state after its entries
//! (`CommitCheck::reply`), the cleanup's abort applies only to a record
//! still pending (`cleanup_abort_command`, `only_from`), the handler checks
//! its record after MarkPrepared and before replying success, and recovery
//! aborts a prepared record whose participant refuses the commit
//! (`recovery_refused_commands`).
//!
//! Not covered: more than one rename (rename_conformance.rs), leader changes
//! within a shard other than as crashes, garbage collection of records,
//! same-shard renames, and real time (timeouts are nondeterministic).

use crate::dfs::FileMetadata;
use crate::master::{
    CleanupAction, CommitCheck, CommitReply, MasterState, TransactionRecord, TxOpType, TxOperation,
    TxState,
};
use crate::simple_raft::{apply_master_command, MasterCommand};
use std::collections::{HashMap, VecDeque};

const SRC: &str = "/a/file";
const DST: &str = "/z/file";
const TX: &str = "t1";

/// The fault budget (crashes and mid-request failures) and the number of
/// UNKNOWN inquiries a participant accepts: the full bounds or smaller.
fn bounds() -> (u8, u32) {
    if crate::conformance_full() {
        (2, 2)
    } else {
        (0, 1)
    }
}

/// A time at which every record of the run is timed out but not stale.
fn later() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 11_000
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Prepare,
    Commit,
    Abort,
    Inquire,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    Success(bool),
    Commit(CommitReply),
    Status(&'static str),
}

/// The server side of one RPC.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
enum Srv {
    /// The request is in flight.
    Unsent,
    /// The handler is at `step`; a CommitTransaction carries its operation.
    Running(u8, Option<TxOperation>),
    /// The reply is in flight.
    Replied(Answer),
}

#[derive(Clone, Debug)]
struct Call {
    kind: Kind,
    srv: Srv,
}

impl Call {
    fn new(kind: Kind) -> Self {
        Call {
            kind,
            srv: Srv::Unsent,
        }
    }

    /// Whether it is served by a handler on A (else on B).
    fn on_a(&self) -> bool {
        self.kind == Kind::Inquire
    }

    fn summary(&self) -> String {
        match &self.srv {
            Srv::Unsent => format!("{:?}/sent", self.kind),
            Srv::Running(step, _) => format!("{:?}/{}", self.kind, step),
            Srv::Replied(a) => format!("{:?}/{:?}", self.kind, a),
        }
    }
}

/// The rename handler on A.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum H {
    Begin,
    MarkPrepared,
    WaitPrepare,
    WaitAbort,
    AbortLocal,
    Decide,
    WaitCommit,
    DeleteSource,
    Ack,
    Done(bool),
    Crashed,
}

/// A periodic task: recovery on A, cleanup on A or on B.
#[derive(Clone, Debug)]
enum Task {
    Idle,
    /// Waiting for the reply to its RPC about the record as it read it.
    Wait(TransactionRecord),
    /// Proposing `commands[next..]`.
    Propose(Vec<MasterCommand>, usize),
}

impl Task {
    fn summary(&self) -> String {
        match self {
            Task::Idle => "idle".into(),
            Task::Wait(r) => format!("wait {:?}/{}", r.state, r.inquiry_count),
            Task::Propose(cmds, next) => format!(
                "{:?}",
                cmds[*next..]
                    .iter()
                    .map(command_summary)
                    .collect::<Vec<_>>()
            ),
        }
    }
}

fn command_summary(cmd: &MasterCommand) -> String {
    match cmd {
        MasterCommand::UpdateTransactionState {
            new_state,
            only_from: None,
            ..
        } => format!("{:?}", new_state),
        MasterCommand::UpdateTransactionState {
            new_state,
            only_from: Some(from),
            ..
        } => format!("{:?}<-{:?}", new_state, from),
        MasterCommand::ApplyTransactionOperation { operation, .. } => {
            format!("apply {}", operation.op_type.path())
        }
        MasterCommand::SetParticipantAcked { .. } => "ack".into(),
        MasterCommand::IncrementInquiryCount { .. } => "inquiry+1".into(),
        other => format!("{:?}", other),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Caller {
    Handler,
    Recovery,
    CleanupB,
}

#[derive(Clone)]
struct World {
    a: MasterState,
    b: MasterState,
    h: H,
    h_call: Option<Call>,
    recovery: Task,
    recovery_call: Option<Call>,
    cleanup_a: Task,
    cleanup_b: Task,
    cleanup_b_call: Option<Call>,
    /// Handlers still serving a request whose caller is gone.
    orphans: Vec<Call>,
    faults: u8,
    max_inquiries: u32,
    now: u64,
}

fn shard(id: &str) -> MasterState {
    let mut s = MasterState {
        shard_id: id.into(),
        ..Default::default()
    };
    s.ranges
        .set_owned(vec![dfs_common::sharding::KeyRange {
            start: String::new(),
            end: None,
        }])
        .unwrap();
    s
}

fn has_file(state: &MasterState, path: &str) -> bool {
    state.files.get(path).is_some_and(|f| f.etag_md5 == "v1")
}

fn record_summary(state: &MasterState) -> String {
    state
        .transaction_records
        .get(TX)
        .map(|r| {
            format!(
                "{:?}/{}/{}/{}",
                r.state, r.applied, r.participant_acked, r.inquiry_count
            )
        })
        .unwrap_or_default()
}

fn state_of(state: &MasterState) -> Option<TxState> {
    state.transaction_records.get(TX).map(|r| r.state.clone())
}

fn update(state: &mut MasterState, new_state: TxState) {
    apply_master_command(
        state,
        &MasterCommand::UpdateTransactionState {
            tx_id: TX.into(),
            new_state,
            only_from: None,
        },
    );
}

impl World {
    fn new(max_inquiries: u32) -> Self {
        let mut a = shard("A");
        a.files.insert(
            SRC.into(),
            FileMetadata {
                path: SRC.into(),
                etag_md5: "v1".into(),
                ..Default::default()
            },
        );
        World {
            a,
            b: shard("B"),
            h: H::Begin,
            h_call: None,
            recovery: Task::Idle,
            recovery_call: None,
            cleanup_a: Task::Idle,
            cleanup_b: Task::Idle,
            cleanup_b_call: None,
            orphans: vec![],
            faults: 0,
            max_inquiries,
            now: later(),
        }
    }

    fn fingerprint(&self) -> String {
        let call = |c: &Option<Call>| c.as_ref().map(Call::summary).unwrap_or_default();
        let mut orphans: Vec<String> = self.orphans.iter().map(Call::summary).collect();
        orphans.sort();
        format!(
            "{}{}|{}|{}|{:?} {}|{} {}|{}|{} {}|{:?}|{}",
            u8::from(has_file(&self.a, SRC)),
            u8::from(has_file(&self.b, DST)),
            record_summary(&self.a),
            record_summary(&self.b),
            self.h,
            call(&self.h_call),
            self.recovery.summary(),
            call(&self.recovery_call),
            self.cleanup_a.summary(),
            self.cleanup_b.summary(),
            call(&self.cleanup_b_call),
            orphans,
            self.faults
        )
    }

    fn call(&self, caller: Caller) -> &Option<Call> {
        match caller {
            Caller::Handler => &self.h_call,
            Caller::Recovery => &self.recovery_call,
            Caller::CleanupB => &self.cleanup_b_call,
        }
    }

    fn call_mut(&mut self, caller: Caller) -> &mut Option<Call> {
        match caller {
            Caller::Handler => &mut self.h_call,
            Caller::Recovery => &mut self.recovery_call,
            Caller::CleanupB => &mut self.cleanup_b_call,
        }
    }

    /// The handler's next local step, if it has one.
    fn step_handler(&mut self) -> bool {
        match self.h {
            H::Begin => {
                let Some(source) = self.a.files.get(SRC).cloned() else {
                    self.h = H::Done(false);
                    return true;
                };
                let mut dest = source;
                dest.path = DST.into();
                apply_master_command(
                    &mut self.a,
                    &MasterCommand::CreateTransactionRecord {
                        record: TransactionRecord::new_rename(
                            TX.into(),
                            SRC.into(),
                            DST.into(),
                            "A".into(),
                            "B".into(),
                            dest,
                        ),
                    },
                );
                self.h = match self.a.op_outcomes.take(TX) {
                    Some(Ok(())) => H::MarkPrepared,
                    _ => H::Done(false),
                };
            }
            H::MarkPrepared => {
                update(&mut self.a, TxState::Prepared);
                if state_of(&self.a) == Some(TxState::Prepared) {
                    self.h_call = Some(Call::new(Kind::Prepare));
                    self.h = H::WaitPrepare;
                } else {
                    self.h = H::Done(false);
                }
            }
            H::AbortLocal => {
                apply_master_command(
                    &mut self.a,
                    &MasterCommand::UpdateTransactionState {
                        tx_id: TX.into(),
                        new_state: TxState::Aborted,
                        only_from: Some(TxState::Prepared),
                    },
                );
                self.h_call = Some(Call::new(Kind::Abort));
                self.h = H::WaitAbort;
            }
            H::Decide => {
                apply_master_command(
                    &mut self.a,
                    &MasterCommand::UpdateTransactionState {
                        tx_id: TX.into(),
                        new_state: TxState::CommitDecided,
                        only_from: Some(TxState::Prepared),
                    },
                );
                if state_of(&self.a) == Some(TxState::CommitDecided) {
                    self.h_call = Some(Call::new(Kind::Commit));
                    self.h = H::WaitCommit;
                } else {
                    self.h = H::Done(false);
                }
            }
            H::DeleteSource => {
                apply_master_command(
                    &mut self.a,
                    &MasterCommand::ApplyTransactionOperation {
                        tx_id: TX.into(),
                        operation: TxOperation {
                            shard_id: "A".into(),
                            op_type: TxOpType::Delete { path: SRC.into() },
                        },
                    },
                );
                self.h = if state_of(&self.a) == Some(TxState::Committed) {
                    H::Ack
                } else {
                    H::Done(false)
                };
            }
            H::Ack => {
                apply_master_command(
                    &mut self.a,
                    &MasterCommand::SetParticipantAcked { tx_id: TX.into() },
                );
                self.h = H::Done(state_of(&self.a) == Some(TxState::Committed));
            }
            H::WaitPrepare | H::WaitAbort | H::WaitCommit | H::Done(_) | H::Crashed => {
                return false
            }
        }
        true
    }

    /// The caller gets `answer` (None: the RPC failed).
    fn receive(&mut self, caller: Caller, answer: Option<Answer>) {
        *self.call_mut(caller) = None;
        let ok = matches!(
            answer,
            Some(Answer::Success(true) | Answer::Commit(CommitReply::Committed))
        );
        match caller {
            Caller::Handler => {
                self.h = match self.h {
                    H::WaitPrepare if ok => H::Decide,
                    H::WaitPrepare => H::AbortLocal,
                    H::WaitAbort => H::Done(false),
                    H::WaitCommit if ok => H::DeleteSource,
                    H::WaitCommit => H::Done(false),
                    other => unreachable!("handler got a reply in {:?}", other),
                }
            }
            Caller::Recovery => {
                let Task::Wait(record) = &self.recovery else {
                    unreachable!("recovery got a reply while not waiting")
                };
                self.recovery = match answer {
                    Some(Answer::Commit(CommitReply::Committed)) => {
                        Task::Propose(record.recovery_commands(), 0)
                    }
                    Some(Answer::Commit(CommitReply::Refused)) => {
                        Task::Propose(record.recovery_refused_commands(), 0)
                    }
                    _ => Task::Idle,
                };
            }
            Caller::CleanupB => {
                let Task::Wait(record) = &self.cleanup_b else {
                    unreachable!("cleanup got a reply while not waiting")
                };
                let status = match answer {
                    Some(Answer::Status(s)) => Some(s),
                    _ => None,
                };
                self.cleanup_b =
                    Task::Propose(record.inquiry_commands(status, self.max_inquiries), 0);
            }
        }
    }

    /// One step of a handler serving a request.
    fn serve(&mut self, kind: Kind, step: u8, op: Option<TxOperation>) -> Srv {
        let done = |ok: bool| Srv::Replied(Answer::Success(ok));
        match (kind, step) {
            (Kind::Prepare, _) => {
                if let Some(outcome) = self.b.existing_prepare_reply(TX) {
                    return done(outcome.is_ok());
                }
                if self.b.files.contains_key(DST) {
                    return done(false);
                }
                let metadata = FileMetadata {
                    path: DST.into(),
                    etag_md5: "v1".into(),
                    ..Default::default()
                };
                apply_master_command(
                    &mut self.b,
                    &MasterCommand::CreateTransactionRecord {
                        record: TransactionRecord::new_participant(
                            TX.into(),
                            "A".into(),
                            "B".into(),
                            DST.into(),
                            metadata,
                        ),
                    },
                );
                done(self.b.op_outcomes.take(TX) == Some(Ok(())))
            }
            (Kind::Commit, 0) => match self.b.commit_check(TX) {
                CommitCheck::Apply(op) => Srv::Running(1, Some(op)),
                check => Srv::Replied(Answer::Commit(check.reply())),
            },
            (Kind::Commit, 1) => {
                let op = op.expect("the commit handler carries its operation");
                apply_master_command(
                    &mut self.b,
                    &MasterCommand::ApplyTransactionOperation {
                        tx_id: TX.into(),
                        operation: op.clone(),
                    },
                );
                Srv::Running(2, Some(op))
            }
            (Kind::Commit, _) => {
                update(&mut self.b, TxState::Committed);
                Srv::Replied(Answer::Commit(self.b.commit_check(TX).reply()))
            }
            (Kind::Abort, _) => {
                apply_master_command(
                    &mut self.b,
                    &MasterCommand::UpdateTransactionState {
                        tx_id: TX.into(),
                        new_state: TxState::Aborted,
                        only_from: Some(TxState::Prepared),
                    },
                );
                done(true)
            }
            // InquireTransaction: abort an undecided record, then answer.
            (Kind::Inquire, 0) => {
                if self.a.inquiry_status(TX).is_none() {
                    apply_master_command(
                        &mut self.a,
                        &MasterCommand::UpdateTransactionState {
                            tx_id: TX.into(),
                            new_state: TxState::Aborted,
                            only_from: Some(TxState::Prepared),
                        },
                    );
                }
                Srv::Running(1, None)
            }
            (Kind::Inquire, _) => Srv::Replied(Answer::Status(
                self.a
                    .inquiry_status(TX)
                    .expect("the abort of an undecided record applies"),
            )),
        }
    }

    /// Proposes a task's next command on `shard`.
    fn step_propose(task: &mut Task, shard: &mut MasterState) -> bool {
        let Task::Propose(cmds, next) = task else {
            return false;
        };
        if let Some(cmd) = cmds.get(*next) {
            apply_master_command(shard, cmd);
            *next += 1;
        }
        if *next >= cmds.len() {
            *task = Task::Idle;
        }
        true
    }

    /// A periodic task scans the Raft state and starts on the transaction.
    fn scan_recovery(&mut self) -> bool {
        if !matches!(self.recovery, Task::Idle) {
            return false;
        }
        let Some(record) = self
            .a
            .transactions_to_recover("A", self.now)
            .into_iter()
            .find(|r| r.tx_id == TX)
        else {
            return false;
        };
        if record.state == TxState::Prepared {
            self.recovery = Task::Propose(vec![record.undecided_abort_command()], 0);
            return true;
        }
        self.recovery = Task::Wait(record);
        self.recovery_call = Some(Call::new(Kind::Commit));
        true
    }

    fn scan_cleanup(&mut self, on_a: bool) -> bool {
        let (task, state, id) = if on_a {
            (&self.cleanup_a, &self.a, "A")
        } else {
            (&self.cleanup_b, &self.b, "B")
        };
        if !matches!(task, Task::Idle) {
            return false;
        }
        let Some((record, action)) = state
            .cleanup_actions(id, self.now)
            .into_iter()
            .find(|(r, _)| r.tx_id == TX)
        else {
            return false;
        };
        let next = match action {
            CleanupAction::Abort => Task::Propose(vec![record.cleanup_abort_command()], 0),
            CleanupAction::Inquire => {
                assert!(!on_a, "the coordinator does not inquire");
                self.cleanup_b_call = Some(Call::new(Kind::Inquire));
                Task::Wait(record)
            }
            CleanupAction::Delete => unreachable!("no record is stale"),
        };
        if on_a {
            self.cleanup_a = next;
        } else {
            self.cleanup_b = next;
        }
        true
    }

    /// A shard crashes: the processes on it stop, the handlers serving
    /// their requests keep running as orphans, and the requests it serves
    /// fail.
    fn crash(&mut self, a: bool) {
        self.faults += 1;
        self.orphans.retain(|c| c.on_a() != a);
        if a {
            if !matches!(self.h, H::Done(_)) {
                self.h = H::Crashed;
            }
            // A request already sent may still be served; a reply is lost.
            for mut call in [self.h_call.take(), self.recovery_call.take()]
                .into_iter()
                .flatten()
            {
                match call.srv {
                    Srv::Unsent => {
                        call.srv = Srv::Running(0, None);
                        self.orphans.push(call);
                    }
                    Srv::Running(..) => self.orphans.push(call),
                    Srv::Replied(_) => {}
                }
            }
            self.recovery = Task::Idle;
            self.cleanup_a = Task::Idle;
            if self.cleanup_b_call.is_some() {
                self.receive(Caller::CleanupB, None);
            }
        } else {
            self.cleanup_b = Task::Idle;
            self.cleanup_b_call = None;
            for caller in [Caller::Handler, Caller::Recovery] {
                if matches!(
                    self.call_mut(caller),
                    Some(Call {
                        srv: Srv::Running(..),
                        ..
                    })
                ) {
                    self.receive(caller, None);
                }
            }
        }
    }

    fn unresolved(&self) -> bool {
        let a = self.a.transaction_records.get(TX);
        a.is_some_and(|r| {
            matches!(
                r.state,
                TxState::Pending | TxState::Prepared | TxState::CommitDecided
            ) || (r.state == TxState::Committed && !r.participant_acked)
        }) || matches!(
            state_of(&self.b),
            Some(TxState::Pending | TxState::Prepared)
        )
    }

    fn quiescent(&self) -> bool {
        matches!(self.h, H::Done(_) | H::Crashed)
            && self.h_call.is_none()
            && self.recovery_call.is_none()
            && self.cleanup_b_call.is_none()
            && self.orphans.is_empty()
            && matches!(self.recovery, Task::Idle)
            && matches!(self.cleanup_a, Task::Idle)
            && matches!(self.cleanup_b, Task::Idle)
    }

    /// The violated invariants, by name.
    fn violations(&self) -> Vec<(&'static str, String)> {
        let src = has_file(&self.a, SRC);
        let dst = has_file(&self.b, DST);
        let mut out = Vec::new();
        if !(src || dst) {
            out.push((
                "NoDataLoss",
                "neither the source nor the destination has the file".into(),
            ));
        }
        // RenameDecision.tla's EndsAtomically.
        match state_of(&self.a) {
            Some(TxState::Committed) if src => out.push((
                "EndsAtomically",
                "the record committed with the source in place".into(),
            )),
            Some(TxState::Aborted) if dst => out.push((
                "EndsAtomically",
                "the record aborted with the destination created".into(),
            )),
            _ => {}
        }
        if self.h == H::Done(true) && (src || !dst) {
            out.push((
                "SuccessMoves",
                format!(
                    "the rename replied success; source present: {}, destination present: {}",
                    src, dst
                ),
            ));
        }
        out
    }

    /// Every successor: (label, whether the step is a fault, the state).
    fn successors(&self, max_faults: u8) -> Vec<(String, bool, World)> {
        let mut out = Vec::new();
        let mut push = |label: String, fault: bool, w: World| out.push((label, fault, w));

        let mut w = self.clone();
        if w.step_handler() {
            push(format!("handler {:?}", self.h), false, w);
        }
        let mut w = self.clone();
        if w.scan_recovery() {
            push("recovery scans".into(), false, w);
        }
        let mut w = self.clone();
        if Self::step_propose(&mut w.recovery, &mut w.a) {
            push(format!("recovery {}", self.recovery.summary()), false, w);
        }
        for on_a in [true, false] {
            let mut w = self.clone();
            if w.scan_cleanup(on_a) {
                push(
                    format!("cleanup {} scans", if on_a { "A" } else { "B" }),
                    false,
                    w,
                );
            }
        }
        let mut w = self.clone();
        if Self::step_propose(&mut w.cleanup_a, &mut w.a) {
            push(format!("cleanup A {}", self.cleanup_a.summary()), false, w);
        }
        let mut w = self.clone();
        if Self::step_propose(&mut w.cleanup_b, &mut w.b) {
            push(format!("cleanup B {}", self.cleanup_b.summary()), false, w);
        }
        // B's cleanup drops its ended record once stale (an hour after it
        // was created), whatever A's state: here at any time.
        if matches!(
            state_of(&self.b),
            Some(TxState::Committed | TxState::Aborted)
        ) {
            let mut w = self.clone();
            apply_master_command(
                &mut w.b,
                &MasterCommand::DeleteTransactionRecord { tx_id: TX.into() },
            );
            push("B collects its record".into(), false, w);
        }

        for caller in [Caller::Handler, Caller::Recovery, Caller::CleanupB] {
            let Some(call) = self.call(caller).clone() else {
                continue;
            };
            let name = format!("{:?} {:?}", caller, call.kind);
            match call.srv.clone() {
                Srv::Unsent => {
                    let mut w = self.clone();
                    *w.call_mut(caller) = Some(Call {
                        kind: call.kind,
                        srv: Srv::Running(0, None),
                    });
                    push(format!("{} delivered", name), false, w);
                    let mut w = self.clone();
                    w.receive(caller, None);
                    push(format!("{} request lost", name), true, w);
                }
                Srv::Running(step, op) => {
                    let mut w = self.clone();
                    let srv = w.serve(call.kind, step, op);
                    *w.call_mut(caller) = Some(Call {
                        kind: call.kind,
                        srv,
                    });
                    push(format!("{} served step {}", name, step), false, w);
                    if self.faults < max_faults {
                        let mut w = self.clone();
                        w.faults += 1;
                        w.orphans.push(call.clone());
                        w.receive(caller, None);
                        push(format!("{} failed while served", name), true, w);
                    }
                }
                Srv::Replied(answer) => {
                    let mut w = self.clone();
                    w.receive(caller, Some(answer));
                    push(format!("{} replied {:?}", name, answer), false, w);
                    let mut w = self.clone();
                    w.receive(caller, None);
                    push(format!("{} reply lost", name), true, w);
                }
            }
        }

        for i in 0..self.orphans.len() {
            let Srv::Running(step, op) = self.orphans[i].srv.clone() else {
                unreachable!("an orphan is running")
            };
            let mut w = self.clone();
            let kind = w.orphans[i].kind;
            match w.serve(kind, step, op) {
                srv @ Srv::Running(..) => w.orphans[i].srv = srv,
                _ => {
                    w.orphans.remove(i);
                }
            }
            push(format!("orphan {:?} step {}", kind, step), false, w);
        }

        if self.faults < max_faults {
            for a in [true, false] {
                let mut w = self.clone();
                w.crash(a);
                push(format!("crash {}", if a { "A" } else { "B" }), true, w);
            }
        }
        out
    }
}

#[derive(Default, Debug)]
struct Stats {
    states: usize,
    renamed: usize,
    rename_failed: usize,
    /// Quiescent resolved states with the file at both paths (the model's
    /// Abort racing ParticipantCommit allows this).
    both_copies: usize,
    participant_aborted: usize,
}

struct Graph {
    labels: Vec<(usize, String)>,
}

impl Graph {
    fn trace(&self, mut i: usize) -> Vec<String> {
        let mut out = Vec::new();
        while i != 0 {
            let (parent, label) = &self.labels[i];
            out.push(label.clone());
            i = *parent;
        }
        out.reverse();
        out
    }
}

fn explore(max_faults: u8, max_inquiries: u32) -> (Stats, Vec<String>) {
    let mut stats = Stats::default();
    let mut errors = Vec::new();
    let start = World::new(max_inquiries);
    let mut index = HashMap::from([(start.fingerprint(), 0usize)]);
    let mut graph = Graph {
        labels: vec![(0, String::new())],
    };
    let mut resolved = vec![!start.unresolved()];
    // Reverse edges of the steps that are not faults, for termination.
    let mut back: Vec<Vec<usize>> = vec![vec![]];
    let mut queue = VecDeque::from([(start, 0usize)]);
    let mut reported = std::collections::HashSet::new();
    while let Some((world, at)) = queue.pop_front() {
        stats.states += 1;
        stats.renamed += usize::from(world.h == H::Done(true));
        stats.rename_failed += usize::from(world.h == H::Done(false));
        stats.participant_aborted += usize::from(state_of(&world.b) == Some(TxState::Aborted));
        if world.quiescent()
            && !world.unresolved()
            && has_file(&world.a, SRC)
            && has_file(&world.b, DST)
        {
            stats.both_copies += 1;
        }
        for (label, fault, next) in world.successors(max_faults) {
            let fp = next.fingerprint();
            let id = match index.get(&fp) {
                Some(&id) => id,
                None => {
                    let id = graph.labels.len();
                    index.insert(fp, id);
                    graph.labels.push((at, label));
                    back.push(vec![]);
                    let violations = next.violations();
                    if !violations.is_empty() {
                        // Not explored further, nor checked for termination.
                        resolved.push(true);
                        for (name, e) in violations {
                            if reported.insert(name) {
                                errors.push(format!(
                                    "{}: {} after {:#?}",
                                    name,
                                    e,
                                    graph.trace(id)
                                ));
                            }
                        }
                    } else {
                        resolved.push(!next.unresolved());
                        queue.push_back((next, id));
                    }
                    id
                }
            };
            if !fault {
                back[id].push(at);
            }
        }
    }
    // Termination: every state reaches a resolved one by steps that are not
    // faults.
    let mut ends: Vec<bool> = resolved.clone();
    let mut work: Vec<usize> = (0..ends.len()).filter(|&i| ends[i]).collect();
    while let Some(i) = work.pop() {
        for &p in &back[i] {
            if !ends[p] {
                ends[p] = true;
                work.push(p);
            }
        }
    }
    if let Some(stuck) = (0..ends.len()).find(|&i| !ends[i]) {
        errors.push(format!(
            "Termination: no fault-free steps resolve the transaction after {:#?}",
            graph.trace(stuck)
        ));
    }
    (stats, errors)
}

#[test]
fn test_rename_recovery_code_conforms_to_rename_model() {
    let (max_faults, max_inquiries) = bounds();
    let started = std::time::Instant::now();
    let (stats, errors) = explore(max_faults, max_inquiries);
    println!("{:?} in {:?}", stats, started.elapsed());
    assert!(errors.is_empty(), "{}", errors.join("\n\n"));
    assert!(
        stats.renamed > 0 && stats.rename_failed > 0 && stats.participant_aborted > 0,
        "{:?}",
        stats
    );
}
