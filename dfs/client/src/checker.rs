//! Linearizability checker for DFS operations.
//!
//! Parses JSONL history logs and verifies that the observed history is
//! linearizable using a Wing-Gong-Leung (WGL) style approach, extended
//! to handle multi-register rename operations.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::BufRead;

// ---------------------------------------------------------------------------
// 1. Data types
// ---------------------------------------------------------------------------

/// A single line from the JSONL history log.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub id: u64,
    #[serde(default)]
    pub client: String,
    #[serde(rename = "type")]
    pub entry_type: String,
    #[serde(default)]
    pub op: String,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub src: String,
    #[serde(default)]
    pub dst: String,
    #[serde(default)]
    pub data_hash: String,
    #[serde(default)]
    pub result: String,
    #[serde(default)]
    pub ts_ns: u64,
}

/// The type of operation together with its parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpType {
    Put { path: String, data_hash: String },
    Get { path: String },
    Delete { path: String },
    Rename { src: String, dst: String },
}

/// Result of an operation as observed in the history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpResult {
    Ok,
    NotFound,
    /// Put rejected because the path already existed (create-if-absent semantics).
    Exists,
    Error,
    PutOk {
        data_hash: String,
    },
    GetOk {
        data_hash: String,
    },
    Unknown,
}

/// A paired invoke/return operation.
#[derive(Debug, Clone)]
pub struct Operation {
    pub id: u64,
    pub client: String,
    pub op_type: OpType,
    pub invoke_ts: u64,
    pub return_ts: u64, // 0 means crashed (no return observed)
    pub result: OpResult,
}

// ---------------------------------------------------------------------------
// 2. JSONL Parser
// ---------------------------------------------------------------------------

/// Parse a JSONL history into paired `Operation`s.
///
/// Each operation should have an "invoke" entry and optionally a "return"
/// entry with the same `id`. Crashed ops (invoke without return) get
/// `return_ts = 0` and `result = Unknown`.
pub fn parse_history(reader: impl BufRead) -> Result<Vec<Operation>, String> {
    let mut invokes: HashMap<u64, HistoryEntry> = HashMap::new();
    let mut ops: BTreeMap<u64, Operation> = BTreeMap::new();

    for (line_no, line) in reader.lines().enumerate() {
        let line = line.map_err(|e| format!("line {}: {}", line_no + 1, e))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let entry: HistoryEntry =
            serde_json::from_str(trimmed).map_err(|e| format!("line {}: {}", line_no + 1, e))?;

        if entry.entry_type == "invoke" {
            invokes.insert(entry.id, entry);
        } else if entry.entry_type == "return" {
            if let Some(inv) = invokes.remove(&entry.id) {
                let op_type = parse_op_type(&inv)?;
                let result = parse_result(&entry);
                ops.insert(
                    inv.id,
                    Operation {
                        id: inv.id,
                        client: inv.client.clone(),
                        op_type,
                        invoke_ts: inv.ts_ns,
                        return_ts: entry.ts_ns,
                        result,
                    },
                );
            } else {
                return Err(format!(
                    "return without matching invoke for id {}",
                    entry.id
                ));
            }
        } else {
            return Err(format!(
                "unknown entry type '{}' at line {}",
                entry.entry_type,
                line_no + 1
            ));
        }
    }

    // Crashed ops: invokes without a matching return
    for (id, inv) in invokes {
        let op_type = parse_op_type(&inv)?;
        ops.insert(
            id,
            Operation {
                id,
                client: inv.client.clone(),
                op_type,
                invoke_ts: inv.ts_ns,
                return_ts: 0,
                result: OpResult::Unknown,
            },
        );
    }

    Ok(ops.into_values().collect())
}

fn parse_op_type(entry: &HistoryEntry) -> Result<OpType, String> {
    match entry.op.as_str() {
        "put" => Ok(OpType::Put {
            path: entry.path.clone(),
            data_hash: entry.data_hash.clone(),
        }),
        "get" => Ok(OpType::Get {
            path: entry.path.clone(),
        }),
        "delete" => Ok(OpType::Delete {
            path: entry.path.clone(),
        }),
        "rename" => Ok(OpType::Rename {
            src: entry.src.clone(),
            dst: entry.dst.clone(),
        }),
        other => Err(format!("unknown op '{}'", other)),
    }
}

fn parse_result(entry: &HistoryEntry) -> OpResult {
    match entry.result.as_str() {
        "ok" => OpResult::Ok,
        "not_found" => OpResult::NotFound,
        "exists" => OpResult::Exists,
        "error" => OpResult::Error,
        s if s.starts_with("put_ok:") => OpResult::PutOk {
            data_hash: s[7..].to_string(),
        },
        s if s.starts_with("get_ok:") => OpResult::GetOk {
            data_hash: s[7..].to_string(),
        },
        _ => OpResult::Unknown,
    }
}

// ---------------------------------------------------------------------------
// 3 & 4. Linearizability checkers
// ---------------------------------------------------------------------------

/// Check linearizability of a history of operations.
///
/// Returns `Ok(())` if the history is linearizable, or `Err(violations)` with
/// a list of violation descriptions.
pub fn check_linearizability(ops: &[Operation]) -> Result<(), Vec<String>> {
    // Identify keys touched by rename operations
    let mut rename_keys: HashSet<String> = HashSet::new();
    let mut rename_ops: Vec<&Operation> = Vec::new();

    for op in ops {
        if let OpType::Rename { src, dst } = &op.op_type {
            rename_keys.insert(src.clone());
            rename_keys.insert(dst.clone());
            rename_ops.push(op);
        }
    }

    // Collect ops that touch rename-linked keys
    let mut linked_ops: Vec<&Operation> = Vec::new();
    let mut simple_ops: Vec<&Operation> = Vec::new();

    for op in ops {
        let key = op_key(op);
        let touches_rename = match key {
            Some(k) => rename_keys.contains(k),
            None => true, // rename itself
        };
        if touches_rename {
            linked_ops.push(op);
        } else {
            simple_ops.push(op);
        }
    }

    let mut violations = Vec::new();

    // Check simple (per-key) registers
    let mut by_key: HashMap<&str, Vec<&Operation>> = HashMap::new();
    for op in &simple_ops {
        if let Some(k) = op_key(op) {
            by_key.entry(k).or_default().push(op);
        }
    }
    for key_ops in by_key.values() {
        if let Err(errs) = check_group(key_ops) {
            violations.extend(errs);
        }
    }

    // Check rename-linked registers
    if !linked_ops.is_empty() {
        if let Err(errs) = check_group(&linked_ops) {
            violations.extend(errs);
        }
    }

    if violations.is_empty() {
        Ok(())
    } else {
        Err(violations)
    }
}

/// Return the key (path) for non-rename ops.
fn op_key(op: &Operation) -> Option<&str> {
    match &op.op_type {
        OpType::Put { path, .. } | OpType::Get { path } | OpType::Delete { path } => {
            Some(path.as_str())
        }
        OpType::Rename { .. } => None,
    }
}

// ---------------------------------------------------------------------------
// 4. Multi-register rename checker
// ---------------------------------------------------------------------------

/// Checks operations whose paths depend on each other, or on no others.
fn check_group(ops: &[&Operation]) -> Result<(), Vec<String>> {
    let mut sorted: Vec<&Operation> = ops.to_vec();
    sorted.sort_by_key(|o| o.invoke_ts);
    if is_linearizable(&sorted) {
        return Ok(());
    }
    // The first return by which there is no order any more. What had not
    // returned by then may have happened or not.
    let until = |at: u64| -> bool {
        let begun = sorted.iter().filter(|o| o.invoke_ts <= at);
        let known: Vec<Operation> = begun
            .map(|o| {
                let mut op = (*o).clone();
                if op.return_ts > at || op.return_ts == 0 {
                    op.result = OpResult::Unknown;
                }
                op
            })
            .collect();
        is_linearizable(&known.iter().collect::<Vec<_>>())
    };
    let mut returns: Vec<&&Operation> = sorted.iter().filter(|o| o.return_ts > 0).collect();
    returns.sort_by_key(|o| o.return_ts);
    let first = returns.partition_point(|o| until(o.return_ts));
    let Some(op) = returns.get(first) else {
        return Err(vec![
            "no order of the operations explains the results".to_string()
        ]);
    };
    let paths = paths_of(op);
    let mut lines = vec![format!(
        "no order of the operations explains op {} {:?} => {:?}; before it, on its paths:",
        op.id, op.op_type, op.result
    )];
    let related = sorted.iter().filter(|o| {
        o.id != op.id
            && o.invoke_ts <= op.return_ts
            && paths_of(o).iter().any(|p| paths.contains(p))
    });
    let related: Vec<_> = related.collect();
    for o in &related[related.len().saturating_sub(12)..] {
        lines.push(format!("op {} {:?} => {:?}", o.id, o.op_type, o.result));
    }
    Err(lines)
}

fn paths_of(op: &Operation) -> Vec<&str> {
    match &op.op_type {
        OpType::Put { path, .. } | OpType::Get { path } | OpType::Delete { path } => vec![path],
        OpType::Rename { src, dst } => vec![src, dst],
    }
}

/// What a path has: nothing, a value that no read returned, or one of those that
/// a read returned.
type Value = u32;
const ABSENT: Value = 0;
const UNREAD: Value = 1;

/// The value of each path.
type State = Vec<Value>;

/// What an op does, with paths and values by number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Effect {
    Get(usize),
    Put(usize, Value),
    Delete(usize),
    Rename(usize, usize),
}

impl Effect {
    /// The state after it, or None if it is refused.
    fn on(self, state: &State) -> Option<State> {
        let mut state = state.clone();
        match self {
            Effect::Get(_) => {}
            // Puts and renames do not replace anything.
            Effect::Put(path, _) if state[path] != ABSENT => return None,
            Effect::Put(path, value) => state[path] = value,
            Effect::Delete(path) if state[path] == ABSENT => return None,
            Effect::Delete(path) => state[path] = ABSENT,
            Effect::Rename(src, dst) if state[src] == ABSENT || state[dst] != ABSENT => {
                return None
            }
            Effect::Rename(src, dst) => {
                state[dst] = state[src];
                state[src] = ABSENT;
            }
        }
        Some(state)
    }
}

/// A set of ops, by number.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Ops(Vec<u64>);

impl Ops {
    fn new(n: usize, has: impl Fn(usize) -> bool) -> Self {
        let mut bits = vec![0; n.div_ceil(64)];
        for i in (0..n).filter(|&i| has(i)) {
            bits[i / 64] |= 1 << (i % 64);
        }
        Ops(bits)
    }

    fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        let words = self.0.iter().enumerate();
        words.flat_map(|(w, &bits)| {
            (0..64)
                .filter(move |b| bits >> b & 1 == 1)
                .map(move |b| w * 64 + b)
        })
    }

    fn flip(&mut self, i: usize) {
        self.0[i / 64] ^= 1 << (i % 64);
    }

    fn is_subset(&self, other: &Self) -> bool {
        self.0.iter().zip(&other.0).all(|(a, b)| a & !b == 0)
    }
}

/// The search for an order of the ops that explains their results.
struct Search<'a> {
    ops: &'a [&'a Operation],
    effects: Vec<Effect>,
    /// What a `GetOk` returned.
    read: Vec<Value>,
    /// From where there is no way: the ops that have to come and the state, and
    /// with which of the ops that may come. With fewer of these there is none
    /// either.
    dead: HashMap<(Ops, State), Vec<Ops>>,
}

/// Whether some order explains all results. The paths are empty at first.
/// `ops` is in the order in which they began.
fn is_linearizable(ops: &[&Operation]) -> bool {
    let mut paths: HashMap<&str, usize> = HashMap::new();
    for path in ops.iter().flat_map(|op| paths_of(op)) {
        let next = paths.len();
        paths.entry(path).or_insert(next);
    }
    let mut values: HashMap<&str, Value> = HashMap::new();
    let read = ops.iter().map(|op| match &op.result {
        OpResult::GetOk { data_hash } => {
            let next = UNREAD + 1 + values.len() as Value;
            *values.entry(data_hash).or_insert(next)
        }
        _ => ABSENT,
    });
    let read = read.collect();
    let effects = ops.iter().map(|op| match &op.op_type {
        OpType::Get { path } => Effect::Get(paths[path.as_str()]),
        OpType::Put { path, data_hash } => {
            let value = values.get(data_hash.as_str()).copied().unwrap_or(UNREAD);
            Effect::Put(paths[path.as_str()], value)
        }
        OpType::Delete { path } => Effect::Delete(paths[path.as_str()]),
        OpType::Rename { src, dst } => Effect::Rename(paths[src.as_str()], paths[dst.as_str()]),
    });
    let effects: Vec<Effect> = effects.collect();
    let mut have_to = Ops::new(ops.len(), |i| !may_not_apply(ops[i]));
    let mut may = Ops::new(ops.len(), |i| {
        may_not_apply(ops[i]) && !matches!(effects[i], Effect::Get(_))
    });
    let mut search = Search {
        ops,
        effects,
        read,
        dead: HashMap::new(),
    };
    search.finds(&mut have_to, &mut may, &vec![ABSENT; paths.len()])
}

impl Search<'_> {
    /// Whether the ops of `have_to`, with some of `may` between them, explain
    /// their results from `state` on.
    fn finds(&mut self, have_to: &mut Ops, may: &mut Ops, state: &State) -> bool {
        // An op comes before every op that began after it had returned.
        let Some(by) = have_to.iter().map(|i| self.ops[i].return_ts).min() else {
            return true;
        };
        let key = (have_to.clone(), state.clone());
        if let Some(dead) = self.dead.get(&key) {
            if dead.iter().any(|with| may.is_subset(with)) {
                return false;
            }
        }
        let now = |i: &usize| self.ops[*i].invoke_ts <= by;
        let next: Vec<usize> = have_to.iter().filter(now).collect();
        let between: Vec<usize> = may.iter().filter(now).collect();
        for i in next {
            if let Some(after) = self.explained(i, state) {
                have_to.flip(i);
                let found = self.finds(have_to, may, &after);
                have_to.flip(i);
                if found {
                    return true;
                }
            }
        }
        let mut tried: Vec<Effect> = Vec::new();
        for i in between {
            // Of two that do the same it does not matter which comes.
            let effect = self.effects[i];
            if tried.contains(&effect) {
                continue;
            }
            tried.push(effect);
            // Without an effect now it is left for later, or for ever.
            if let Some(after) = effect.on(state) {
                may.flip(i);
                let found = self.finds(have_to, may, &after);
                may.flip(i);
                if found {
                    return true;
                }
            }
        }
        let dead = self.dead.entry(key).or_default();
        dead.retain(|with| !with.is_subset(may));
        dead.push(may.clone());
        false
    }

    /// The state after an op with a known result, if it has this result there.
    fn explained(&self, i: usize, state: &State) -> Option<State> {
        let same = |yes: bool| yes.then(|| state.clone());
        let effect = self.effects[i];
        match (effect, &self.ops[i].result) {
            (Effect::Get(path), OpResult::GetOk { .. }) => same(state[path] == self.read[i]),
            (Effect::Get(path), OpResult::NotFound) => same(state[path] == ABSENT),
            (Effect::Get(_), _) => None,
            (_, OpResult::Ok | OpResult::PutOk { .. }) => effect.on(state),
            (Effect::Put(path, _), OpResult::Exists) => same(state[path] != ABSENT),
            (Effect::Delete(path), OpResult::NotFound) => same(state[path] == ABSENT),
            (Effect::Rename(src, _), OpResult::NotFound) => same(state[src] == ABSENT),
            // Without a source it is not found, whatever the destination has.
            (Effect::Rename(src, dst), OpResult::Exists) => {
                same(state[src] != ABSENT && state[dst] != ABSENT)
            }
            // It has no such result.
            _ => None,
        }
    }
}

/// An op that did not return, or with an error. It can have taken effect at any
/// time since it began, also after the error: it can still have been on its way
/// at a server. Or never.
fn may_not_apply(op: &Operation) -> bool {
    op.return_ts == 0 || matches!(op.result, OpResult::Error | OpResult::Unknown)
}

// ---------------------------------------------------------------------------
// 5. Self-test function
// ---------------------------------------------------------------------------

/// Run built-in self-tests to verify the checker works correctly.
pub fn run_self_tests() -> Result<(), String> {
    // Test 1: known-good rename history should pass
    {
        let history = r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/a","data_hash":"h1","ts_ns":100}
{"id":1,"client":"c1","type":"return","op":"put","path":"/a","result":"ok","ts_ns":200}
{"id":2,"client":"c1","type":"invoke","op":"rename","src":"/a","dst":"/b","ts_ns":300}
{"id":2,"client":"c1","type":"return","op":"rename","src":"/a","dst":"/b","result":"ok","ts_ns":400}
{"id":3,"client":"c1","type":"invoke","op":"get","path":"/b","ts_ns":500}
{"id":3,"client":"c1","type":"return","op":"get","path":"/b","result":"get_ok:h1","ts_ns":600}
{"id":4,"client":"c1","type":"invoke","op":"get","path":"/a","ts_ns":500}
{"id":4,"client":"c1","type":"return","op":"get","path":"/a","result":"not_found","ts_ns":600}
"#;
        let ops =
            parse_history(history.as_bytes()).map_err(|e| format!("self-test 1 parse: {}", e))?;
        if let Err(v) = check_linearizability(&ops) {
            return Err(format!("self-test 1 (good rename) failed: {:?}", v));
        }
    }

    // Test 2: value-lost history should detect violation
    {
        let history = r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/a","data_hash":"h1","ts_ns":100}
{"id":1,"client":"c1","type":"return","op":"put","path":"/a","result":"ok","ts_ns":200}
{"id":2,"client":"c1","type":"invoke","op":"rename","src":"/a","dst":"/b","ts_ns":300}
{"id":2,"client":"c1","type":"return","op":"rename","src":"/a","dst":"/b","result":"ok","ts_ns":400}
{"id":3,"client":"c1","type":"invoke","op":"get","path":"/a","ts_ns":500}
{"id":3,"client":"c1","type":"return","op":"get","path":"/a","result":"not_found","ts_ns":600}
{"id":4,"client":"c1","type":"invoke","op":"get","path":"/b","ts_ns":500}
{"id":4,"client":"c1","type":"return","op":"get","path":"/b","result":"not_found","ts_ns":600}
"#;
        let ops =
            parse_history(history.as_bytes()).map_err(|e| format!("self-test 2 parse: {}", e))?;
        match check_linearizability(&ops) {
            Ok(()) => {
                return Err("self-test 2 (value lost) should have detected violation".to_string())
            }
            Err(v) => {
                let joined = v.join(" ");
                if !joined.contains("explains op 3") {
                    return Err(format!("self-test 2: violation message unclear: {:?}", v));
                }
            }
        }
    }

    // Test 3: stale-read history should detect violation
    {
        let history = r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/x","data_hash":"v1","ts_ns":100}
{"id":1,"client":"c1","type":"return","op":"put","path":"/x","result":"ok","ts_ns":200}
{"id":2,"client":"c1","type":"invoke","op":"put","path":"/x","data_hash":"v2","ts_ns":300}
{"id":2,"client":"c1","type":"return","op":"put","path":"/x","result":"ok","ts_ns":400}
{"id":3,"client":"c1","type":"invoke","op":"get","path":"/x","ts_ns":500}
{"id":3,"client":"c1","type":"return","op":"get","path":"/x","result":"get_ok:v1","ts_ns":600}
"#;
        let ops =
            parse_history(history.as_bytes()).map_err(|e| format!("self-test 3 parse: {}", e))?;
        match check_linearizability(&ops) {
            Ok(()) => {
                return Err("self-test 3 (stale read) should have detected violation".to_string())
            }
            Err(_) => { /* expected */ }
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// 6. Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn make_history(lines: &[&str]) -> Vec<Operation> {
        let input = lines.join("\n");
        parse_history(input.as_bytes()).expect("parse failed")
    }

    #[test]
    fn test_parse_put_get_history() {
        let ops = make_history(&[
            r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/f","data_hash":"abc","ts_ns":10}"#,
            r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/f","result":"ok","ts_ns":20}"#,
            r#"{"id":2,"client":"c1","type":"invoke","op":"get","path":"/f","ts_ns":30}"#,
            r#"{"id":2,"client":"c1","type":"return","op":"get","path":"/f","result":"get_ok:abc","ts_ns":40}"#,
        ]);
        assert_eq!(ops.len(), 2);
        assert!(
            matches!(&ops[0].op_type, OpType::Put { path, data_hash } if path == "/f" && data_hash == "abc")
        );
        assert!(matches!(&ops[1].result, OpResult::GetOk { data_hash } if data_hash == "abc"));
    }

    #[test]
    fn test_parse_rename_history() {
        let ops = make_history(&[
            r#"{"id":1,"client":"c1","type":"invoke","op":"rename","src":"/a","dst":"/b","ts_ns":10}"#,
            r#"{"id":1,"client":"c1","type":"return","op":"rename","src":"/a","dst":"/b","result":"ok","ts_ns":20}"#,
        ]);
        assert_eq!(ops.len(), 1);
        assert!(
            matches!(&ops[0].op_type, OpType::Rename { src, dst } if src == "/a" && dst == "/b")
        );
        assert_eq!(ops[0].result, OpResult::Ok);
    }

    #[test]
    fn test_parse_crashed_operation() {
        let ops = make_history(&[
            r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/f","data_hash":"x","ts_ns":10}"#,
        ]);
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].return_ts, 0);
        assert_eq!(ops[0].result, OpResult::Unknown);
    }

    #[test]
    fn test_linearizable_simple_put_get() {
        let ops = make_history(&[
            r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/f","data_hash":"v1","ts_ns":100}"#,
            r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/f","result":"ok","ts_ns":200}"#,
            r#"{"id":2,"client":"c1","type":"invoke","op":"get","path":"/f","ts_ns":300}"#,
            r#"{"id":2,"client":"c1","type":"return","op":"get","path":"/f","result":"get_ok:v1","ts_ns":400}"#,
        ]);
        assert!(check_linearizability(&ops).is_ok());
    }

    #[test]
    fn test_non_linearizable_stale_read() {
        let ops = make_history(&[
            r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/f","data_hash":"v1","ts_ns":100}"#,
            r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/f","result":"ok","ts_ns":200}"#,
            r#"{"id":2,"client":"c1","type":"invoke","op":"put","path":"/f","data_hash":"v2","ts_ns":300}"#,
            r#"{"id":2,"client":"c1","type":"return","op":"put","path":"/f","result":"ok","ts_ns":400}"#,
            r#"{"id":3,"client":"c1","type":"invoke","op":"get","path":"/f","ts_ns":500}"#,
            r#"{"id":3,"client":"c1","type":"return","op":"get","path":"/f","result":"get_ok:v1","ts_ns":600}"#,
        ]);
        let result = check_linearizability(&ops);
        assert!(result.is_err(), "stale read should be detected");
    }

    #[test]
    fn test_linearizable_concurrent_reads() {
        // Two reads during a write: each can see it or not.
        let ops = make_history(&[
            r#"{"id":2,"client":"c1","type":"invoke","op":"put","path":"/f","data_hash":"v2","ts_ns":250}"#,
            r#"{"id":3,"client":"c2","type":"invoke","op":"get","path":"/f","ts_ns":260}"#,
            r#"{"id":4,"client":"c3","type":"invoke","op":"get","path":"/f","ts_ns":270}"#,
            r#"{"id":2,"client":"c1","type":"return","op":"put","path":"/f","result":"ok","ts_ns":350}"#,
            r#"{"id":3,"client":"c2","type":"return","op":"get","path":"/f","result":"not_found","ts_ns":360}"#,
            r#"{"id":4,"client":"c3","type":"return","op":"get","path":"/f","result":"get_ok:v2","ts_ns":370}"#,
        ]);
        assert_eq!(check_linearizability(&ops), Ok(()));
    }

    /// The source of a rename that was refused because of its destination was
    /// there, too.
    #[test]
    fn test_exists_needs_a_source() {
        let ops = make_history(&[
            r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/b","data_hash":"v","ts_ns":10}"#,
            r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/b","result":"ok","ts_ns":20}"#,
            r#"{"id":2,"client":"c1","type":"invoke","op":"rename","src":"/a","dst":"/b","ts_ns":30}"#,
            r#"{"id":2,"client":"c1","type":"return","op":"rename","src":"/a","dst":"/b","result":"exists","ts_ns":40}"#,
        ]);
        assert!(check_linearizability(&ops).is_err());
    }

    /// A client that gave up can find that its request took effect later.
    #[test]
    fn test_an_op_with_an_error_can_take_effect_after_it() {
        let history = |hash: &str| {
            let read = format!(
                r#"{{"id":3,"client":"c2","type":"return","op":"get","path":"/a","result":"get_ok:{hash}","ts_ns":60}}"#
            );
            make_history(&[
                r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/a","data_hash":"h1","ts_ns":10}"#,
                r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/a","result":"error","ts_ns":20}"#,
                r#"{"id":2,"client":"c2","type":"invoke","op":"get","path":"/a","ts_ns":30}"#,
                r#"{"id":2,"client":"c2","type":"return","op":"get","path":"/a","result":"not_found","ts_ns":40}"#,
                r#"{"id":3,"client":"c2","type":"invoke","op":"get","path":"/a","ts_ns":50}"#,
                &read,
            ])
        };
        assert_eq!(check_linearizability(&history("h1")), Ok(()));
        let errs = check_linearizability(&history("h2")).unwrap_err();
        assert!(errs[0].contains("op 3"), "{errs:?}");
    }

    #[test]
    fn test_linearizable_rename() {
        let ops = make_history(&[
            r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/a","data_hash":"h1","ts_ns":100}"#,
            r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/a","result":"ok","ts_ns":200}"#,
            r#"{"id":2,"client":"c1","type":"invoke","op":"rename","src":"/a","dst":"/b","ts_ns":300}"#,
            r#"{"id":2,"client":"c1","type":"return","op":"rename","src":"/a","dst":"/b","result":"ok","ts_ns":400}"#,
            r#"{"id":3,"client":"c1","type":"invoke","op":"get","path":"/b","ts_ns":500}"#,
            r#"{"id":3,"client":"c1","type":"return","op":"get","path":"/b","result":"get_ok:h1","ts_ns":600}"#,
            r#"{"id":4,"client":"c1","type":"invoke","op":"get","path":"/a","ts_ns":500}"#,
            r#"{"id":4,"client":"c1","type":"return","op":"get","path":"/a","result":"not_found","ts_ns":600}"#,
        ]);
        assert!(
            check_linearizability(&ops).is_ok(),
            "valid rename should be linearizable"
        );
    }

    #[test]
    fn test_non_linearizable_value_lost() {
        // After rename, both src and dst are empty — value was lost
        let ops = make_history(&[
            r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/a","data_hash":"h1","ts_ns":100}"#,
            r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/a","result":"ok","ts_ns":200}"#,
            r#"{"id":2,"client":"c1","type":"invoke","op":"rename","src":"/a","dst":"/b","ts_ns":300}"#,
            r#"{"id":2,"client":"c1","type":"return","op":"rename","src":"/a","dst":"/b","result":"ok","ts_ns":400}"#,
            r#"{"id":3,"client":"c1","type":"invoke","op":"get","path":"/a","ts_ns":500}"#,
            r#"{"id":3,"client":"c1","type":"return","op":"get","path":"/a","result":"not_found","ts_ns":600}"#,
            r#"{"id":4,"client":"c1","type":"invoke","op":"get","path":"/b","ts_ns":500}"#,
            r#"{"id":4,"client":"c1","type":"return","op":"get","path":"/b","result":"not_found","ts_ns":600}"#,
        ]);
        let result = check_linearizability(&ops);
        assert!(result.is_err(), "value lost should be detected");
    }

    #[test]
    fn test_non_linearizable_value_duplicated() {
        // After rename, both src and dst have data — value was duplicated
        let ops = make_history(&[
            r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/a","data_hash":"h1","ts_ns":100}"#,
            r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/a","result":"ok","ts_ns":200}"#,
            r#"{"id":2,"client":"c1","type":"invoke","op":"rename","src":"/a","dst":"/b","ts_ns":300}"#,
            r#"{"id":2,"client":"c1","type":"return","op":"rename","src":"/a","dst":"/b","result":"ok","ts_ns":400}"#,
            r#"{"id":3,"client":"c1","type":"invoke","op":"get","path":"/a","ts_ns":500}"#,
            r#"{"id":3,"client":"c1","type":"return","op":"get","path":"/a","result":"get_ok:h1","ts_ns":600}"#,
            r#"{"id":4,"client":"c1","type":"invoke","op":"get","path":"/b","ts_ns":500}"#,
            r#"{"id":4,"client":"c1","type":"return","op":"get","path":"/b","result":"get_ok:h1","ts_ns":600}"#,
        ]);
        let result = check_linearizability(&ops);
        assert!(result.is_err(), "value duplication should be detected");
    }

    /// A rename onto a file that exists is refused; one that says otherwise
    /// has replaced the file.
    #[test]
    fn test_a_rename_does_not_replace_its_destination() {
        for (result, read_b, linearizable) in [
            ("exists", "h2", true),
            ("ok", "h1", false),
            ("error", "h2", true),
            ("error", "h1", false),
        ] {
            let put = |id: u32, path: &str, hash: &str| {
                [
                    format!(
                        r#"{{"id":{id},"client":"c1","type":"invoke","op":"put","path":"{path}","data_hash":"{hash}","ts_ns":{}}}"#,
                        id * 100
                    ),
                    format!(
                        r#"{{"id":{id},"client":"c1","type":"return","op":"put","path":"{path}","result":"put_ok:{hash}","ts_ns":{}}}"#,
                        id * 100 + 50
                    ),
                ]
            };
            let mut lines: Vec<String> = put(1, "/a", "h1").into();
            lines.extend(put(2, "/b", "h2"));
            lines.extend([
                r#"{"id":3,"client":"c1","type":"invoke","op":"rename","src":"/a","dst":"/b","ts_ns":300}"#.into(),
                format!(r#"{{"id":3,"client":"c1","type":"return","op":"rename","src":"/a","dst":"/b","result":"{result}","ts_ns":350}}"#),
                r#"{"id":4,"client":"c1","type":"invoke","op":"get","path":"/b","ts_ns":400}"#.into(),
                format!(r#"{{"id":4,"client":"c1","type":"return","op":"get","path":"/b","result":"get_ok:{read_b}","ts_ns":450}}"#),
            ]);
            let checked = check_lines(&lines);
            assert_eq!(checked.is_ok(), linearizable, "{result}, then {read_b}");
        }
    }

    /// Rename-linked history helper: a rename touching `/k` and `/r` routes all ops on
    /// `/k` through the backtracking checker.
    fn with_linking_rename(mut lines: Vec<String>, ts: u64) -> Vec<String> {
        lines.push(format!(
            r#"{{"id":9000,"client":"c9","type":"invoke","op":"rename","src":"/r","dst":"/k","ts_ns":{}}}"#,
            ts
        ));
        lines.push(format!(
            r#"{{"id":9000,"client":"c9","type":"return","op":"rename","src":"/r","dst":"/k","result":"not_found","ts_ns":{}}}"#,
            ts + 1
        ));
        lines
    }

    fn check_lines(lines: &[String]) -> Result<(), Vec<String>> {
        let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
        check_linearizability(&make_history(&refs))
    }

    #[test]
    fn test_put_exists_on_present_path_is_linearizable() {
        let lines = with_linking_rename(
            vec![
                r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/k","data_hash":"h1","ts_ns":100}"#.into(),
                r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/k","result":"put_ok:h1","ts_ns":200}"#.into(),
                r#"{"id":2,"client":"c2","type":"invoke","op":"put","path":"/k","data_hash":"h2","ts_ns":300}"#.into(),
                r#"{"id":2,"client":"c2","type":"return","op":"put","path":"/k","result":"exists","ts_ns":400}"#.into(),
                r#"{"id":3,"client":"c1","type":"invoke","op":"get","path":"/k","ts_ns":500}"#.into(),
                r#"{"id":3,"client":"c1","type":"return","op":"get","path":"/k","result":"get_ok:h1","ts_ns":600}"#.into(),
            ],
            700,
        );
        assert!(check_lines(&lines).is_ok());
    }

    #[test]
    fn test_put_ok_over_existing_path_is_violation() {
        // Create-if-absent: a second successful put without an intervening delete is impossible.
        let lines = with_linking_rename(
            vec![
                r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/k","data_hash":"h1","ts_ns":100}"#.into(),
                r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/k","result":"put_ok:h1","ts_ns":200}"#.into(),
                r#"{"id":2,"client":"c2","type":"invoke","op":"put","path":"/k","data_hash":"h2","ts_ns":300}"#.into(),
                r#"{"id":2,"client":"c2","type":"return","op":"put","path":"/k","result":"put_ok:h2","ts_ns":400}"#.into(),
            ],
            500,
        );
        assert!(check_lines(&lines).is_err());
    }

    #[test]
    fn test_put_exists_on_absent_path_is_violation() {
        let lines = with_linking_rename(
            vec![
                r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/k","data_hash":"h1","ts_ns":100}"#.into(),
                r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/k","result":"exists","ts_ns":200}"#.into(),
            ],
            300,
        );
        assert!(check_lines(&lines).is_err());
    }

    #[test]
    fn test_many_failed_puts_do_not_cause_false_violation() {
        // More than 15 ambiguous puts on an existing path enables limited backtracking;
        // they must still be allowed to "not apply", so the later delete can see h1.
        let mut lines: Vec<String> = vec![
            r#"{"id":1,"client":"c1","type":"invoke","op":"put","path":"/k","data_hash":"h1","ts_ns":100}"#.into(),
            r#"{"id":1,"client":"c1","type":"return","op":"put","path":"/k","result":"put_ok:h1","ts_ns":200}"#.into(),
        ];
        for i in 0..20u64 {
            let id = 100 + i;
            let t = 300 + i * 10;
            lines.push(format!(
                r#"{{"id":{id},"client":"c2","type":"invoke","op":"put","path":"/k","data_hash":"x{id}","ts_ns":{t}}}"#
            ));
            lines.push(format!(
                r#"{{"id":{id},"client":"c2","type":"return","op":"put","path":"/k","result":"error","ts_ns":{}}}"#,
                t + 5
            ));
        }
        lines.push(
            r#"{"id":2,"client":"c1","type":"invoke","op":"get","path":"/k","ts_ns":1000}"#.into(),
        );
        lines.push(r#"{"id":2,"client":"c1","type":"return","op":"get","path":"/k","result":"get_ok:h1","ts_ns":1100}"#.into());
        let lines = with_linking_rename(lines, 1200);
        assert!(check_lines(&lines).is_ok());
    }

    #[test]
    fn test_many_failed_puts_on_absent_path_may_all_not_apply() {
        // Failed puts on an absent path *could* apply, but a later read sees the
        // path absent, so every one of them must be allowed to not apply. This
        // used to be rejected once more than 15 ambiguous ops pruned that branch.
        let mut lines: Vec<String> = Vec::new();
        for i in 0..20u64 {
            let id = 100 + i;
            let t = 300 + i * 10;
            lines.push(format!(
                r#"{{"id":{id},"client":"c2","type":"invoke","op":"put","path":"/k","data_hash":"x{id}","ts_ns":{t}}}"#
            ));
            lines.push(format!(
                r#"{{"id":{id},"client":"c2","type":"return","op":"put","path":"/k","result":"error","ts_ns":{}}}"#,
                t + 5
            ));
        }
        lines.push(
            r#"{"id":2,"client":"c1","type":"invoke","op":"get","path":"/k","ts_ns":1000}"#.into(),
        );
        lines.push(r#"{"id":2,"client":"c1","type":"return","op":"get","path":"/k","result":"not_found","ts_ns":1100}"#.into());
        let lines = with_linking_rename(lines, 1200);
        assert!(check_lines(&lines).is_ok());
    }

    #[test]
    fn test_self_tests_pass() {
        run_self_tests().expect("self-tests should pass");
    }

    /// The definition, tried out: every order of every choice of the ops that may
    /// have happened.
    fn some_order_explains(ops: &[Operation]) -> bool {
        fn go(ops: &[Operation], left: u32, state: &HashMap<&str, &str>) -> bool {
            let has_to = |i: usize| left >> i & 1 == 1 && !may_not_apply(&ops[i]);
            if !(0..ops.len()).any(has_to) {
                return true;
            }
            (0..ops.len()).filter(|i| left >> i & 1 == 1).any(|i| {
                let before = |j: usize| has_to(j) && ops[j].return_ts < ops[i].invoke_ts;
                if (0..ops.len()).any(before) {
                    return false;
                }
                let mut after: HashMap<&str, &str> = state.clone();
                let result = match &ops[i].op_type {
                    OpType::Put { path, data_hash } if !state.contains_key(path.as_str()) => {
                        after.insert(path, data_hash);
                        OpResult::Ok
                    }
                    OpType::Put { .. } => OpResult::Exists,
                    OpType::Get { path } => match state.get(path.as_str()) {
                        Some(v) => OpResult::GetOk {
                            data_hash: v.to_string(),
                        },
                        None => OpResult::NotFound,
                    },
                    OpType::Delete { path } => match after.remove(path.as_str()) {
                        Some(_) => OpResult::Ok,
                        None => OpResult::NotFound,
                    },
                    OpType::Rename { src, dst } => match state.get(src.as_str()) {
                        None => OpResult::NotFound,
                        Some(_) if state.contains_key(dst.as_str()) => OpResult::Exists,
                        Some(v) => {
                            after.remove(src.as_str());
                            after.insert(dst, v);
                            OpResult::Ok
                        }
                    },
                };
                (may_not_apply(&ops[i]) || result == ops[i].result)
                    && go(ops, left & !(1 << i), &after)
            })
        }
        go(ops, (1 << ops.len()) - 1, &HashMap::new())
    }

    #[test]
    fn the_search_agrees_with_the_definition() {
        let mut seed = 1u64;
        let mut random = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let mut explained = [0, 0];
        for _ in 0..20_000 {
            let path = |r: &mut dyn FnMut(u64) -> u64| ["/a", "/b"][r(2) as usize].to_string();
            let ops: Vec<Operation> = (0..6)
                .map(|id| {
                    let value = |n: u64| format!("v{n}");
                    let first = path(&mut random);
                    let (op_type, results) = match random(5) {
                        0 | 1 => {
                            let data_hash = value(id);
                            let put = OpType::Put {
                                path: first,
                                data_hash,
                            };
                            (put, [OpResult::Ok, OpResult::Ok, OpResult::Exists])
                        }
                        2 => {
                            let data_hash = value(random(6));
                            let found = OpResult::GetOk { data_hash };
                            let get = OpType::Get { path: first };
                            (get, [found.clone(), found, OpResult::NotFound])
                        }
                        3 => {
                            let delete = OpType::Delete { path: first };
                            (delete, [OpResult::Ok, OpResult::Ok, OpResult::NotFound])
                        }
                        _ => {
                            let dst = if first == "/a" { "/b" } else { "/a" }.to_string();
                            let rename = OpType::Rename { src: first, dst };
                            (rename, [OpResult::Ok, OpResult::Exists, OpResult::NotFound])
                        }
                    };
                    let result = match random(10) {
                        0..=2 => OpResult::Error,
                        n => results[n as usize % 3].clone(),
                    };
                    let invoke_ts = 1 + id * 10 + random(5);
                    Operation {
                        id,
                        client: String::new(),
                        op_type,
                        invoke_ts,
                        return_ts: invoke_ts + 1 + random(35),
                        result,
                    }
                })
                .collect();
            let want = some_order_explains(&ops);
            explained[want as usize] += 1;
            assert_eq!(check_linearizability(&ops).is_ok(), want, "{ops:#?}");
        }
        assert!(explained.iter().all(|&n| n > 1_500), "{explained:?}");
    }
}
