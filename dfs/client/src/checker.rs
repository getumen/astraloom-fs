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

/// State of all registers being tracked.
type RegisterState = HashMap<String, Option<String>>;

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

/// Whether some order explains all results. The paths are empty at first.
/// `ops` is in the order in which they began.
fn is_linearizable(ops: &[&Operation]) -> bool {
    let paths = ops.iter().flat_map(|op| paths_of(op));
    let empty: RegisterState = paths.map(|p| (p.to_string(), None)).collect();
    let mut remaining: Vec<usize> = (0..ops.len()).collect();
    try_linearize(
        ops,
        &empty,
        &mut Vec::new(),
        &mut remaining,
        &mut HashSet::new(),
    )
}

/// Recursive backtracking linearizability search.
///
/// Tries to schedule one of the `remaining` ops next, checking that the
/// observed result is consistent with the current state.
/// Memo key for the search: the set of not-yet-linearized ops plus the register state.
/// Two search nodes with the same key have the same future, so a failed key never
/// needs to be explored again (the standard WGL optimization).
type MemoKey = (Vec<usize>, Vec<(String, Option<String>)>);

fn memo_key(remaining: &[usize], state: &RegisterState) -> MemoKey {
    // `remaining` stays sorted: ops are removed and re-inserted at the same position.
    let mut st: Vec<(String, Option<String>)> =
        state.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    st.sort();
    (remaining.to_vec(), st)
}

fn try_linearize(
    ops: &[&Operation],
    state: &RegisterState,
    linearized: &mut Vec<usize>,
    remaining: &mut Vec<usize>,
    visited: &mut HashSet<MemoKey>,
) -> bool {
    if remaining.is_empty() {
        return true;
    }
    let key = memo_key(remaining, state);
    if visited.contains(&key) {
        return false;
    }
    if try_linearize_step(ops, state, linearized, remaining, visited) {
        return true;
    }
    visited.insert(key);
    false
}

fn try_linearize_step(
    ops: &[&Operation],
    state: &RegisterState,
    linearized: &mut Vec<usize>,
    remaining: &mut Vec<usize>,
    visited: &mut HashSet<MemoKey>,
) -> bool {
    // An op comes before every op that began after it had returned.
    let min_return = remaining
        .iter()
        .filter(|&&i| !may_not_apply(ops[i]))
        .map(|&i| ops[i].return_ts)
        .min();
    let Some(min_return) = min_return else {
        return true; // none of the others has to have happened
    };
    let candidates = remaining
        .iter()
        .filter(|&&i| ops[i].invoke_ts <= min_return);
    let candidates: Vec<usize> = candidates.copied().collect();
    for idx in candidates {
        let op = ops[idx];
        let after = if may_not_apply(op) {
            // Left for later, or for ever, if it changes nothing now.
            apply_op(op, state, true).filter(|new| new != state)
        } else {
            check_and_apply(op, state)
        };
        let Some(after) = after else {
            continue;
        };
        let pos = remaining.iter().position(|&x| x == idx).unwrap();
        remaining.remove(pos);
        linearized.push(idx);
        if try_linearize(ops, &after, linearized, remaining, visited) {
            return true;
        }
        linearized.pop();
        remaining.insert(pos, idx);
    }
    false
}

/// An op that did not return, or with an error. It can have taken effect at any
/// time since it began, also after the error: it can still have been on its way
/// at a server. Or never.
fn may_not_apply(op: &Operation) -> bool {
    op.return_ts == 0 || matches!(op.result, OpResult::Error | OpResult::Unknown)
}

/// Check whether `op`'s observed result is consistent with `state`, and if so,
/// return the new state after applying the op.
fn check_and_apply(op: &Operation, state: &RegisterState) -> Option<RegisterState> {
    let mut new_state = state.clone();

    match &op.op_type {
        OpType::Put { path, data_hash } => {
            // Puts are create-if-absent: they succeed only on an absent path.
            let exists = new_state.get(path).cloned().unwrap_or(None).is_some();
            match &op.result {
                OpResult::Ok | OpResult::PutOk { .. } => {
                    if exists {
                        return None;
                    }
                    new_state.insert(path.clone(), Some(data_hash.clone()));
                    Some(new_state)
                }
                OpResult::Exists => {
                    if exists {
                        Some(new_state)
                    } else {
                        None
                    }
                }
                OpResult::Error => {
                    // Could have applied or not
                    None // handled by caller as ambiguous
                }
                _ => Some(new_state), // treat unexpected results leniently
            }
        }
        OpType::Get { path } => {
            let current = new_state.get(path).cloned().unwrap_or(None);
            match &op.result {
                OpResult::GetOk { data_hash } => {
                    if current.as_deref() == Some(data_hash.as_str()) {
                        Some(new_state)
                    } else {
                        None // stale or wrong read
                    }
                }
                OpResult::NotFound => {
                    if current.is_none() {
                        Some(new_state)
                    } else {
                        None // should have found data
                    }
                }
                OpResult::Ok => {
                    // Ambiguous — treat as not-found
                    if current.is_none() {
                        Some(new_state)
                    } else {
                        None
                    }
                }
                _ => Some(new_state),
            }
        }
        OpType::Delete { path } => match &op.result {
            OpResult::Ok => {
                let deleted = new_state.insert(path.clone(), None);
                deleted.flatten().map(|_| new_state)
            }
            OpResult::NotFound => {
                if new_state.get(path).cloned().unwrap_or(None).is_none() {
                    Some(new_state)
                } else {
                    None
                }
            }
            _ => {
                new_state.insert(path.clone(), None);
                Some(new_state)
            }
        },
        OpType::Rename { src, dst } => {
            let src_val = new_state.get(src).cloned().unwrap_or(None);
            let dst_exists = new_state.get(dst).cloned().unwrap_or(None).is_some();
            match &op.result {
                OpResult::Ok => {
                    // Atomic rename: dst gets src's value, src becomes empty.
                    // It replaces nothing.
                    if src_val.is_some() && !dst_exists {
                        new_state.insert(dst.clone(), src_val);
                        new_state.insert(src.clone(), None);
                        Some(new_state)
                    } else {
                        None // can't rename if src doesn't exist
                    }
                }
                // Without a source it is not found, whatever the destination has.
                OpResult::Exists => (src_val.is_some() && dst_exists).then_some(new_state),
                OpResult::NotFound => {
                    // Source didn't exist
                    if src_val.is_none() {
                        Some(new_state)
                    } else {
                        None
                    }
                }
                OpResult::Error => None, // ambiguous
                _ => Some(new_state),
            }
        }
    }
}

/// Apply an op's effect to state unconditionally (for crashed/error ops).
fn apply_op(op: &Operation, state: &RegisterState, applied: bool) -> Option<RegisterState> {
    if !applied {
        return Some(state.clone());
    }
    let mut new_state = state.clone();
    match &op.op_type {
        OpType::Put { path, data_hash } => {
            // Create-if-absent: a put on an existing path cannot have applied.
            if new_state.get(path).cloned().unwrap_or(None).is_some() {
                return None;
            }
            new_state.insert(path.clone(), Some(data_hash.clone()));
            Some(new_state)
        }
        OpType::Get { .. } => Some(new_state), // reads don't change state
        OpType::Delete { path } => {
            new_state.insert(path.clone(), None);
            Some(new_state)
        }
        OpType::Rename { src, dst } => {
            let src_val = new_state.get(src).cloned().unwrap_or(None);
            if src_val.is_some() {
                if new_state.get(dst).cloned().unwrap_or(None).is_some() {
                    return None; // it would have been refused
                }
                new_state.insert(dst.clone(), src_val);
                new_state.insert(src.clone(), None);
                Some(new_state)
            } else {
                // Can't rename non-existent source
                Some(new_state)
            }
        }
    }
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
}
