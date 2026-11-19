//! Linearizability checking for histories of register operations.
//!
//! The algorithm is Wing and Gong's search with Lowe's memoisation, as used by
//! Porcupine and Knossos: walk the history in time order, try to linearize any
//! operation whose call has happened, backtrack when we hit the return of an
//! operation we have not placed yet. A cache of (set of linearized ops, model
//! state) prunes states we have already explored.
//!
//! Keys are independent registers, so a history is split per key and each
//! part checked on its own (P-compositionality); this keeps the search small.

use crate::kv::{Op, OpResult};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

/// One client operation. `ret == None` means the client never learned the
/// outcome (timeout, crash): it may or may not have taken effect.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistOp {
    pub client: u64,
    pub op: Op,
    pub call: u64,
    pub ret: Option<u64>,
    pub result: Option<OpResult>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Verdict {
    Linearizable,
    Violation,
    /// Search budget exhausted.
    Unknown,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KeyReport {
    pub key: String,
    pub ops: usize,
    pub verdict: Verdict,
    pub steps: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Report {
    pub ops: usize,
    pub indeterminate: usize,
    pub keys: Vec<KeyReport>,
}

impl Report {
    pub fn verdict(&self) -> Verdict {
        if self.keys.iter().any(|k| k.verdict == Verdict::Violation) {
            Verdict::Violation
        } else if self.keys.iter().any(|k| k.verdict == Verdict::Unknown) {
            Verdict::Unknown
        } else {
            Verdict::Linearizable
        }
    }
}

type State = Option<String>;

/// Register model. Returns the new state if `op` with `result` is legal from `s`.
fn step(s: &State, op: &Op, result: &Option<OpResult>) -> Option<State> {
    match (op, result) {
        (Op::Get { .. }, Some(OpResult::Value(v))) => (v == s).then(|| s.clone()),
        (Op::Get { .. }, _) => Some(s.clone()),
        (Op::Put { value, .. }, None | Some(OpResult::Ok)) => Some(Some(value.clone())),
        (Op::Cas { from, to, .. }, Some(OpResult::Cas(true))) => {
            (s == from).then(|| Some(to.clone()))
        }
        (Op::Cas { from, .. }, Some(OpResult::Cas(false))) => (s != from).then(|| s.clone()),
        // Unknown outcome: placed at a point where it applies, it applies.
        // "Never happened" is covered by placing it last.
        (Op::Cas { from, to, .. }, None) => Some(if s == from {
            Some(to.clone())
        } else {
            s.clone()
        }),
        _ => None,
    }
}

pub fn check(history: &[HistOp], budget_per_key: u64) -> Report {
    let mut by_key: BTreeMap<&str, Vec<HistOp>> = BTreeMap::new();
    let mut indeterminate = 0;
    for h in history {
        if h.ret.is_none() {
            indeterminate += 1;
            if h.op.is_read() {
                continue; // a read with no result constrains nothing
            }
        }
        by_key.entry(h.op.key()).or_default().push(h.clone());
    }
    let keys = by_key
        .into_iter()
        .map(|(k, ops)| {
            let (verdict, steps) = check_register(&ops, budget_per_key);
            KeyReport {
                key: k.to_string(),
                ops: ops.len(),
                verdict,
                steps,
            }
        })
        .collect();
    Report {
        ops: history.len(),
        indeterminate,
        keys,
    }
}

const NIL: usize = usize::MAX;

/// Check one register's history. Returns the verdict and search steps used.
pub fn check_register(ops: &[HistOp], budget: u64) -> (Verdict, u64) {
    let n = ops.len();
    if n == 0 {
        return (Verdict::Linearizable, 0);
    }
    // Events: calls sort before returns at equal times (treat as concurrent).
    let mut evs: Vec<(u64, u8, usize)> = Vec::with_capacity(2 * n);
    for (i, o) in ops.iter().enumerate() {
        evs.push((o.call, 0, i));
        evs.push((o.ret.unwrap_or(u64::MAX), 1, i));
    }
    evs.sort();
    // Doubly linked list over events; node 2n is the head sentinel.
    let head = 2 * n;
    let mut next = vec![NIL; 2 * n + 1];
    let mut prev = vec![NIL; 2 * n + 1];
    let mut is_call = vec![false; 2 * n];
    let mut op_of = vec![0usize; 2 * n];
    let mut ret_node = vec![0usize; n];
    let mut last = head;
    for (k, &(_, kind, i)) in evs.iter().enumerate() {
        is_call[k] = kind == 0;
        op_of[k] = i;
        if kind == 1 {
            ret_node[i] = k;
        }
        next[last] = k;
        prev[k] = last;
        last = k;
    }

    let words = n.div_ceil(64);
    let mut lin = vec![0u64; words];
    let mut cache: HashSet<(Vec<u64>, State)> = HashSet::new();
    let mut stack: Vec<(usize, State)> = Vec::new();
    let mut state: State = None;
    let mut entry = next[head];
    let mut steps = 0u64;

    let remove = |x: usize, next: &mut Vec<usize>, prev: &mut Vec<usize>| {
        let (p, q) = (prev[x], next[x]);
        next[p] = q;
        if q != NIL {
            prev[q] = p;
        }
    };
    let restore = |x: usize, next: &mut Vec<usize>, prev: &mut Vec<usize>| {
        let (p, q) = (prev[x], next[x]);
        next[p] = x;
        if q != NIL {
            prev[q] = x;
        }
    };

    loop {
        steps += 1;
        if steps > budget {
            return (Verdict::Unknown, steps);
        }
        if next[head] == NIL {
            return (Verdict::Linearizable, steps);
        }
        if entry == NIL {
            // Cannot happen: every call is followed by its return.
            return (Verdict::Violation, steps);
        }
        if is_call[entry] {
            let i = op_of[entry];
            if let Some(ns) = step(&state, &ops[i].op, &ops[i].result) {
                let mut l2 = lin.clone();
                l2[i / 64] |= 1 << (i % 64);
                if cache.insert((l2.clone(), ns.clone())) {
                    stack.push((entry, std::mem::replace(&mut state, ns)));
                    lin = l2;
                    remove(entry, &mut next, &mut prev);
                    remove(ret_node[i], &mut next, &mut prev);
                    entry = next[head];
                    continue;
                }
            }
            entry = next[entry];
        } else {
            // Reached the return of an op not yet linearized: backtrack.
            let Some((call, st)) = stack.pop() else {
                return (Verdict::Violation, steps);
            };
            let i = op_of[call];
            state = st;
            lin[i / 64] &= !(1 << (i % 64));
            restore(ret_node[i], &mut next, &mut prev);
            restore(call, &mut next, &mut prev);
            entry = next[call];
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(c: u64, call: u64, ret: u64, v: &str) -> HistOp {
        HistOp {
            client: c,
            op: Op::Put {
                key: "k".into(),
                value: v.into(),
            },
            call,
            ret: Some(ret),
            result: Some(OpResult::Ok),
        }
    }
    fn get(c: u64, call: u64, ret: u64, v: Option<&str>) -> HistOp {
        HistOp {
            client: c,
            op: Op::Get { key: "k".into() },
            call,
            ret: Some(ret),
            result: Some(OpResult::Value(v.map(String::from))),
        }
    }

    #[test]
    fn sequential_ok() {
        let h = vec![put(1, 0, 1, "a"), get(2, 2, 3, Some("a"))];
        assert_eq!(check_register(&h, 1000).0, Verdict::Linearizable);
    }

    #[test]
    fn stale_read_after_write_completes_is_a_violation() {
        let h = vec![
            put(1, 0, 1, "a"),
            put(1, 2, 3, "b"),
            get(2, 4, 5, Some("a")),
        ];
        assert_eq!(check_register(&h, 1000).0, Verdict::Violation);
    }

    #[test]
    fn concurrent_read_may_see_either() {
        let h = vec![
            put(1, 0, 1, "a"),
            put(1, 2, 10, "b"),
            get(2, 3, 4, Some("a")),
            get(3, 5, 6, Some("b")),
        ];
        assert_eq!(check_register(&h, 1000).0, Verdict::Linearizable);
        // ...but not go back in time once someone has seen the new value.
        let h = vec![
            put(1, 0, 1, "a"),
            put(1, 2, 10, "b"),
            get(3, 3, 4, Some("b")),
            get(2, 5, 6, Some("a")),
        ];
        assert_eq!(check_register(&h, 1000).0, Verdict::Violation);
    }

    #[test]
    fn indeterminate_write_may_or_may_not_apply() {
        let mut lost = put(1, 0, 0, "a");
        lost.ret = None;
        lost.result = None;
        let h1 = vec![lost.clone(), get(2, 5, 6, Some("a"))];
        let h2 = vec![lost, get(2, 5, 6, None)];
        assert_eq!(check_register(&h1, 1000).0, Verdict::Linearizable);
        assert_eq!(check_register(&h2, 1000).0, Verdict::Linearizable);
    }

    #[test]
    fn cas_semantics() {
        let cas = |c, call, ret, from: Option<&str>, to: &str, ok| HistOp {
            client: c,
            op: Op::Cas {
                key: "k".into(),
                from: from.map(String::from),
                to: to.into(),
            },
            call,
            ret: Some(ret),
            result: Some(OpResult::Cas(ok)),
        };
        // Two concurrent CAS from the same value cannot both succeed.
        let h = vec![
            put(1, 0, 1, "a"),
            cas(2, 2, 5, Some("a"), "b", true),
            cas(3, 2, 5, Some("a"), "c", true),
        ];
        assert_eq!(check_register(&h, 1000).0, Verdict::Violation);
        let h = vec![
            put(1, 0, 1, "a"),
            cas(2, 2, 5, Some("a"), "b", true),
            cas(3, 2, 5, Some("a"), "c", false),
        ];
        assert_eq!(check_register(&h, 1000).0, Verdict::Linearizable);
    }

    #[test]
    fn many_concurrent_ops_terminate() {
        let mut h = Vec::new();
        for i in 0..200u64 {
            h.push(put(i % 5, i * 2, i * 2 + 7, &format!("v{i}")));
            h.push(get(
                10 + i % 5,
                i * 2 + 1,
                i * 2 + 8,
                Some(&format!("v{i}")),
            ));
        }
        assert_eq!(check_register(&h, 10_000_000).0, Verdict::Linearizable);
    }
}
