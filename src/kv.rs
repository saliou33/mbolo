//! The replicated state machine: a string map with get/put/cas, plus a
//! session table that makes retried client commands take effect once.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type ClientId = u64;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Op {
    Get {
        key: String,
    },
    Put {
        key: String,
        value: String,
    },
    /// Set `key` to `to` if its current value equals `from` (None = absent).
    Cas {
        key: String,
        from: Option<String>,
        to: String,
    },
}

impl Op {
    pub fn key(&self) -> &str {
        match self {
            Op::Get { key } | Op::Put { key, .. } | Op::Cas { key, .. } => key,
        }
    }
    pub fn is_read(&self) -> bool {
        matches!(self, Op::Get { .. })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OpResult {
    Value(Option<String>),
    Ok,
    Cas(bool),
}

/// A client command. `seq` increases by one per new operation of a client;
/// retries of the same operation reuse it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub client: ClientId,
    pub seq: u64,
    pub op: Op,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateMachine {
    data: BTreeMap<String, String>,
    /// client -> (last applied seq, its result)
    sessions: BTreeMap<ClientId, (u64, OpResult)>,
}

impl StateMachine {
    pub fn get(&self, key: &str) -> Option<String> {
        self.data.get(key).cloned()
    }

    /// Apply a committed command. Returns None for a stale duplicate (an
    /// older seq than one already applied: nobody is waiting for it).
    pub fn apply(&mut self, cmd: &Command) -> Option<OpResult> {
        if let Some((seq, res)) = self.sessions.get(&cmd.client) {
            if cmd.seq == *seq {
                return Some(res.clone()); // retry of an applied command
            }
            if cmd.seq < *seq {
                return None;
            }
        }
        let res = match &cmd.op {
            Op::Get { key } => OpResult::Value(self.data.get(key).cloned()),
            Op::Put { key, value } => {
                self.data.insert(key.clone(), value.clone());
                OpResult::Ok
            }
            Op::Cas { key, from, to } => {
                if self.data.get(key) == from.as_ref() {
                    self.data.insert(key.clone(), to.clone());
                    OpResult::Cas(true)
                } else {
                    OpResult::Cas(false)
                }
            }
        };
        self.sessions.insert(cmd.client, (cmd.seq, res.clone()));
        Some(res)
    }

    pub fn snapshot(&self) -> Vec<u8> {
        bincode::serialize(self).unwrap()
    }

    pub fn restore(data: &[u8]) -> StateMachine {
        if data.is_empty() {
            return StateMachine::default();
        }
        bincode::deserialize(data).expect("valid snapshot")
    }

    /// Every key and value, in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &String)> {
        self.data.iter()
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
    pub fn digest(&self) -> u64 {
        let mut h = crc32fast::Hasher::new();
        h.update(&self.snapshot());
        h.finalize() as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(client: u64, seq: u64, k: &str, v: &str) -> Command {
        Command {
            client,
            seq,
            op: Op::Put {
                key: k.into(),
                value: v.into(),
            },
        }
    }

    #[test]
    fn retried_command_applies_once() {
        let mut sm = StateMachine::default();
        let cas = Command {
            client: 1,
            seq: 1,
            op: Op::Cas {
                key: "k".into(),
                from: None,
                to: "a".into(),
            },
        };
        assert_eq!(sm.apply(&cas), Some(OpResult::Cas(true)));
        // The retry finds the key already set, but must report the original result.
        assert_eq!(sm.apply(&cas), Some(OpResult::Cas(true)));
        assert_eq!(sm.get("k").as_deref(), Some("a"));
    }

    #[test]
    fn stale_duplicate_is_ignored() {
        let mut sm = StateMachine::default();
        sm.apply(&put(1, 1, "k", "a"));
        sm.apply(&put(1, 2, "k", "b"));
        assert_eq!(sm.apply(&put(1, 1, "k", "a")), None);
        assert_eq!(sm.get("k").as_deref(), Some("b"));
    }

    #[test]
    fn snapshot_roundtrip_keeps_sessions() {
        let mut sm = StateMachine::default();
        sm.apply(&put(7, 3, "x", "1"));
        let sm2 = StateMachine::restore(&sm.snapshot());
        assert_eq!(sm, sm2);
    }
}
