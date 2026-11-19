//! A KV replica: Raft node + state machine + bookkeeping for client
//! requests. Still free of I/O, so the simulator and the TCP node run the
//! exact same code. The driver contract, after every call:
//!
//! 1. make `out.raft.persist` durable, in order (fsync);
//! 2. only then send `out.raft.messages`;
//! 3. then deliver `out.responses` to clients.

use crate::kv::{Command, Op, OpResult, StateMachine};
use crate::raft::{
    Apply, ConfChange, Config, Entry, HardState, Index, Message, Node, NodeId, Output,
    SnapshotMeta, Term, unwrap_snapshot,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type ReqId = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReadMode {
    /// Reads go through the log like writes (simple, slow).
    Log,
    /// Leader confirms it is still leader with a heartbeat round (§6.4).
    ReadIndex,
    /// Leader serves locally while it holds a quorum-backed lease (needs
    /// bounded clock drift).
    Lease,
}

impl std::str::FromStr for ReadMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "log" => Ok(ReadMode::Log),
            "readindex" | "read-index" => Ok(ReadMode::ReadIndex),
            "lease" => Ok(ReadMode::Lease),
            _ => Err(format!("unknown read mode {s}")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Response {
    Done(OpResult),
    NotLeader(Option<NodeId>),
    /// Outcome unknown (leadership changed); retry with the same seq.
    Retry,
}

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub raft: Config,
    pub read_mode: ReadMode,
    /// Take a snapshot after this many applied entries (0 = never).
    pub snapshot_every: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            raft: Config::default(),
            read_mode: ReadMode::ReadIndex,
            snapshot_every: 1000,
        }
    }
}

#[derive(Default, Debug)]
pub struct ServerOutput {
    pub raft: Output,
    pub responses: Vec<(ReqId, Response)>,
}

pub struct Server {
    pub node: Node,
    pub sm: StateMachine,
    cfg: ServerConfig,
    sm_index: Index,
    pending_writes: BTreeMap<Index, (ReqId, Term)>,
    pending_reads: BTreeMap<u64, (ReqId, String)>,
    ready_reads: Vec<(Index, ReqId, String)>,
    next_ctx: u64,
}

impl Server {
    pub fn new(id: NodeId, peers: Vec<NodeId>, cfg: ServerConfig, seed: u64) -> Server {
        Self::restore(id, peers, cfg, seed, HardState::default(), None, Vec::new())
    }

    pub fn restore(
        id: NodeId,
        peers: Vec<NodeId>,
        cfg: ServerConfig,
        seed: u64,
        hs: HardState,
        snapshot: Option<(SnapshotMeta, Vec<u8>)>,
        entries: Vec<Entry>,
    ) -> Server {
        let (sm, sm_index) = match &snapshot {
            Some((meta, data)) => (StateMachine::restore(&unwrap_snapshot(data).1), meta.index),
            None => (StateMachine::default(), 0),
        };
        let node = Node::restore(id, peers, cfg.raft.clone(), seed, hs, snapshot, entries);
        Server {
            node,
            sm,
            cfg,
            sm_index,
            pending_writes: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            ready_reads: Vec::new(),
            next_ctx: 0,
        }
    }

    pub fn applied_index(&self) -> Index {
        self.sm_index
    }

    pub fn tick(&mut self, out: &mut ServerOutput) {
        self.node.tick(&mut out.raft);
        self.post(out);
    }

    pub fn step(&mut self, from: NodeId, msg: Message, out: &mut ServerOutput) {
        self.node.step(from, msg, &mut out.raft);
        self.post(out);
    }

    /// Send batched entries to followers. Drivers call this once per batch of
    /// inputs (or after every input when batching is off).
    pub fn flush(&mut self, out: &mut ServerOutput) {
        self.node.flush(&mut out.raft);
        self.post(out);
    }

    pub fn conf_change(
        &mut self,
        change: ConfChange,
        out: &mut ServerOutput,
    ) -> Result<Index, String> {
        let r = self.node.propose_conf_change(change, &mut out.raft);
        self.post(out);
        r
    }

    pub fn transfer_leadership(&mut self, to: NodeId, out: &mut ServerOutput) -> bool {
        let ok = self.node.transfer_leadership(to, &mut out.raft);
        self.post(out);
        ok
    }

    pub fn request(&mut self, rid: ReqId, cmd: Command, out: &mut ServerOutput) {
        if let Op::Get { key } = &cmd.op {
            match self.cfg.read_mode {
                ReadMode::Log => {}
                ReadMode::Lease if self.node.lease_valid() => {
                    let v = self.sm.get(key);
                    out.responses
                        .push((rid, Response::Done(OpResult::Value(v))));
                    return;
                }
                ReadMode::ReadIndex | ReadMode::Lease => {
                    self.next_ctx += 1;
                    let ctx = self.next_ctx;
                    match self.node.read_index(ctx, &mut out.raft) {
                        Ok(()) => {
                            self.pending_reads.insert(ctx, (rid, key.clone()));
                        }
                        Err(hint) => out.responses.push((rid, Response::NotLeader(hint))),
                    }
                    self.post(out);
                    return;
                }
            }
        }
        let data = bincode::serialize(&cmd).unwrap();
        match self.node.propose(data, &mut out.raft) {
            Ok((index, term)) => {
                self.pending_writes.insert(index, (rid, term));
            }
            Err(hint) => out.responses.push((rid, Response::NotLeader(hint))),
        }
        self.post(out);
    }

    fn post(&mut self, out: &mut ServerOutput) {
        for a in std::mem::take(&mut out.raft.apply) {
            match a {
                Apply::Entry(e) => self.apply_entry(e, out),
                Apply::Snapshot { meta, data } => {
                    self.sm = StateMachine::restore(&data);
                    self.sm_index = meta.index;
                    let stale: Vec<Index> = self
                        .pending_writes
                        .range(..=meta.index)
                        .map(|(i, _)| *i)
                        .collect();
                    for i in stale {
                        let (rid, _) = self.pending_writes.remove(&i).unwrap();
                        out.responses.push((rid, Response::Retry));
                    }
                }
            }
        }
        for r in std::mem::take(&mut out.raft.reads) {
            if let Some((rid, key)) = self.pending_reads.remove(&r.ctx) {
                self.ready_reads.push((r.index, rid, key));
            }
        }
        for ctx in std::mem::take(&mut out.raft.dropped_reads) {
            if let Some((rid, _)) = self.pending_reads.remove(&ctx) {
                out.responses
                    .push((rid, Response::NotLeader(self.node.leader())));
            }
        }
        if !self.ready_reads.is_empty() {
            let applied = self.sm_index;
            let sm = &self.sm;
            self.ready_reads.retain(|(idx, rid, key)| {
                if *idx <= applied {
                    out.responses
                        .push((*rid, Response::Done(OpResult::Value(sm.get(key)))));
                    false
                } else {
                    true
                }
            });
        }
        if !self.node.is_leader() {
            // Our proposals may or may not commit; the client retries with the
            // same seq and the session table keeps the effect single.
            let hint = self.node.leader();
            for (_, (rid, _)) in std::mem::take(&mut self.pending_writes) {
                out.responses.push((rid, Response::Retry));
            }
            for (_, (rid, _)) in std::mem::take(&mut self.pending_reads) {
                out.responses.push((rid, Response::NotLeader(hint)));
            }
            for (_, rid, _) in std::mem::take(&mut self.ready_reads) {
                out.responses.push((rid, Response::NotLeader(hint)));
            }
        }
        let every = self.cfg.snapshot_every;
        if every > 0 && self.sm_index >= self.node.snapshot_meta().index + every {
            let data = self.sm.snapshot();
            self.node.compact(self.sm_index, data, &mut out.raft);
        }
    }

    fn apply_entry(&mut self, e: Entry, out: &mut ServerOutput) {
        self.sm_index = e.index;
        let result = if e.data.is_empty() {
            None
        } else {
            let cmd: Command = bincode::deserialize(&e.data).expect("valid command");
            self.sm.apply(&cmd)
        };
        if let Some((rid, term)) = self.pending_writes.remove(&e.index) {
            let resp = match result {
                Some(r) if term == e.term => Response::Done(r),
                _ => Response::Retry,
            };
            out.responses.push((rid, resp));
        }
    }
}
