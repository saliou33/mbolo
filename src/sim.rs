//! Deterministic simulation testing.
//!
//! One seed drives everything: message latency, drops, duplicates (and hence
//! reordering), partitions, crashes (including crashes in the middle of a
//! write), per-node clock rates, client behaviour. The cluster runs the real
//! [`Server`] code; only time, network and disk are simulated. A run is a
//! pure function of (seed, config), so any failure replays exactly.
//!
//! Checked continuously: election safety, log matching, leader completeness,
//! state machine safety (committed entries never change). Checked at the end:
//! linearizability of the client history, replica convergence, liveness once
//! faults stop.

use crate::check::{self, HistOp, Verdict};
use crate::kv::{Command, Op, OpResult};
use crate::raft::{
    Bugs, ConfChange, Config, Entry, Envelope, HardState, Index, NodeId, Persist, Role,
    SnapshotMeta, Term,
};
use crate::rng::Rng;
use crate::server::{ReadMode, ReqId, Response, Server, ServerConfig, ServerOutput};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub const MS: u64 = 1_000; // time unit: microseconds

#[derive(Clone, Debug)]
pub struct SimConfig {
    pub seed: u64,
    pub nodes: usize,
    pub duration: u64,
    /// Faults stop this long before the end; the cluster must recover.
    pub quiet: u64,
    pub clients: usize,
    pub keys: usize,
    pub latency: (u64, u64),
    pub drop: f64,
    pub dup: f64,
    pub split_votes: bool,
    /// Start with voters {1,2,3} of 5 nodes and add/remove voters as a fault.
    pub membership: bool,
    /// Probability that a message is delayed by up to `slow_max` (network
    /// hiccups; lets very old messages arrive after elections and restarts).
    pub slow: f64,
    pub slow_max: u64,
    pub nemesis_every: (u64, u64),
    pub crashes: bool,
    pub partitions: bool,
    /// Probability that a node crashes in the middle of persisting an output.
    pub torn_crash: f64,
    /// Max relative clock-rate error per node (0.02 = +-2%).
    pub drift: f64,
    pub read_mode: ReadMode,
    pub snapshot_every: u64,
    pub bugs: Bugs,
    /// Disk bug: on crash, also lose the last batch that was reported synced.
    pub fsync_lies: bool,
    pub trace: bool,
    /// Random faults (crashes, partitions, transfers, membership). Off for
    /// the interactive visualizer, where the visitor injects faults.
    pub nemesis: bool,
    /// Record messages, faults and client results for the visualizer
    /// ([`Sim::take_records`]). Recording never touches the PRNG, so a
    /// recorded run is the same run as an unrecorded one.
    pub record: bool,
    /// Clients stay idle until [`Sim::client_put`] is called (the page's
    /// step-by-step demo); with `record`, client messages are recorded too,
    /// the client being node 0. Off in every test run.
    pub manual_clients: bool,
}

impl SimConfig {
    pub fn new(seed: u64) -> SimConfig {
        let mut r = Rng::new(seed ^ 0xC0FFEE);
        SimConfig {
            seed,
            nodes: if r.chance(0.5) { 3 } else { 5 },
            membership: false,
            duration: 12_000 * MS,
            quiet: 4_000 * MS,
            clients: 4,
            keys: 3,
            latency: (100, if r.chance(0.3) { 20 * MS } else { 5 * MS }),
            split_votes: r.chance(0.3),
            drop: r.f64() * 0.1,
            dup: r.f64() * 0.05,
            slow: 0.01,
            slow_max: 2_000 * MS,
            nemesis_every: (100 * MS, 1_500 * MS),
            crashes: true,
            partitions: true,
            torn_crash: 0.002,
            drift: 0.02,
            read_mode: ReadMode::ReadIndex,
            snapshot_every: 40,
            bugs: Bugs::default(),
            fsync_lies: false,
            trace: false,
            nemesis: true,
            record: false,
            manual_clients: false,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct SimStats {
    pub events: u64,
    pub messages: u64,
    pub dropped: u64,
    pub crashes: u64,
    pub torn_crashes: u64,
    pub partitions: u64,
    pub conf_changes: u64,
    pub elections: u64,
    pub max_term: u64,
    pub snapshots_installed: u64,
    pub ops_ok: u64,
    pub ops_indeterminate: u64,
    pub commit: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct SimResult {
    pub seed: u64,
    pub failure: Option<String>,
    pub stats: SimStats,
    /// Hash of the event trace, to verify determinism.
    pub fingerprint: u64,
}

/// What the visualizer sees (only when [`SimConfig::record`] is set).
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "t")]
pub enum Rec {
    /// A message between nodes: sent at `sent`, arrives at `at` (both in
    /// microseconds). `drop`: lost by the network on the way.
    #[serde(rename = "m")]
    Msg {
        from: NodeId,
        to: NodeId,
        kind: &'static str,
        n: usize,
        sent: u64,
        at: u64,
        drop: bool,
    },
    /// A message reached a cut link or a crashed node and was discarded.
    #[serde(rename = "l")]
    Lost { from: NodeId, to: NodeId, at: u64 },
    #[serde(rename = "f")]
    Fault { at: u64, what: String },
    /// A client operation completed.
    #[serde(rename = "o")]
    Op {
        at: u64,
        node: NodeId,
        op: String,
        res: String,
    },
}

/// One node as the visualizer draws it.
#[derive(Clone, Debug, Serialize)]
pub struct NodeView {
    pub id: NodeId,
    pub up: bool,
    pub role: &'static str,
    pub term: Term,
    pub leader: Option<NodeId>,
    pub voted_for: Option<NodeId>,
    pub commit: Index,
    pub applied: Index,
    pub last: Index,
    pub snapshot: Index,
    pub voters: Vec<NodeId>,
    /// The last few log entries: (index, term, label).
    pub log: Vec<(Index, Term, String)>,
    pub keys: Vec<(String, String)>,
}

fn msg_kind(m: &crate::raft::Message) -> (&'static str, usize) {
    use crate::raft::Message as M;
    match m {
        M::RequestVote { pre_vote: true, .. } => ("prevote", 0),
        M::RequestVote { .. } => ("vote", 0),
        M::RequestVoteResp { granted: true, .. } => ("vote-yes", 0),
        M::RequestVoteResp { .. } => ("vote-no", 0),
        M::AppendEntries { entries, .. } if entries.is_empty() => ("heartbeat", 0),
        M::AppendEntries { entries, .. } => ("append", entries.len()),
        M::AppendEntriesResp { success: true, .. } => ("ack", 0),
        M::AppendEntriesResp { .. } => ("nack", 0),
        M::InstallSnapshot { .. } => ("snapshot", 0),
        M::InstallSnapshotResp { .. } => ("ack", 0),
        M::TimeoutNow { .. } => ("timeout-now", 0),
    }
}

fn op_label(op: &Op) -> String {
    match op {
        Op::Get { key } => format!("get {key}"),
        Op::Put { key, value } => format!("put {key}={value}"),
        Op::Cas { key, from, to } => {
            format!("cas {key} {}->{to}", from.as_deref().unwrap_or("nil"))
        }
    }
}

fn entry_label(e: &Entry) -> String {
    if let Some(v) = &e.conf {
        return format!("voters {v:?}");
    }
    if e.data.is_empty() {
        return "no-op".into();
    }
    match bincode::deserialize::<Command>(&e.data) {
        Ok(c) => op_label(&c.op),
        Err(_) => "?".into(),
    }
}

#[derive(Clone, Debug)]
enum Ev {
    Tick(NodeId, u64),
    Net(Envelope),
    ClientReq {
        node: NodeId,
        rid: ReqId,
        cmd: Command,
    },
    ClientResp {
        rid: ReqId,
        resp: Response,
    },
    ClientTimeout {
        client: usize,
        rid: ReqId,
    },
    ClientNext {
        client: usize,
    },
    ClientResend {
        client: usize,
    },
    Nemesis,
    Restart(NodeId),
    Heal,
    EndFaults,
}

#[derive(Clone, Debug, Default)]
struct Disk {
    hs: HardState,
    snapshot: Option<(SnapshotMeta, Vec<u8>)>,
    log: Vec<Entry>,
}

impl Disk {
    fn snap_index(&self) -> Index {
        self.snapshot.as_ref().map(|s| s.0.index).unwrap_or(0)
    }
    fn term_at(&self, i: Index) -> Option<Term> {
        if i == 0 {
            return Some(0);
        }
        if let Some((m, _)) = &self.snapshot {
            if i == m.index {
                return Some(m.term);
            }
        }
        let si = self.snap_index();
        if i <= si {
            return None;
        }
        self.log.get((i - si - 1) as usize).map(|e| e.term)
    }
    fn apply(&mut self, p: &Persist) {
        match p {
            Persist::HardState(h) => self.hs = *h,
            Persist::Truncate { from } => {
                let si = self.snap_index();
                if *from > si {
                    self.log.truncate((*from - si - 1) as usize);
                }
            }
            Persist::Append(es) => {
                if let Some(f) = es.first() {
                    assert_eq!(
                        f.index,
                        self.snap_index() + self.log.len() as Index + 1,
                        "non-contiguous append"
                    );
                }
                self.log.extend(es.iter().cloned());
            }
            Persist::Snapshot { meta, data } => {
                let si = self.snap_index();
                let drop = (meta.index.saturating_sub(si) as usize).min(self.log.len());
                self.log.drain(..drop);
                self.snapshot = Some((*meta, data.clone()));
            }
        }
    }
}

struct SimNode {
    server: Option<Server>,
    disk: Disk,
    before_last_batch: Option<Disk>,
    tick_us: u64,
    incarnation: u64,
    was_leader_term: Option<Term>,
    commit_seen: Index,
    last_role: Option<(Role, Term, Option<NodeId>)>,
}

struct Cur {
    hist: usize,
    rid: ReqId,
    cmd: Command,
}

struct SimClient {
    seq: u64,
    target: NodeId,
    cur: Option<Cur>,
    seen: BTreeMap<String, Option<String>>,
}

pub struct Sim {
    cfg: SimConfig,
    rc: Config,
    rng: Rng,
    now: u64,
    seq: u64,
    queue: BTreeMap<(u64, u64), Ev>,
    nodes: BTreeMap<NodeId, SimNode>,
    blocked: BTreeSet<(NodeId, NodeId)>,
    faults_on: bool,
    clients: Vec<SimClient>,
    rid_owner: HashMap<ReqId, usize>,
    next_rid: ReqId,
    history: Vec<HistOp>,
    last_completion: u64,
    stats: SimStats,
    fp: u64,
    // invariants
    leaders: BTreeMap<Term, NodeId>,
    entries: HashMap<(Index, Term), (u32, Term)>,
    committed: BTreeMap<Index, Term>,
    failure: Option<String>,
    recs: Vec<Rec>,
}

fn raft_config(cfg: &SimConfig, r: &mut Rng) -> Config {
    let pipeline = r.chance(0.5);
    Config {
        election_ticks_min: 15,
        // A narrow randomisation range makes split votes (two candidates in
        // one term) common, which some bugs need.
        election_ticks_max: if cfg.split_votes { 17 } else { 30 },
        heartbeat_ticks: 3,
        max_entries_per_msg: if r.chance(0.3) { 1 } else { 16 },
        max_inflight: if pipeline { 4 } else { 1 },
        pre_vote: r.chance(0.7),
        check_quorum: cfg.read_mode == ReadMode::Lease || r.chance(0.7),
        lease_ticks: 10,
        bugs: cfg.bugs,
    }
}

impl Sim {
    pub fn new(cfg: SimConfig) -> Sim {
        let mut rng = Rng::new(cfg.seed);
        let rc = raft_config(&cfg, &mut rng);
        let ids: Vec<NodeId> = (1..=cfg.nodes as NodeId).collect();
        let voters: Vec<NodeId> = if cfg.membership {
            vec![1, 2, 3]
        } else {
            ids.clone()
        };
        let mut nodes = BTreeMap::new();
        for &id in &ids {
            let drift = 1.0 + (rng.f64() * 2.0 - 1.0) * cfg.drift;
            let sc = ServerConfig {
                raft: rc.clone(),
                read_mode: cfg.read_mode,
                snapshot_every: cfg.snapshot_every,
            };
            nodes.insert(
                id,
                SimNode {
                    server: Some(Server::new(id, voters.clone(), sc, rng.next_u64())),
                    disk: Disk::default(),
                    before_last_batch: None,
                    tick_us: (10.0 * MS as f64 * drift) as u64,
                    incarnation: 0,
                    was_leader_term: None,
                    commit_seen: 0,
                    last_role: None,
                },
            );
        }
        let clients = (0..cfg.clients)
            .map(|i| SimClient {
                seq: 0,
                target: (i % cfg.nodes) as NodeId + 1,
                cur: None,
                seen: BTreeMap::new(),
            })
            .collect();
        let mut sim = Sim {
            rng,
            now: 0,
            seq: 0,
            queue: BTreeMap::new(),
            nodes,
            blocked: BTreeSet::new(),
            faults_on: true,
            clients,
            rid_owner: HashMap::new(),
            next_rid: 0,
            history: Vec::new(),
            last_completion: 0,
            stats: SimStats::default(),
            fp: 0xcbf2_9ce4_8422_2325,
            leaders: BTreeMap::new(),
            entries: HashMap::new(),
            committed: BTreeMap::new(),
            failure: None,
            recs: Vec::new(),
            rc,
            cfg,
        };
        for id in ids {
            let t = sim.nodes[&id].tick_us;
            sim.schedule(t, Ev::Tick(id, 0));
        }
        let auto = if sim.cfg.manual_clients {
            0
        } else {
            sim.cfg.clients
        };
        for c in 0..auto {
            let d = sim.rng.range(300 * MS, 600 * MS);
            sim.schedule(d, Ev::ClientNext { client: c });
        }
        let d = sim
            .rng
            .range(sim.cfg.nemesis_every.0, sim.cfg.nemesis_every.1);
        sim.schedule(1_000 * MS + d, Ev::Nemesis);
        let end = sim.cfg.duration - sim.cfg.quiet;
        sim.schedule(end, Ev::EndFaults);
        sim
    }

    fn schedule(&mut self, delay: u64, ev: Ev) {
        self.seq += 1;
        self.queue.insert((self.now + delay, self.seq), ev);
    }

    fn fail(&mut self, msg: String) {
        if self.failure.is_none() {
            self.failure = Some(format!("t={}ms: {}", self.now / MS, msg));
        }
    }

    fn mix(&mut self, x: u64) {
        self.fp ^= x;
        self.fp = self.fp.wrapping_mul(0x100_0000_01b3);
    }

    fn trace(&self, s: impl FnOnce() -> String) {
        if self.cfg.trace {
            println!("{:>9.3}ms {}", self.now as f64 / MS as f64, s());
        }
    }

    pub fn run(mut self) -> SimResult {
        while self.step_one(self.cfg.duration) {}
        self.finish()
    }

    /// Process the next event if it is due at or before `until` (and the
    /// run has neither ended nor failed). Returns false when nothing ran.
    fn step_one(&mut self, until: u64) -> bool {
        let Some((&(t, s), _)) = self.queue.iter().next() else {
            return false;
        };
        if t > self.cfg.duration || self.failure.is_some() {
            return false;
        }
        if self.stats.events > 5_000_000 {
            self.fail("event budget exceeded (message storm or livelock)".into());
            return false;
        }
        if t > until {
            return false;
        }
        let ev = self.queue.remove(&(t, s)).unwrap();
        self.now = t;
        self.stats.events += 1;
        self.mix(t);
        self.event(ev);
        true
    }

    /// Run the end-of-run checks and return the result.
    pub fn finish(mut self) -> SimResult {
        if self.failure.is_none() {
            self.final_checks();
        }
        self.stats.max_term = self.leaders.keys().last().copied().unwrap_or(0);
        self.stats.commit = self.committed.keys().last().copied().unwrap_or(0);
        SimResult {
            seed: self.cfg.seed,
            failure: self.failure,
            stats: self.stats,
            fingerprint: self.fp,
        }
    }

    fn event(&mut self, ev: Ev) {
        match ev {
            Ev::Tick(id, inc) => {
                let n = &self.nodes[&id];
                if n.server.is_none() || n.incarnation != inc {
                    return;
                }
                let jitter = self.rng.range(0, n.tick_us / 20);
                let next = n.tick_us + jitter;
                self.schedule(next, Ev::Tick(id, inc));
                let mut out = ServerOutput::default();
                let srv = self.nodes.get_mut(&id).unwrap().server.as_mut().unwrap();
                srv.tick(&mut out);
                srv.flush(&mut out);
                self.handle_output(id, out);
            }
            Ev::Net(env) => {
                if self.blocked.contains(&(env.from, env.to)) {
                    self.stats.dropped += 1;
                    self.record_lost(env.from, env.to);
                    return;
                }
                self.mix(env.from * 31 + env.to);
                let Some(srv) = self.nodes.get_mut(&env.to).unwrap().server.as_mut() else {
                    self.record_lost(env.from, env.to);
                    return;
                };
                let mut out = ServerOutput::default();
                let to = env.to;
                srv.step(env.from, env.msg, &mut out);
                srv.flush(&mut out);
                self.handle_output(to, out);
            }
            Ev::ClientReq { node, rid, cmd } => {
                let Some(srv) = self.nodes.get_mut(&node).unwrap().server.as_mut() else {
                    if self.cfg.manual_clients {
                        self.record_lost(0, node);
                    }
                    return;
                };
                let mut out = ServerOutput::default();
                srv.request(rid, cmd, &mut out);
                srv.flush(&mut out);
                self.handle_output(node, out);
            }
            Ev::ClientResp { rid, resp } => self.client_response(rid, resp),
            Ev::ClientTimeout { client, rid } => {
                if self.clients[client].cur.as_ref().map(|c| c.rid) == Some(rid) {
                    self.trace(|| format!("client {client} timeout rid {rid}"));
                    let n = self.cfg.nodes as NodeId;
                    let c = &mut self.clients[client];
                    c.target = c.target % n + 1;
                    self.send_current(client);
                }
            }
            Ev::ClientNext { client } => self.client_next(client),
            Ev::ClientResend { client } => {
                if self.clients[client].cur.as_ref().map(|c| c.rid) == Some(0) {
                    self.send_current(client);
                }
            }
            Ev::Nemesis => self.nemesis(),
            Ev::Restart(id) => self.restart(id),
            Ev::Heal => {
                self.blocked.clear();
                self.trace(|| "heal".into());
                self.note(|| "network healed".into());
            }
            Ev::EndFaults => {
                self.faults_on = false;
                self.blocked.clear();
                let down: Vec<NodeId> = self
                    .nodes
                    .iter()
                    .filter(|(_, n)| n.server.is_none())
                    .map(|(&i, _)| i)
                    .collect();
                for id in down {
                    self.restart(id);
                }
                self.trace(|| "faults end; all healed".into());
            }
        }
    }

    // ----- nodes, disks, invariants -----------------------------------------

    fn handle_output(&mut self, id: NodeId, out: ServerOutput) {
        let ServerOutput { raft, responses } = out;
        // 1. Persist. Possibly crash part-way through (a torn write: the
        // tail of the batch never reached the disk; checksums discard it).
        if !raft.persist.is_empty() {
            let torn = self.faults_on && self.cfg.crashes && self.rng.chance(self.cfg.torn_crash);
            if self.cfg.fsync_lies {
                let d = self.nodes[&id].disk.clone();
                self.nodes.get_mut(&id).unwrap().before_last_batch = Some(d);
            }
            let cut = if torn {
                self.rng.range(0, raft.persist.len() as u64 - 1) as usize
            } else {
                raft.persist.len()
            };
            for (k, p) in raft.persist.iter().enumerate() {
                if k == cut {
                    if let Persist::Append(es) = p {
                        let keep = self.rng.range(0, es.len() as u64 - 1) as usize;
                        if keep > 0 {
                            let partial = Persist::Append(es[..keep].to_vec());
                            self.check_append(id, &partial);
                            self.nodes.get_mut(&id).unwrap().disk.apply(&partial);
                        }
                    }
                    break;
                }
                self.check_append(id, p);
                self.nodes.get_mut(&id).unwrap().disk.apply(p);
            }
            if torn {
                self.stats.torn_crashes += 1;
                self.trace(|| {
                    format!(
                        "node {id} torn crash after {cut}/{} persist actions",
                        raft.persist.len()
                    )
                });
                self.note(|| format!("node {id}: disk write torn by the crash"));
                self.crash(id);
                return;
            }
        }
        // 2. Invariants on the node's new state.
        self.check_node(id);
        // 3. Messages, after persistence.
        for env in raft.messages {
            self.stats.messages += 1;
            if self.rng.chance(self.cfg.drop) {
                self.stats.dropped += 1;
                if self.cfg.record {
                    let (kind, n) = msg_kind(&env.msg);
                    let at = self.now + self.cfg.latency.1 / 2;
                    self.recs.push(Rec::Msg {
                        from: env.from,
                        to: env.to,
                        kind,
                        n,
                        sent: self.now,
                        at,
                        drop: true,
                    });
                }
                continue;
            }
            let copies = if self.rng.chance(self.cfg.dup) { 2 } else { 1 };
            for _ in 0..copies {
                let lat = if self.faults_on && self.rng.chance(self.cfg.slow) {
                    self.rng.range(self.cfg.latency.1, self.cfg.slow_max)
                } else {
                    self.rng.range(self.cfg.latency.0, self.cfg.latency.1)
                };
                if self.cfg.record {
                    let (kind, n) = msg_kind(&env.msg);
                    self.recs.push(Rec::Msg {
                        from: env.from,
                        to: env.to,
                        kind,
                        n,
                        sent: self.now,
                        at: self.now + lat,
                        drop: false,
                    });
                }
                self.schedule(lat, Ev::Net(env.clone()));
            }
        }
        // 4. Client responses.
        for (rid, resp) in responses {
            if self.rng.chance(self.cfg.drop) {
                continue;
            }
            let lat = self.rng.range(self.cfg.latency.0, self.cfg.latency.1);
            self.record_client_msg(id, 0, "client-resp", lat);
            self.schedule(lat, Ev::ClientResp { rid, resp });
        }
    }

    /// Log matching: an (index, term) pair always names the same entry with
    /// the same predecessor term, on every node, forever.
    fn check_append(&mut self, id: NodeId, p: &Persist) {
        let Persist::Append(es) = p else { return };
        let mut prev_term = self.nodes[&id].disk.term_at(es[0].index - 1);
        for e in es {
            let h = crc32fast::hash(&e.data);
            if let Some(pt) = prev_term {
                match self.entries.get(&(e.index, e.term)) {
                    Some(&(h2, pt2)) if h2 != h || pt2 != pt => {
                        let msg = format!(
                            "log matching violated: node {id} entry ({},{}) differs from an earlier copy (prev term {pt} vs {pt2})",
                            e.index, e.term
                        );
                        self.fail(msg);
                    }
                    Some(_) => {}
                    None => {
                        self.entries.insert((e.index, e.term), (h, pt));
                    }
                }
            }
            prev_term = Some(e.term);
        }
    }

    fn check_node(&mut self, id: NodeId) {
        let n = &self.nodes[&id];
        let Some(srv) = n.server.as_ref() else { return };
        let node = &srv.node;
        let mut failures = Vec::new();
        // Election safety: at most one leader per term.
        if node.role() == Role::Leader {
            let term = node.term();
            match self.leaders.get(&term) {
                Some(&l) if l != id => failures.push(format!(
                    "election safety: nodes {l} and {id} both leader in term {term}"
                )),
                Some(_) => {}
                None => {
                    self.leaders.insert(term, id);
                    self.stats.elections += 1;
                }
            }
            // Leader completeness: a new leader holds every committed entry.
            if n.was_leader_term != Some(term) {
                let si = node.snapshot_meta().index;
                for (&i, &t) in self.committed.range(si + 1..) {
                    if node.term_at(i) != Some(t) {
                        failures.push(format!(
                            "leader completeness: node {id} leader of term {term} lacks committed entry ({i},{t}), has {:?}",
                            node.term_at(i)
                        ));
                        break;
                    }
                }
            }
        }
        // State machine safety: what is committed stays committed, with the same term.
        let commit = node.commit_index();
        let from = n.commit_seen.max(node.snapshot_meta().index);
        let mut newly = Vec::new();
        for i in from + 1..=commit {
            if let Some(t) = node.term_at(i) {
                newly.push((i, t));
            }
        }
        let role_term = (node.role() == Role::Leader).then(|| node.term());
        for (i, t) in newly {
            match self.committed.get(&i) {
                Some(&t2) if t2 != t => failures.push(format!("state machine safety: index {i} committed with term {t2}, node {id} committed term {t}")),
                Some(_) => {}
                None => {
                    self.committed.insert(i, t);
                }
            }
        }
        if self.cfg.trace {
            let key = (node.role(), node.term(), node.leader());
            if self.nodes[&id].last_role != Some(key) {
                self.trace(|| {
                    format!(
                        "node {id} -> {:?} term {} leader {:?} last {}",
                        key.0,
                        key.1,
                        key.2,
                        node.last_index()
                    )
                });
            }
        }
        let key = (node.role(), node.term(), node.leader());
        let nm = self.nodes.get_mut(&id).unwrap();
        nm.last_role = Some(key);
        nm.commit_seen = commit;
        nm.was_leader_term = role_term;
        for f in failures {
            self.fail(f);
        }
    }

    fn crash(&mut self, id: NodeId) {
        let n = self.nodes.get_mut(&id).unwrap();
        if n.server.is_none() {
            return;
        }
        n.server = None;
        n.incarnation += 1;
        n.was_leader_term = None;
        if self.cfg.fsync_lies {
            if let Some(d) = n.before_last_batch.take() {
                n.disk = d;
            }
        }
        self.stats.crashes += 1;
        // Half the time a supervisor restarts the process at once, half the
        // time the machine takes a while to come back.
        let d = if self.rng.chance(0.5) {
            self.rng.range(10 * MS, 60 * MS)
        } else {
            self.rng.range(200 * MS, 2_000 * MS)
        };
        self.schedule(d, Ev::Restart(id));
        self.trace(|| format!("crash node {id}"));
        self.note(|| format!("node {id} crashed"));
    }

    fn restart(&mut self, id: NodeId) {
        let seed = self.rng.next_u64();
        let rc = self.rc.clone();
        let ids: Vec<NodeId> = if self.cfg.membership {
            vec![1, 2, 3]
        } else {
            (1..=self.cfg.nodes as NodeId).collect()
        };
        let n = self.nodes.get_mut(&id).unwrap();
        if n.server.is_some() {
            return;
        }
        let sc = ServerConfig {
            raft: rc,
            read_mode: self.cfg.read_mode,
            snapshot_every: self.cfg.snapshot_every,
        };
        let d = n.disk.clone();
        n.server = Some(Server::restore(id, ids, sc, seed, d.hs, d.snapshot, d.log));
        n.commit_seen = 0;
        let (t, inc) = (n.tick_us, n.incarnation);
        self.schedule(t, Ev::Tick(id, inc));
        self.trace(|| format!("restart node {id}"));
        self.note(|| format!("node {id} restarted from its disk"));
    }

    fn leader(&self) -> Option<NodeId> {
        // The live leader with the highest term.
        self.nodes
            .iter()
            .filter_map(|(&id, n)| {
                n.server
                    .as_ref()
                    .filter(|s| s.node.is_leader())
                    .map(|s| (s.node.term(), id))
            })
            .max()
            .map(|(_, id)| id)
    }

    fn nemesis(&mut self) {
        if !self.faults_on || !self.cfg.nemesis {
            return;
        }
        let d = self
            .rng
            .range(self.cfg.nemesis_every.0, self.cfg.nemesis_every.1);
        self.schedule(d, Ev::Nemesis);
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        let choice = self.rng.range(0, if self.cfg.membership { 9 } else { 7 });
        match choice {
            0 | 1 if self.cfg.crashes => {
                let victim = if choice == 0 {
                    self.leader().unwrap_or(*self.rng.pick(&ids))
                } else {
                    *self.rng.pick(&ids)
                };
                self.crash(victim);
            }
            2 | 3 if self.cfg.partitions => {
                // Random split into two sides, or isolate the leader.
                let mut side: BTreeSet<NodeId> = BTreeSet::new();
                if choice == 2 {
                    for &i in &ids {
                        if self.rng.chance(0.5) {
                            side.insert(i);
                        }
                    }
                } else if let Some(l) = self.leader() {
                    side.insert(l);
                }
                self.blocked.clear();
                for &a in &ids {
                    for &b in &ids {
                        if side.contains(&a) != side.contains(&b) {
                            self.blocked.insert((a, b));
                        }
                    }
                }
                self.stats.partitions += 1;
                let d = self.rng.range(300 * MS, 3_000 * MS);
                self.schedule(d, Ev::Heal);
                self.trace(|| format!("partition {side:?} | rest"));
                self.note(|| format!("network split: {side:?} | the rest"));
            }
            4 if self.cfg.partitions => {
                // One-way: the leader can send but not hear back, or vice versa.
                if let Some(l) = self.leader() {
                    let inbound = self.rng.chance(0.5);
                    self.blocked.clear();
                    for &i in &ids {
                        if i != l {
                            self.blocked.insert(if inbound { (i, l) } else { (l, i) });
                        }
                    }
                    self.stats.partitions += 1;
                    let d = self.rng.range(300 * MS, 2_000 * MS);
                    self.schedule(d, Ev::Heal);
                    self.trace(|| {
                        format!("one-way partition around leader {l} (inbound blocked: {inbound})")
                    });
                    self.note(|| {
                        if inbound {
                            format!("one-way cut: leader {l} can send but not hear")
                        } else {
                            format!("one-way cut: leader {l} can hear but not send")
                        }
                    });
                }
            }
            7 | 8 if self.cfg.membership => {
                // Add a node that is not a voter, or remove a voter (keeping
                // at least three).
                // Half the time, try a second change right away: correct code
                // refuses it while the first is uncommitted.
                let Some(l) = self.leader() else { return };
                let attempts = if self.rng.chance(0.5) { 2 } else { 1 };
                for _ in 0..attempts {
                    let Some(srv) = self.nodes[&l].server.as_ref() else {
                        return;
                    };
                    if !srv.node.is_leader() {
                        return;
                    }
                    let voters = srv.node.voters().to_vec();
                    let outside: Vec<NodeId> = ids
                        .iter()
                        .copied()
                        .filter(|i| !voters.contains(i))
                        .collect();
                    let change = if choice == 7 && !outside.is_empty() {
                        ConfChange::AddVoter(*self.rng.pick(&outside))
                    } else if voters.len() > 3 {
                        ConfChange::RemoveVoter(*self.rng.pick(&voters))
                    } else if !outside.is_empty() {
                        ConfChange::AddVoter(*self.rng.pick(&outside))
                    } else {
                        return;
                    };
                    let mut out = ServerOutput::default();
                    let srv = self.nodes.get_mut(&l).unwrap().server.as_mut().unwrap();
                    let r = srv.conf_change(change, &mut out);
                    if r.is_ok() {
                        self.stats.conf_changes += 1;
                    }
                    srv.flush(&mut out);
                    self.trace(|| {
                        format!("leader {l} conf change {change:?} (voters {voters:?}): {r:?}")
                    });
                    if r.is_ok() {
                        self.note(|| format!("leader {l} proposes {change:?}"));
                    }
                    self.handle_output(l, out);
                }
            }
            5 => {
                if let Some(l) = self.leader() {
                    let target = *self.rng.pick(&ids);
                    let mut out = ServerOutput::default();
                    let srv = self.nodes.get_mut(&l).unwrap().server.as_mut().unwrap();
                    srv.transfer_leadership(target, &mut out);
                    self.trace(|| format!("transfer leadership {l} -> {target}"));
                    if target != l {
                        self.note(|| format!("leader {l} hands leadership to {target}"));
                    }
                    self.handle_output(l, out);
                }
            }
            _ => {
                self.blocked.clear();
            }
        }
    }

    // ----- clients ------------------------------------------------------------

    fn client_next(&mut self, client: usize) {
        if self.now > self.cfg.duration - self.cfg.quiet / 4 {
            return; // stop issuing near the end
        }
        let key = format!("k{}", self.rng.range(0, self.cfg.keys as u64 - 1));
        let c = &mut self.clients[client];
        c.seq += 1;
        let r = self.rng.f64();
        let op = if r < 0.4 {
            Op::Get { key }
        } else if r < 0.7 {
            Op::Put {
                key,
                value: format!("c{client}-{}", c.seq),
            }
        } else {
            let from = c.seen.get(&key).cloned().flatten();
            Op::Cas {
                key,
                from,
                to: format!("c{client}-{}", c.seq),
            }
        };
        self.issue(client, op);
    }

    /// Record `op` in the history as the client's next operation and send it.
    fn issue(&mut self, client: usize, op: Op) {
        let cmd = Command {
            client: client as u64 + 1,
            seq: self.clients[client].seq,
            op: op.clone(),
        };
        self.history.push(HistOp {
            client: client as u64,
            op,
            call: self.now,
            ret: None,
            result: None,
        });
        let hist = self.history.len() - 1;
        self.clients[client].cur = Some(Cur { hist, rid: 0, cmd });
        self.send_current(client);
    }

    fn send_current(&mut self, client: usize) {
        self.next_rid += 1;
        let rid = self.next_rid;
        let c = &mut self.clients[client];
        let Some(cur) = c.cur.as_mut() else { return };
        cur.rid = rid;
        let cmd = cur.cmd.clone();
        let node = c.target;
        self.rid_owner.insert(rid, client);
        let lat = self.rng.range(self.cfg.latency.0, self.cfg.latency.1);
        self.record_client_msg(0, node, "client-req", lat);
        self.schedule(lat, Ev::ClientReq { node, rid, cmd });
        self.schedule(300 * MS, Ev::ClientTimeout { client, rid });
    }

    fn client_response(&mut self, rid: ReqId, resp: Response) {
        let Some(&client) = self.rid_owner.get(&rid) else {
            return;
        };
        if self.clients[client].cur.as_ref().map(|c| c.rid) != Some(rid) {
            return; // answer to an attempt we already gave up on
        }
        self.trace(|| format!("client {client} rid {rid} <- {resp:?}"));
        match resp {
            Response::Done(result) => {
                let cur = self.clients[client].cur.take().unwrap();
                let h = &mut self.history[cur.hist];
                h.ret = Some(self.now);
                h.result = Some(result.clone());
                let key = h.op.key().to_string();
                let seen = match (&h.op, &result) {
                    (_, OpResult::Value(v)) => Some(v.clone()),
                    (Op::Put { value, .. }, _) => Some(Some(value.clone())),
                    (Op::Cas { to, .. }, OpResult::Cas(true)) => Some(Some(to.clone())),
                    _ => None,
                };
                if let Some(v) = seen {
                    self.clients[client].seen.insert(key, v);
                }
                if self.cfg.record {
                    let res = match &result {
                        OpResult::Ok => "ok".to_string(),
                        OpResult::Value(Some(v)) => v.clone(),
                        OpResult::Value(None) => "nil".into(),
                        OpResult::Cas(true) => "ok".into(),
                        OpResult::Cas(false) => "refused".into(),
                    };
                    let op = op_label(&self.history[cur.hist].op);
                    let node = self.clients[client].target;
                    self.recs.push(Rec::Op {
                        at: self.now,
                        node,
                        op,
                        res,
                    });
                }
                self.stats.ops_ok += 1;
                self.last_completion = self.now;
                if self.cfg.manual_clients {
                    return;
                }
                let d = self.rng.range(0, 20 * MS);
                self.schedule(d, Ev::ClientNext { client });
            }
            Response::NotLeader(hint) => {
                let n = self.cfg.nodes as NodeId;
                let c = &mut self.clients[client];
                c.target = match hint {
                    Some(h) if h != c.target => h,
                    _ => c.target % n + 1,
                };
                self.client_retry(client);
            }
            Response::Retry => self.client_retry(client),
        }
    }

    fn client_retry(&mut self, client: usize) {
        // Invalidate the outstanding attempt, back off, resend (same seq).
        if let Some(cur) = self.clients[client].cur.as_mut() {
            cur.rid = 0;
        }
        let d = self.rng.range(5 * MS, 30 * MS);
        self.schedule(d, Ev::ClientResend { client });
    }

    // ----- end of run ---------------------------------------------------------

    fn final_checks(&mut self) {
        self.stats.ops_indeterminate =
            self.history.iter().filter(|h| h.ret.is_none()).count() as u64;
        let report = check::check(&self.history, 2_000_000);
        match report.verdict() {
            Verdict::Linearizable => {}
            Verdict::Violation => {
                let bad: Vec<&str> = report
                    .keys
                    .iter()
                    .filter(|k| k.verdict == Verdict::Violation)
                    .map(|k| k.key.as_str())
                    .collect();
                self.fail(format!(
                    "linearizability violation on keys {bad:?} ({} ops)",
                    report.ops
                ));
                return;
            }
            Verdict::Unknown => {
                self.fail("linearizability check exceeded its budget".into());
                return;
            }
        }
        // Liveness: after faults stop, clients must keep completing ops.
        let end_faults = self.cfg.duration - self.cfg.quiet;
        if self.last_completion < end_faults + self.cfg.quiet / 2 {
            self.fail(format!(
                "liveness: no client op completed in the last {}ms after faults stopped (last at {}ms)",
                (self.cfg.duration - self.last_completion) / MS,
                self.last_completion / MS
            ));
            return;
        }
        // Convergence: live replicas at the same applied index hold the same state.
        let mut by_index: BTreeMap<Index, (u64, NodeId)> = BTreeMap::new();
        for (&id, n) in &self.nodes {
            if let Some(s) = &n.server {
                let d = s.sm.digest();
                if let Some(&(d2, other)) = by_index.get(&s.applied_index()) {
                    if d2 != d {
                        let msg = format!(
                            "replicas {other} and {id} diverge at applied index {}",
                            s.applied_index()
                        );
                        self.fail(msg);
                        return;
                    }
                } else {
                    by_index.insert(s.applied_index(), (d, id));
                }
            }
        }
    }

    pub fn history(&self) -> &[HistOp] {
        &self.history
    }

    // ----- visualizer -----------------------------------------------------

    fn note(&mut self, s: impl FnOnce() -> String) {
        if self.cfg.record {
            let what = s();
            self.recs.push(Rec::Fault { at: self.now, what });
        }
    }

    fn record_lost(&mut self, from: NodeId, to: NodeId) {
        if self.cfg.record {
            self.recs.push(Rec::Lost {
                from,
                to,
                at: self.now,
            });
        }
    }

    fn record_client_msg(&mut self, from: NodeId, to: NodeId, kind: &'static str, lat: u64) {
        if self.cfg.record && self.cfg.manual_clients {
            self.recs.push(Rec::Msg {
                from,
                to,
                kind,
                n: 0,
                sent: self.now,
                at: self.now + lat,
                drop: false,
            });
        }
    }

    /// Make client 0 write `key`, starting with the node that leads now.
    /// Returns false while its previous operation is still pending.
    pub fn client_put(&mut self, key: String, value: String) -> bool {
        let leader = self.leader();
        let Some(c) = self.clients.first_mut() else {
            return false;
        };
        if c.cur.is_some() {
            return false;
        }
        if let Some(id) = leader {
            c.target = id;
        }
        c.seq += 1;
        self.issue(0, Op::Put { key, value });
        true
    }

    /// Simulated time, in microseconds.
    pub fn now(&self) -> u64 {
        self.now
    }

    pub fn config(&self) -> &SimConfig {
        &self.cfg
    }

    pub fn stats(&self) -> &SimStats {
        &self.stats
    }

    pub fn failure(&self) -> Option<&str> {
        self.failure.as_deref()
    }

    /// True once the run reached its duration (or failed).
    pub fn done(&self) -> bool {
        self.failure.is_some()
            || self
                .queue
                .keys()
                .next()
                .is_none_or(|&(t, _)| t > self.cfg.duration)
    }

    /// Process every event due at or before `until` (microseconds).
    pub fn advance(&mut self, until: u64) {
        while self.step_one(until) {}
        if self.failure.is_none() {
            self.now = self.now.max(until.min(self.cfg.duration));
        }
    }

    /// Records since the last call.
    pub fn take_records(&mut self) -> Vec<Rec> {
        std::mem::take(&mut self.recs)
    }

    pub fn view(&self, log_tail: usize) -> Vec<NodeView> {
        self.nodes
            .iter()
            .map(|(&id, n)| match &n.server {
                None => NodeView {
                    id,
                    up: false,
                    role: "down",
                    term: n.disk.hs.term,
                    leader: None,
                    voted_for: None,
                    commit: 0,
                    applied: 0,
                    last: n.disk.snap_index() + n.disk.log.len() as Index,
                    snapshot: n.disk.snap_index(),
                    voters: vec![],
                    log: n
                        .disk
                        .log
                        .iter()
                        .rev()
                        .take(log_tail)
                        .rev()
                        .map(|e| (e.index, e.term, entry_label(e)))
                        .collect(),
                    keys: vec![],
                },
                Some(s) => {
                    let node = &s.node;
                    let es = node.entries();
                    NodeView {
                        id,
                        up: true,
                        role: match node.role() {
                            Role::Follower => "follower",
                            Role::PreCandidate => "precandidate",
                            Role::Candidate => "candidate",
                            Role::Leader => "leader",
                        },
                        term: node.term(),
                        leader: node.leader(),
                        voted_for: node.voted_for(),
                        commit: node.commit_index(),
                        applied: s.applied_index(),
                        last: node.last_index(),
                        snapshot: node.snapshot_meta().index,
                        voters: node.voters().to_vec(),
                        log: es[es.len().saturating_sub(log_tail)..]
                            .iter()
                            .map(|e| (e.index, e.term, entry_label(e)))
                            .collect(),
                        keys: s.sm.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                    }
                }
            })
            .collect()
    }

    /// Crash a node now. With `auto_restart` it comes back after a random
    /// delay, as in the test runs; without, it stays down until
    /// [`Sim::restart_node`].
    pub fn crash_node(&mut self, id: NodeId, auto_restart: bool) {
        if auto_restart {
            self.crash(id);
            return;
        }
        let Some(n) = self.nodes.get_mut(&id) else {
            return;
        };
        if n.server.is_none() {
            return;
        }
        n.server = None;
        n.incarnation += 1;
        n.was_leader_term = None;
        self.stats.crashes += 1;
        self.note(|| format!("node {id} crashed"));
    }

    pub fn restart_node(&mut self, id: NodeId) {
        if self.nodes.contains_key(&id) {
            self.restart(id);
        }
    }

    /// Cut every link between `id` and the other nodes, both ways.
    pub fn isolate(&mut self, id: NodeId) {
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for &o in &ids {
            if o != id {
                self.blocked.insert((id, o));
                self.blocked.insert((o, id));
            }
        }
        self.stats.partitions += 1;
        self.note(|| format!("node {id} cut off from the others"));
    }

    pub fn heal(&mut self) {
        self.blocked.clear();
        self.note(|| "network healed".into());
    }

    pub fn blocked(&self) -> Vec<(NodeId, NodeId)> {
        self.blocked.iter().copied().collect()
    }

    /// Check the client history so far for linearizability.
    pub fn check_history(&self) -> (Verdict, usize) {
        let done: Vec<HistOp> = self.history.to_vec();
        let r = check::check(&done, 2_000_000);
        (r.verdict(), done.len())
    }
}

/// Run one seed, turning panics into failures.
pub fn run_seed(cfg: SimConfig) -> SimResult {
    let seed = cfg.seed;
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Sim::new(cfg).run())) {
        Ok(r) => r,
        Err(e) => {
            let msg = e
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_else(|| "panic".into());
            SimResult {
                seed,
                failure: Some(format!("panic: {msg}")),
                stats: SimStats::default(),
                fingerprint: 0,
            }
        }
    }
}
