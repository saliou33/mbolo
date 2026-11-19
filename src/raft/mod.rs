//! Raft consensus as a pure, deterministic state machine.
//!
//! The core never touches a clock, a socket or a disk. Every call takes an
//! input (a tick, a message, a client proposal) and appends what must happen
//! next to an [`Output`]:
//!
//! * `persist`: actions the driver must make durable (fsync) **before** it
//!   sends any message from the same output;
//! * `messages`: envelopes to deliver to peers;
//! * `apply`: committed entries (or a snapshot) for the state machine, in order;
//! * `reads` / `dropped_reads`: ReadIndex results.
//!
//! Section references (§5.x) point to the extended Raft paper (Ongaro and
//! Ousterhout, 2014); "figure 2" is its one-page summary of the rules.

use crate::rng::Rng;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[cfg(test)]
mod tests;

pub type NodeId = u64;
pub type Term = u64;
pub type Index = u64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub term: Term,
    pub index: Index,
    /// Empty data is a no-op (the entry a new leader appends, §8).
    pub data: Vec<u8>,
    /// A configuration entry: the new set of voters. Takes effect on every
    /// node as soon as it is appended, committed or not (thesis §4.1).
    #[serde(default)]
    pub conf: Option<Vec<NodeId>>,
}

impl Entry {
    pub fn new(index: Index, term: Term, data: Vec<u8>) -> Entry {
        Entry {
            index,
            term,
            data,
            conf: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfChange {
    AddVoter(NodeId),
    RemoveVoter(NodeId),
}

/// The core stores snapshots as (voters at the snapshot index, app data);
/// storage treats the blob as opaque bytes.
pub fn wrap_snapshot(voters: &[NodeId], app: &[u8]) -> Vec<u8> {
    bincode::serialize(&(voters.to_vec(), app.to_vec())).unwrap()
}

pub fn unwrap_snapshot(blob: &[u8]) -> (Vec<NodeId>, Vec<u8>) {
    if blob.is_empty() {
        return (Vec::new(), Vec::new());
    }
    bincode::deserialize(blob).expect("valid snapshot blob")
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardState {
    pub term: Term,
    pub voted_for: Option<NodeId>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub index: Index,
    pub term: Term,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    RequestVote {
        term: Term,
        last_log_index: Index,
        last_log_term: Term,
        pre_vote: bool,
        /// Set when the election was triggered by TimeoutNow (leadership
        /// transfer); voters then ignore their leader lease.
        transfer: bool,
    },
    RequestVoteResp {
        term: Term,
        granted: bool,
        pre_vote: bool,
    },
    AppendEntries {
        term: Term,
        prev_index: Index,
        prev_term: Term,
        entries: Vec<Entry>,
        commit: Index,
        /// Leadership-confirmation round, echoed back (ReadIndex, leases).
        read_seq: u64,
    },
    AppendEntriesResp {
        term: Term,
        success: bool,
        /// On success: highest index known to match the leader.
        match_index: Index,
        /// On failure: the `prev_index` of the rejected request.
        reject_index: Index,
        /// On failure: hint for the leader's next probe (§5.3, "fast backup").
        conflict_index: Index,
        conflict_term: Option<Term>,
        read_seq: u64,
    },
    InstallSnapshot {
        term: Term,
        meta: SnapshotMeta,
        data: Vec<u8>,
        read_seq: u64,
    },
    InstallSnapshotResp {
        term: Term,
        match_index: Index,
        read_seq: u64,
    },
    TimeoutNow {
        term: Term,
    },
}

impl Message {
    pub fn term(&self) -> Term {
        match self {
            Message::RequestVote { term, .. }
            | Message::RequestVoteResp { term, .. }
            | Message::AppendEntries { term, .. }
            | Message::AppendEntriesResp { term, .. }
            | Message::InstallSnapshot { term, .. }
            | Message::InstallSnapshotResp { term, .. }
            | Message::TimeoutNow { term } => *term,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub msg: Message,
}

/// Durable actions, applied in order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Persist {
    HardState(HardState),
    /// Remove every entry with index >= `from`.
    Truncate {
        from: Index,
    },
    /// Append entries; they always directly follow the current last entry.
    Append(Vec<Entry>),
    /// Save the snapshot and drop every log entry with index <= meta.index.
    Snapshot {
        meta: SnapshotMeta,
        data: Vec<u8>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Apply {
    Entry(Entry),
    Snapshot { meta: SnapshotMeta, data: Vec<u8> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadState {
    pub ctx: u64,
    pub index: Index,
}

#[derive(Default, Debug)]
pub struct Output {
    pub persist: Vec<Persist>,
    pub messages: Vec<Envelope>,
    pub apply: Vec<Apply>,
    pub reads: Vec<ReadState>,
    pub dropped_reads: Vec<u64>,
}

impl Output {
    pub fn is_empty(&self) -> bool {
        self.persist.is_empty()
            && self.messages.is_empty()
            && self.apply.is_empty()
            && self.reads.is_empty()
            && self.dropped_reads.is_empty()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

/// Deliberate bugs, used to check that the simulator and checkers have teeth
/// (mutation testing). All are off by default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bugs {
    /// Persist the term but not the vote: after a restart a node may vote
    /// twice in one term.
    pub forget_vote: bool,
    /// Commit entries from earlier terms by counting replicas (figure 8).
    pub commit_old_term: bool,
    /// On AppendEntries, truncate the log after prev_index even when the
    /// existing entries match (breaks on reordered/duplicate messages).
    pub truncate_on_append: bool,
    /// Grant votes without the "candidate's log is up to date" check.
    pub skip_log_check: bool,
    /// Serve ReadIndex without confirming leadership with a quorum.
    pub read_without_quorum: bool,
    /// Leader lease much longer than the election timeout.
    pub long_lease: bool,
    /// Allow a configuration change while another is uncommitted, and
    /// before the leader has committed an entry in its term.
    pub unsafe_conf_change: bool,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub election_ticks_min: u64,
    pub election_ticks_max: u64,
    pub heartbeat_ticks: u64,
    pub max_entries_per_msg: usize,
    /// AppendEntries messages in flight per follower (1 = stop-and-wait).
    pub max_inflight: usize,
    pub pre_vote: bool,
    /// Leader steps down if it has not heard from a quorum within an election
    /// timeout; followers ignore votes while they have a live leader.
    pub check_quorum: bool,
    /// Leader lease length in ticks (0 disables lease reads). Must be shorter
    /// than `election_ticks_min` by the worst clock-drift margin.
    pub lease_ticks: u64,
    pub bugs: Bugs,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            election_ticks_min: 15,
            election_ticks_max: 30,
            heartbeat_ticks: 3,
            max_entries_per_msg: 512,
            max_inflight: 32,
            pre_vote: true,
            check_quorum: true,
            lease_ticks: 10,
            bugs: Bugs::default(),
        }
    }
}

#[derive(Clone, Debug, Default)]
struct Progress {
    next: Index,
    matched: Index,
    /// Probe: we do not know where the follower's log diverges, so send one
    /// message at a time. Replicate: pipeline a window of entries. (The
    /// same two states as etcd/raft.)
    probing: bool,
    probe_sent: bool,
    snapshot_inflight: bool,
    /// Matched advanced since the last heartbeat round.
    progressed: bool,
    stalled_rounds: u32,
    /// Heard from this peer since the last check-quorum round.
    active: bool,
    /// Highest leadership-confirmation round acknowledged.
    ack_seq: u64,
}

#[derive(Clone, Debug)]
struct PendingRead {
    ctx: u64,
    index: Index,
    seq: u64,
}

pub struct Node {
    id: NodeId,
    /// Current voters (from the latest config entry, else the snapshot,
    /// else the bootstrap list), and the same minus ourselves.
    voters: Vec<NodeId>,
    peers: Vec<NodeId>,
    snap_voters: Vec<NodeId>,
    conf_index: Index,
    cfg: Config,
    rng: Rng,

    // Persistent state (figure 2).
    term: Term,
    voted_for: Option<NodeId>,
    log: Vec<Entry>, // entries after the snapshot
    snap: SnapshotMeta,
    snap_data: Vec<u8>,

    // Volatile state.
    commit: Index,
    applied: Index,
    role: Role,
    leader: Option<NodeId>,

    ticks: u64,
    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    quorum_elapsed: u64,
    last_leader_contact: Option<u64>,
    votes: BTreeSet<NodeId>,
    vote_rejections: BTreeSet<NodeId>,

    // Leader state.
    progress: BTreeMap<NodeId, Progress>,
    read_seq: u64,
    read_seq_tick: BTreeMap<u64, u64>,
    pending_reads: VecDeque<PendingRead>,
    waiting_reads: Vec<u64>,
    lease_until: u64,
    transferring: Option<(NodeId, u64)>,
    transfer_campaign: bool,
}

impl Node {
    /// `voters` is the bootstrap configuration (it may or may not include
    /// `id`; a node outside it waits to be added).
    pub fn new(id: NodeId, voters: Vec<NodeId>, cfg: Config, seed: u64) -> Node {
        Self::restore(
            id,
            voters,
            cfg,
            seed,
            HardState::default(),
            None,
            Vec::new(),
        )
    }

    /// Rebuild a node from durable state after a restart.
    pub fn restore(
        id: NodeId,
        voters: Vec<NodeId>,
        cfg: Config,
        seed: u64,
        hs: HardState,
        snapshot: Option<(SnapshotMeta, Vec<u8>)>,
        entries: Vec<Entry>,
    ) -> Node {
        let (snap, snap_data) = snapshot.unwrap_or_default();
        let mut bootstrap = voters;
        bootstrap.sort_unstable();
        bootstrap.dedup();
        let snap_voters = match unwrap_snapshot(&snap_data).0 {
            v if v.is_empty() => bootstrap.clone(),
            v => v,
        };
        let mut n = Node {
            id,
            voters: Vec::new(),
            peers: Vec::new(),
            snap_voters,
            conf_index: 0,
            cfg,
            rng: Rng::new(seed ^ id.wrapping_mul(0x51_7CC1_B727_220A)),
            term: hs.term,
            voted_for: hs.voted_for,
            log: entries
                .into_iter()
                .filter(|e| e.index > snap.index)
                .collect(),
            snap,
            snap_data,
            commit: snap.index,
            applied: snap.index,
            role: Role::Follower,
            leader: None,
            ticks: 0,
            election_elapsed: 0,
            election_timeout: 0,
            heartbeat_elapsed: 0,
            quorum_elapsed: 0,
            last_leader_contact: None,
            votes: BTreeSet::new(),
            vote_rejections: BTreeSet::new(),
            progress: BTreeMap::new(),
            read_seq: 0,
            read_seq_tick: BTreeMap::new(),
            pending_reads: VecDeque::new(),
            waiting_reads: Vec::new(),
            lease_until: 0,
            transferring: None,
            transfer_campaign: false,
        };
        n.refresh_conf();
        n.reset_election_timer();
        n
    }

    // ----- membership (single-server changes, thesis §4.1) ---------------

    pub fn voters(&self) -> &[NodeId] {
        &self.voters
    }

    pub fn is_voter(&self) -> bool {
        self.voters.contains(&self.id)
    }

    /// Recompute the configuration from the log (the latest config entry
    /// wins, even uncommitted) and adjust replication state.
    fn refresh_conf(&mut self) {
        let (voters, idx) = self
            .log
            .iter()
            .rev()
            .find_map(|e| e.conf.clone().map(|c| (c, e.index)))
            .unwrap_or_else(|| (self.snap_voters.clone(), self.snap.index));
        self.conf_index = idx;
        if voters == self.voters {
            return;
        }
        self.voters = voters;
        self.peers = self
            .voters
            .iter()
            .copied()
            .filter(|&p| p != self.id)
            .collect();
        if self.role == Role::Leader {
            let next = self.last_index() + 1;
            // Removed peers keep their progress until the removal commits,
            // so they receive the entry that removes them and stop campaigning.
            let peers = self.peers.clone();
            for p in peers {
                self.progress.entry(p).or_insert(Progress {
                    next,
                    probing: true,
                    ..Default::default()
                });
            }
        }
    }

    /// Voters as of `index` (for snapshots).
    fn voters_at(&self, index: Index) -> Vec<NodeId> {
        self.log
            .iter()
            .rev()
            .filter(|e| e.index <= index)
            .find_map(|e| e.conf.clone())
            .unwrap_or_else(|| self.snap_voters.clone())
    }

    /// Propose adding or removing one voter. One change at a time, and only
    /// once this leader has committed an entry of its own term (the fix to
    /// single-server changes described on raft-dev, 2015).
    pub fn propose_conf_change(
        &mut self,
        change: ConfChange,
        out: &mut Output,
    ) -> Result<Index, String> {
        if self.role != Role::Leader || self.transferring.is_some() {
            return Err("not leader".into());
        }
        let unsafe_ok = self.cfg.bugs.unsafe_conf_change;
        if self.conf_index > self.commit && !unsafe_ok {
            return Err("a configuration change is already in progress".into());
        }
        if self.term_at(self.commit) != Some(self.term) && !unsafe_ok {
            return Err("leader has not committed an entry in its term yet".into());
        }
        let mut voters = self.voters.clone();
        match change {
            ConfChange::AddVoter(n) if !voters.contains(&n) => voters.push(n),
            ConfChange::RemoveVoter(n) if voters.contains(&n) && voters.len() > 1 => {
                voters.retain(|&v| v != n)
            }
            _ => return Err("no change".into()),
        }
        voters.sort_unstable();
        let e = Entry {
            term: self.term,
            index: self.last_index() + 1,
            data: Vec::new(),
            conf: Some(voters),
        };
        let idx = e.index;
        self.log.push(e.clone());
        out.persist.push(Persist::Append(vec![e]));
        self.refresh_conf();
        self.maybe_commit(out);
        Ok(idx)
    }

    // ----- introspection -------------------------------------------------

    pub fn id(&self) -> NodeId {
        self.id
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn term(&self) -> Term {
        self.term
    }
    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }
    pub fn commit_index(&self) -> Index {
        self.commit
    }
    pub fn applied_index(&self) -> Index {
        self.applied
    }
    pub fn last_index(&self) -> Index {
        self.snap.index + self.log.len() as Index
    }
    pub fn last_term(&self) -> Term {
        self.log.last().map(|e| e.term).unwrap_or(self.snap.term)
    }
    pub fn snapshot_meta(&self) -> SnapshotMeta {
        self.snap
    }
    pub fn entries(&self) -> &[Entry] {
        &self.log
    }
    pub fn peers(&self) -> &[NodeId] {
        &self.peers
    }
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    /// Term of the entry at `index`, if known (None if compacted or absent).
    pub fn term_at(&self, index: Index) -> Option<Term> {
        if index == self.snap.index {
            return Some(self.snap.term);
        }
        if index < self.snap.index {
            return None;
        }
        self.log
            .get((index - self.snap.index - 1) as usize)
            .map(|e| e.term)
    }

    pub fn entry_at(&self, index: Index) -> Option<&Entry> {
        if index <= self.snap.index {
            return None;
        }
        self.log.get((index - self.snap.index - 1) as usize)
    }

    fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    /// Our own vote/ack counts toward a quorum only if we are a voter (a
    /// leader removing itself keeps leading until the change commits, but
    /// does not count itself, thesis §4.2.2).
    /// Replication state of current voters only (a removed node may still be
    /// replicated to until its removal commits, but never counts).
    fn voter_progress(&self) -> impl Iterator<Item = &Progress> {
        self.progress
            .iter()
            .filter(|(id, _)| self.peers.contains(id))
            .map(|(_, p)| p)
    }

    fn self_count(&self) -> usize {
        usize::from(self.is_voter())
    }

    // ----- inputs --------------------------------------------------------

    /// Advance the logical clock by one tick.
    pub fn tick(&mut self, out: &mut Output) {
        self.ticks += 1;
        match self.role {
            Role::Leader => {
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.cfg.heartbeat_ticks {
                    self.heartbeat_elapsed = 0;
                    self.heartbeat_round(out);
                }
                if self.cfg.check_quorum {
                    self.quorum_elapsed += 1;
                    if self.quorum_elapsed >= self.cfg.election_ticks_min {
                        self.quorum_elapsed = 0;
                        let active =
                            self.self_count() + self.voter_progress().filter(|p| p.active).count();
                        for p in self.progress.values_mut() {
                            p.active = false;
                        }
                        if active < self.quorum() {
                            // Lost contact with a quorum: stop acting as leader
                            // so clients go find the real one.
                            let t = self.term;
                            self.become_follower(t, None, out);
                            return;
                        }
                    }
                }
                if let Some((_, started)) = self.transferring {
                    if self.ticks - started > self.cfg.election_ticks_max {
                        self.transferring = None;
                    }
                }
            }
            _ => {
                if !self.is_voter() {
                    // Not (or no longer) in the configuration: never start
                    // elections, just follow whoever leads.
                    self.election_elapsed = 0;
                    return;
                }
                self.election_elapsed += 1;
                if self.election_elapsed >= self.election_timeout {
                    self.campaign(self.cfg.pre_vote, false, out);
                } else if self.role != Role::Follower
                    && self.election_elapsed % self.cfg.heartbeat_ticks == 0
                {
                    // Vote requests and answers can be lost: ask again
                    // whoever has not answered yet.
                    self.request_votes(out);
                }
            }
        }
    }

    /// Propose a command. Returns (index, term) on the leader; the caller
    /// learns the outcome when the entry is applied. Entries are sent on the
    /// next `flush` (which batches proposals into one message per peer).
    pub fn propose(
        &mut self,
        data: Vec<u8>,
        out: &mut Output,
    ) -> Result<(Index, Term), Option<NodeId>> {
        if self.role != Role::Leader || self.transferring.is_some() {
            return Err(self.leader.filter(|&l| l != self.id));
        }
        let e = Entry {
            term: self.term,
            index: self.last_index() + 1,
            data,
            conf: None,
        };
        let r = (e.index, e.term);
        self.log.push(e.clone());
        out.persist.push(Persist::Append(vec![e]));
        self.maybe_commit(out);
        Ok(r)
    }

    /// Send pending entries to followers, up to the pipeline limit.
    pub fn flush(&mut self, out: &mut Output) {
        if self.role != Role::Leader {
            return;
        }
        let targets: Vec<NodeId> = self.progress.keys().copied().collect();
        for p in targets {
            self.send_entries(p, out);
        }
    }

    /// Linearizable read via ReadIndex (§6.4): remember the commit index,
    /// confirm we are still leader with a quorum round, then the read may be
    /// served once the state machine has applied up to that index.
    pub fn read_index(&mut self, ctx: u64, out: &mut Output) -> Result<(), Option<NodeId>> {
        if self.role != Role::Leader {
            return Err(self.leader.filter(|&l| l != self.id));
        }
        if self.term_at(self.commit) != Some(self.term) {
            // A new leader does not know the true commit index until it has
            // committed an entry of its own term (its no-op).
            self.waiting_reads.push(ctx);
            return Ok(());
        }
        self.start_read(ctx, out);
        Ok(())
    }

    /// True if this leader holds a valid lease: a quorum acknowledged it
    /// recently enough that no other leader can have been elected.
    pub fn lease_valid(&self) -> bool {
        self.role == Role::Leader
            && self.cfg.lease_ticks > 0
            && self.term_at(self.commit) == Some(self.term)
            && self.transferring.is_none()
            && (self.peers.is_empty() || self.ticks < self.lease_until)
    }

    /// Replace the log prefix up to `index` (already applied) with a snapshot.
    pub fn compact(&mut self, index: Index, data: Vec<u8>, out: &mut Output) {
        if index <= self.snap.index || index > self.applied {
            return;
        }
        let term = self.term_at(index).expect("compact index in log");
        let voters = self.voters_at(index);
        let drop = (index - self.snap.index) as usize;
        self.log.drain(..drop);
        self.snap = SnapshotMeta { index, term };
        self.snap_data = wrap_snapshot(&voters, &data);
        self.snap_voters = voters;
        out.persist.push(Persist::Snapshot {
            meta: self.snap,
            data: self.snap_data.clone(),
        });
    }

    /// Hand leadership to `target` (thesis §3.10).
    pub fn transfer_leadership(&mut self, target: NodeId, out: &mut Output) -> bool {
        if self.role != Role::Leader || !self.peers.contains(&target) {
            return false;
        }
        self.transferring = Some((target, self.ticks));
        // Voters ignore our lease during a transfer, so give it up now.
        self.lease_until = 0;
        let last = self.last_index();
        if self.progress[&target].matched == last {
            out.messages.push(Envelope {
                from: self.id,
                to: target,
                msg: Message::TimeoutNow { term: self.term },
            });
        } else {
            self.send_entries(target, out);
        }
        true
    }

    /// Handle a message from a peer.
    pub fn step(&mut self, from: NodeId, msg: Message, out: &mut Output) {
        // Messages from nodes outside our configuration are accepted: a new
        // node hears from a leader it does not know yet, and a removed node's
        // answers are simply ignored below.
        if from == self.id {
            return;
        }
        let mterm = msg.term();

        // Leader stickiness: while we hear from a live leader, ignore vote
        // requests (unless the leader itself asked for the election).
        if let Message::RequestVote {
            transfer: false, ..
        } = msg
        {
            if self.cfg.check_quorum && self.in_lease() && mterm > self.term {
                return;
            }
        }

        if mterm > self.term {
            match &msg {
                Message::RequestVote { pre_vote: true, .. } => {}
                Message::RequestVoteResp {
                    pre_vote: true,
                    granted: true,
                    ..
                } => {}
                Message::AppendEntries { .. }
                | Message::InstallSnapshot { .. }
                | Message::TimeoutNow { .. } => {
                    self.become_follower(mterm, Some(from), out);
                }
                _ => self.become_follower(mterm, None, out),
            }
        } else if mterm < self.term {
            // Stale sender: tell it our term so it steps down.
            match msg {
                Message::AppendEntries { .. } => self.send(
                    from,
                    Message::AppendEntriesResp {
                        term: self.term,
                        success: false,
                        match_index: 0,
                        reject_index: 0,
                        conflict_index: 0,
                        conflict_term: None,
                        read_seq: 0,
                    },
                    out,
                ),
                Message::InstallSnapshot { .. } => self.send(
                    from,
                    Message::InstallSnapshotResp {
                        term: self.term,
                        match_index: 0,
                        read_seq: 0,
                    },
                    out,
                ),
                Message::RequestVote { pre_vote, .. } => self.send(
                    from,
                    Message::RequestVoteResp {
                        term: self.term,
                        granted: false,
                        pre_vote,
                    },
                    out,
                ),
                _ => {}
            }
            return;
        }

        match msg {
            Message::RequestVote {
                term,
                last_log_index,
                last_log_term,
                pre_vote,
                ..
            } => self.handle_request_vote(from, term, last_log_index, last_log_term, pre_vote, out),
            Message::RequestVoteResp {
                term,
                granted,
                pre_vote,
            } => self.handle_vote_resp(from, term, granted, pre_vote, out),
            Message::AppendEntries {
                prev_index,
                prev_term,
                entries,
                commit,
                read_seq,
                ..
            } => self.handle_append(from, prev_index, prev_term, entries, commit, read_seq, out),
            Message::AppendEntriesResp {
                success,
                match_index,
                reject_index,
                conflict_index,
                conflict_term,
                read_seq,
                ..
            } => self.handle_append_resp(
                from,
                success,
                match_index,
                reject_index,
                conflict_index,
                conflict_term,
                read_seq,
                out,
            ),
            Message::InstallSnapshot {
                meta,
                data,
                read_seq,
                ..
            } => self.handle_install_snapshot(from, meta, data, read_seq, out),
            Message::InstallSnapshotResp {
                match_index,
                read_seq,
                ..
            } => self.handle_snapshot_resp(from, match_index, read_seq, out),
            Message::TimeoutNow { .. } => {
                if self.role != Role::Leader {
                    self.campaign(false, true, out);
                }
            }
        }
    }

    // ----- elections (§5.2, §5.4.1) ------------------------------------

    fn in_lease(&self) -> bool {
        // A node that just (re)started may have promised a leader, before the
        // crash, not to vote for a while; it cannot remember, so it waits.
        if self.ticks < self.cfg.election_ticks_min {
            return true;
        }
        match (self.role, self.last_leader_contact) {
            (Role::Leader, _) => true,
            (_, Some(t)) => self.leader.is_some() && self.ticks - t < self.cfg.election_ticks_min,
            _ => false,
        }
    }

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        self.election_timeout = self
            .rng
            .range(self.cfg.election_ticks_min, self.cfg.election_ticks_max);
    }

    fn persist_hard_state(&mut self, out: &mut Output) {
        let voted_for = if self.cfg.bugs.forget_vote {
            None
        } else {
            self.voted_for
        };
        out.persist.push(Persist::HardState(HardState {
            term: self.term,
            voted_for,
        }));
    }

    fn campaign(&mut self, pre: bool, transfer: bool, out: &mut Output) {
        self.reset_election_timer();
        self.leader = None;
        self.votes.clear();
        self.vote_rejections.clear();
        self.votes.insert(self.id);
        self.transfer_campaign = transfer;
        let req_term = if pre {
            self.role = Role::PreCandidate;
            self.term + 1
        } else {
            self.role = Role::Candidate;
            self.term += 1;
            self.voted_for = Some(self.id);
            self.persist_hard_state(out);
            self.term
        };
        if self.votes.len() >= self.quorum() {
            if pre {
                self.campaign(false, transfer, out);
            } else {
                self.become_leader(out);
            }
            return;
        }
        let _ = req_term;
        self.request_votes(out);
    }

    fn request_votes(&mut self, out: &mut Output) {
        let pre = self.role == Role::PreCandidate;
        let term = if pre { self.term + 1 } else { self.term };
        let (lli, llt, transfer) = (self.last_index(), self.last_term(), self.transfer_campaign);
        for p in self.peers.clone() {
            if self.votes.contains(&p) || self.vote_rejections.contains(&p) {
                continue;
            }
            self.send(
                p,
                Message::RequestVote {
                    term,
                    last_log_index: lli,
                    last_log_term: llt,
                    pre_vote: pre,
                    transfer,
                },
                out,
            );
        }
    }

    fn handle_request_vote(
        &mut self,
        from: NodeId,
        mterm: Term,
        lli: Index,
        llt: Term,
        pre: bool,
        out: &mut Output,
    ) {
        let up_to_date = self.cfg.bugs.skip_log_check
            || llt > self.last_term()
            || (llt == self.last_term() && lli >= self.last_index());
        if pre {
            // A pre-vote changes nothing locally; it only asks "would you
            // vote for me if I started an election?" (thesis §9.6).
            let grant = up_to_date
                && (mterm > self.term || (self.voted_for.is_none() && self.leader.is_none()));
            let term = if grant { mterm } else { self.term };
            self.send(
                from,
                Message::RequestVoteResp {
                    term,
                    granted: grant,
                    pre_vote: true,
                },
                out,
            );
            return;
        }
        // Here mterm == self.term (higher terms were adopted in step()).
        let grant = up_to_date && (self.voted_for.is_none() || self.voted_for == Some(from));
        if grant {
            self.voted_for = Some(from);
            self.persist_hard_state(out);
            self.reset_election_timer();
        }
        self.send(
            from,
            Message::RequestVoteResp {
                term: self.term,
                granted: grant,
                pre_vote: false,
            },
            out,
        );
    }

    fn handle_vote_resp(
        &mut self,
        from: NodeId,
        mterm: Term,
        granted: bool,
        pre: bool,
        out: &mut Output,
    ) {
        if !self.voters.contains(&from) {
            return;
        }
        if pre {
            if self.role != Role::PreCandidate {
                return;
            }
            if !granted || mterm != self.term + 1 {
                self.vote_rejections.insert(from);
                return;
            }
            self.votes.insert(from);
            if self.votes.len() >= self.quorum() {
                let t = self.transfer_campaign;
                self.campaign(false, t, out);
            }
            return;
        }
        if self.role != Role::Candidate || mterm != self.term {
            return;
        }
        if !granted {
            self.vote_rejections.insert(from);
            return;
        }
        self.votes.insert(from);
        if self.votes.len() >= self.quorum() {
            self.become_leader(out);
        }
    }

    fn become_follower(&mut self, term: Term, leader: Option<NodeId>, out: &mut Output) {
        if term > self.term {
            self.term = term;
            self.voted_for = None;
            self.persist_hard_state(out);
        }
        if self.role == Role::Leader {
            for r in self.pending_reads.drain(..) {
                out.dropped_reads.push(r.ctx);
            }
            out.dropped_reads.append(&mut self.waiting_reads);
            self.transferring = None;
            self.progress.clear();
            self.lease_until = 0;
        }
        // Restart the election clock only when leaving leadership (it was not
        // running) or on hearing from a leader. Adopting a higher term from a
        // rejected vote request must NOT reset it (figure 2: only AppendEntries
        // from the current leader or granting a vote do), or a node with a
        // stale log and a fast clock can keep everyone else from ever timing
        // out, and the cluster never elects a leader.
        let was_leader = self.role == Role::Leader;
        self.role = Role::Follower;
        self.leader = leader;
        if leader.is_some() {
            self.last_leader_contact = Some(self.ticks);
        }
        if was_leader || leader.is_some() {
            self.reset_election_timer();
        }
    }

    fn become_leader(&mut self, out: &mut Output) {
        self.role = Role::Leader;
        self.leader = Some(self.id);
        self.heartbeat_elapsed = 0;
        self.quorum_elapsed = 0;
        self.lease_until = 0;
        self.read_seq_tick.clear();
        self.transferring = None;
        let next = self.last_index() + 1;
        self.progress = self
            .peers
            .iter()
            .map(|&p| {
                (
                    p,
                    Progress {
                        next,
                        probing: true,
                        ..Default::default()
                    },
                )
            })
            .collect();
        // Commit a no-op of our own term: entries from earlier terms can only
        // be committed indirectly, through an entry of the current term (§5.4.2).
        let e = Entry {
            term: self.term,
            index: next,
            data: Vec::new(),
            conf: None,
        };
        self.log.push(e.clone());
        out.persist.push(Persist::Append(vec![e]));
        self.maybe_commit(out);
        self.flush(out);
    }

    // ----- replication (§5.3) --------------------------------------------

    fn send(&mut self, to: NodeId, msg: Message, out: &mut Output) {
        out.messages.push(Envelope {
            from: self.id,
            to,
            msg,
        });
    }

    fn send_snapshot(&mut self, peer: NodeId, out: &mut Output) {
        let Some(p) = self.progress.get_mut(&peer) else {
            return;
        };
        if p.snapshot_inflight {
            return;
        }
        p.snapshot_inflight = true;
        let msg = Message::InstallSnapshot {
            term: self.term,
            meta: self.snap,
            data: self.snap_data.clone(),
            read_seq: self.read_seq,
        };
        self.send(peer, msg, out);
    }

    /// Send new entries to `peer` while the pipeline has room.
    fn send_entries(&mut self, peer: NodeId, out: &mut Output) {
        loop {
            let last = self.last_index();
            // We may have stepped down while handling this very response.
            let Some(p) = self.progress.get(&peer) else {
                return;
            };
            // Pipeline window in entries; acks are cumulative (match_index),
            // so a lost ack is repaired by any later one.
            let window =
                (self.cfg.max_inflight.max(1) * self.cfg.max_entries_per_msg.max(1)) as Index;
            if p.snapshot_inflight || p.next > last || (p.probing && p.probe_sent) {
                return;
            }
            if !p.probing && p.next - 1 - p.matched >= window {
                return;
            }
            if p.next <= self.snap.index {
                self.send_snapshot(peer, out);
                return;
            }
            let prev = p.next - 1;
            let prev_term = self.term_at(prev).unwrap();
            let start = (p.next - self.snap.index - 1) as usize;
            let end = (start + self.cfg.max_entries_per_msg.max(1)).min(self.log.len());
            let entries = self.log[start..end].to_vec();
            let n = entries.len() as Index;
            let commit = self.commit;
            let msg = Message::AppendEntries {
                term: self.term,
                prev_index: prev,
                prev_term,
                entries,
                commit,
                read_seq: self.read_seq,
            };
            self.send(peer, msg, out);
            let p = self.progress.get_mut(&peer).unwrap();
            if p.probing {
                p.probe_sent = true;
                return;
            }
            p.next += n;
        }
    }

    /// Empty AppendEntries anchored at the follower's known match point, so
    /// it never disturbs entries in flight.
    fn send_heartbeat(&mut self, peer: NodeId, out: &mut Output) {
        let Some(p) = self.progress.get(&peer) else {
            return;
        };
        let mut prev = p.matched;
        if prev < self.snap.index {
            if p.next <= self.snap.index {
                self.send_snapshot(peer, out);
                return;
            }
            prev = self.snap.index;
        }
        let prev_term = self.term_at(prev).unwrap();
        let msg = Message::AppendEntries {
            term: self.term,
            prev_index: prev,
            prev_term,
            entries: Vec::new(),
            commit: self.commit.min(prev),
            read_seq: self.read_seq,
        };
        self.send(peer, msg, out);
    }

    fn heartbeat_round(&mut self, out: &mut Output) {
        self.read_seq += 1;
        self.read_seq_tick.insert(self.read_seq, self.ticks);
        let last = self.last_index();
        let targets: Vec<NodeId> = self.progress.keys().copied().collect();
        for peer in targets {
            let p = self.progress.get_mut(&peer).unwrap();
            // Messages or acks may have been lost: if nothing moved for two
            // rounds, rewind and resend from the last known match.
            p.probe_sent = false;
            if (p.next > p.matched + 1 || p.snapshot_inflight) && !p.progressed && p.matched < last
            {
                p.stalled_rounds += 1;
                if p.stalled_rounds >= 2 {
                    p.next = p.matched + 1;
                    p.probing = true;
                    p.snapshot_inflight = false;
                    p.stalled_rounds = 0;
                }
            } else {
                p.stalled_rounds = 0;
            }
            p.progressed = false;
            self.send_heartbeat(peer, out);
            self.send_entries(peer, out);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_append(
        &mut self,
        from: NodeId,
        mut prev: Index,
        mut prev_term: Term,
        mut entries: Vec<Entry>,
        leader_commit: Index,
        read_seq: u64,
        out: &mut Output,
    ) {
        // mterm == self.term. A candidate that hears from the leader of its
        // term steps down (§5.2).
        if self.role != Role::Follower {
            let t = self.term;
            self.become_follower(t, Some(from), out);
        }
        self.leader = Some(from);
        self.last_leader_contact = Some(self.ticks);
        self.election_elapsed = 0;

        let reject_index = prev;
        let reply = |s: &mut Node,
                     success: bool,
                     match_index: Index,
                     ci: Index,
                     ct: Option<Term>,
                     out: &mut Output| {
            let msg = Message::AppendEntriesResp {
                term: s.term,
                success,
                match_index,
                reject_index,
                conflict_index: ci,
                conflict_term: ct,
                read_seq,
            };
            s.send(from, msg, out);
        };

        // Entries at or below our snapshot are committed, so they match.
        if prev < self.snap.index {
            let skip = (self.snap.index - prev) as usize;
            if skip >= entries.len() {
                let m = self.snap.index;
                reply(self, true, m, 0, None, out);
                return;
            }
            entries.drain(..skip);
            prev = self.snap.index;
            prev_term = self.snap.term;
        }

        // Rule 2: reply false if the log has no entry at prev_index whose
        // term matches prev_term.
        if prev > self.last_index() {
            let ci = self.last_index() + 1;
            reply(self, false, 0, ci, None, out);
            return;
        }
        let my_prev_term = self.term_at(prev).unwrap();
        if my_prev_term != prev_term {
            let mut ci = prev;
            while ci > self.snap.index + 1 && self.term_at(ci - 1) == Some(my_prev_term) {
                ci -= 1;
            }
            reply(self, false, 0, ci, Some(my_prev_term), out);
            return;
        }

        // Rules 3 and 4: delete conflicting entries (only on a real
        // conflict, never because a message is old), append new ones.
        let last_new = prev + entries.len() as Index;
        let mut to_append = Vec::new();
        if self.cfg.bugs.truncate_on_append {
            if prev < self.last_index() {
                self.log.truncate((prev - self.snap.index) as usize);
                out.persist.push(Persist::Truncate { from: prev + 1 });
            }
            to_append = entries;
        } else {
            for (k, e) in entries.iter().enumerate() {
                match self.term_at(e.index) {
                    Some(t) if t == e.term => continue,
                    Some(_) => {
                        assert!(e.index > self.commit, "truncating a committed entry");
                        self.log.truncate((e.index - self.snap.index - 1) as usize);
                        out.persist.push(Persist::Truncate { from: e.index });
                        to_append = entries[k..].to_vec();
                        break;
                    }
                    None => {
                        to_append = entries[k..].to_vec();
                        break;
                    }
                }
            }
        }
        // The configuration changes if we appended a config entry or cut
        // off the one in force.
        let conf_changed =
            to_append.iter().any(|e| e.conf.is_some()) || self.conf_index > self.last_index();
        if !to_append.is_empty() {
            self.log.extend(to_append.iter().cloned());
            out.persist.push(Persist::Append(to_append));
        }
        if conf_changed {
            self.refresh_conf();
        }

        // Rule 5: advance commit, but only over entries this message vouched for.
        let new_commit = leader_commit.min(last_new);
        if new_commit > self.commit {
            self.commit = new_commit;
            self.emit_applies(out);
        }
        reply(self, true, last_new, 0, None, out);
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_append_resp(
        &mut self,
        from: NodeId,
        success: bool,
        match_index: Index,
        reject_index: Index,
        conflict_index: Index,
        conflict_term: Option<Term>,
        read_seq: u64,
        out: &mut Output,
    ) {
        if self.role != Role::Leader || !self.progress.contains_key(&from) {
            return;
        }
        self.ack_read(from, read_seq, out);
        let p = self.progress.get_mut(&from).unwrap();
        if success {
            if match_index > p.matched {
                p.matched = match_index;
                p.progressed = true;
            }
            // The probe landed (not merely a heartbeat at the old match point):
            // we know where the follower is, start pipelining.
            if p.probing && match_index + 1 >= p.next {
                p.probing = false;
                p.probe_sent = false;
            }
            p.next = p.next.max(p.matched + 1);
            self.maybe_commit(out);
            if let Some((t, _)) = self.transferring {
                if t == from && self.progress[&from].matched == self.last_index() {
                    let term = self.term;
                    self.send(from, Message::TimeoutNow { term }, out);
                }
            }
        } else {
            // Stale rejections must be ignored, or every rejection of a
            // pipelined burst restarts the whole window (a message storm).
            if reject_index <= p.matched || (p.probing && reject_index + 1 != p.next) {
                return;
            }
            let mut next = conflict_index;
            if let Some(ct) = conflict_term {
                // Skip the follower's whole conflicting term in one round trip.
                let mut i = self.last_index();
                while i > self.snap.index && self.term_at(i).unwrap() > ct {
                    i -= 1;
                }
                if i > self.snap.index && self.term_at(i) == Some(ct) {
                    next = i + 1;
                }
            }
            let p = self.progress.get_mut(&from).unwrap();
            p.next = next.min(reject_index).max(p.matched + 1);
            p.probing = true;
            p.probe_sent = false;
        }
        self.send_entries(from, out);
    }

    fn handle_install_snapshot(
        &mut self,
        from: NodeId,
        meta: SnapshotMeta,
        data: Vec<u8>,
        read_seq: u64,
        out: &mut Output,
    ) {
        if self.role != Role::Follower {
            let t = self.term;
            self.become_follower(t, Some(from), out);
        }
        self.leader = Some(from);
        self.last_leader_contact = Some(self.ticks);
        self.election_elapsed = 0;
        if meta.index <= self.commit {
            let m = self.commit;
            self.send(
                from,
                Message::InstallSnapshotResp {
                    term: self.term,
                    match_index: m,
                    read_seq,
                },
                out,
            );
            return;
        }
        let keep_suffix = self.term_at(meta.index) == Some(meta.term);
        if keep_suffix {
            let drop = (meta.index - self.snap.index) as usize;
            self.log.drain(..drop);
        } else {
            self.log.clear();
        }
        self.snap = meta;
        self.snap_data = data.clone();
        let (voters, app) = unwrap_snapshot(&data);
        if !voters.is_empty() {
            self.snap_voters = voters;
        }
        out.persist.push(Persist::Snapshot {
            meta,
            data: data.clone(),
        });
        if !keep_suffix {
            out.persist.push(Persist::Truncate {
                from: meta.index + 1,
            });
        }
        self.commit = meta.index;
        self.applied = meta.index;
        out.apply.push(Apply::Snapshot { meta, data: app });
        self.refresh_conf();
        self.send(
            from,
            Message::InstallSnapshotResp {
                term: self.term,
                match_index: meta.index,
                read_seq,
            },
            out,
        );
    }

    fn handle_snapshot_resp(
        &mut self,
        from: NodeId,
        match_index: Index,
        read_seq: u64,
        out: &mut Output,
    ) {
        if self.role != Role::Leader || !self.progress.contains_key(&from) {
            return;
        }
        self.ack_read(from, read_seq, out);
        let p = self.progress.get_mut(&from).unwrap();
        if match_index > p.matched {
            p.matched = match_index;
            p.progressed = true;
        }
        p.next = p.matched + 1;
        p.snapshot_inflight = false;
        p.probing = false;
        p.probe_sent = false;
        self.maybe_commit(out);
        self.send_entries(from, out);
    }

    /// Leader rule: commit the highest index replicated on a quorum, if that
    /// entry is from the current term (§5.4.2, figure 8).
    fn maybe_commit(&mut self, out: &mut Output) {
        if self.role != Role::Leader {
            return;
        }
        let mut matches: Vec<Index> = self.voter_progress().map(|p| p.matched).collect();
        if self.is_voter() {
            matches.push(self.last_index());
        }
        matches.sort_unstable_by(|a, b| b.cmp(a));
        let n = matches[self.quorum() - 1];
        if n > self.commit && (self.cfg.bugs.commit_old_term || self.term_at(n) == Some(self.term))
        {
            let first_in_term = self.term_at(self.commit) != Some(self.term);
            self.commit = n;
            self.emit_applies(out);
            if first_in_term && self.term_at(n) == Some(self.term) {
                for ctx in std::mem::take(&mut self.waiting_reads) {
                    self.start_read(ctx, out);
                }
            }
            if self.commit >= self.conf_index {
                let peers = self.peers.clone();
                self.progress.retain(|p, _| peers.contains(p));
            }
            // A leader that removed itself steps down once the change commits.
            if !self.is_voter() && self.commit >= self.conf_index {
                let t = self.term;
                self.become_follower(t, None, out);
            }
        }
    }

    fn emit_applies(&mut self, out: &mut Output) {
        while self.applied < self.commit {
            self.applied += 1;
            let e = self
                .entry_at(self.applied)
                .expect("committed entry present")
                .clone();
            out.apply.push(Apply::Entry(e));
        }
    }

    // ----- reads (§6.4) --------------------------------------------------

    fn start_read(&mut self, ctx: u64, out: &mut Output) {
        if self.peers.is_empty() || self.cfg.bugs.read_without_quorum {
            out.reads.push(ReadState {
                ctx,
                index: self.commit,
            });
            return;
        }
        self.read_seq += 1;
        self.read_seq_tick.insert(self.read_seq, self.ticks);
        self.pending_reads.push_back(PendingRead {
            ctx,
            index: self.commit,
            seq: self.read_seq,
        });
        for p in self.peers.clone() {
            self.send_heartbeat(p, out);
        }
    }

    fn ack_read(&mut self, from: NodeId, seq: u64, out: &mut Output) {
        let p = self.progress.get_mut(&from).unwrap();
        p.active = true;
        if seq <= p.ack_seq {
            return;
        }
        p.ack_seq = seq;
        // The highest round acknowledged by a quorum (we count ourselves).
        let mut acks: Vec<u64> = self.voter_progress().map(|p| p.ack_seq).collect();
        if self.is_voter() {
            acks.push(self.read_seq);
        }
        acks.sort_unstable_by(|a, b| b.cmp(a));
        let confirmed = acks[self.quorum() - 1];
        while let Some(r) = self.pending_reads.front() {
            if r.seq > confirmed {
                break;
            }
            let r = self.pending_reads.pop_front().unwrap();
            out.reads.push(ReadState {
                ctx: r.ctx,
                index: r.index,
            });
        }
        // Lease: a quorum heard from us at the tick round `confirmed` was
        // sent, so none of them will vote for a new leader before
        // sent_tick + election_ticks_min on their own clocks.
        if let Some(&sent) = self.read_seq_tick.get(&confirmed) {
            let len = if self.cfg.bugs.long_lease {
                self.cfg.election_ticks_max * 4
            } else {
                self.cfg.lease_ticks
            };
            self.lease_until = self.lease_until.max(sent + len);
        }
        let keep = self.read_seq_tick.split_off(&confirmed);
        self.read_seq_tick = keep;
    }
}
