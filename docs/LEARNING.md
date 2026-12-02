# Learning notes: building a Raft KV store and trying to break it

This is the walk-through behind Mbolo, in the order things matter when you
build one. Each section ends with where to look in the code. Numbers quoted
here come from `bench/results/` (render them with `scripts/render_tables.py`).

**How to use these notes.** Each section opens with a question. Try to answer
it before reading on; write your guess down. The folded blocks are
predictions and exercises: guess first, then open. Most sections have a
"Try it" you can run with `mbolo-sim` or a local cluster. The interactive
version of sections 2, 3 and 9, with a live cluster to break, is at
https://mbolo.zaleo.dev/en/learn/ (French: https://mbolo.zaleo.dev/apprendre/).

## 1. Why consensus is hard

> **Question.** If a node stops answering, should the others wait for it or go on without it? Pick one and find the case where your choice breaks.


Several machines must agree on one sequence of commands, while any of them
may crash and the network may lose, delay, duplicate or reorder messages.

The FLP result (Fischer, Lynch, Paterson, 1985) says that in a fully
asynchronous system, where message delays have no upper bound, no
deterministic protocol can guarantee agreement if even one process may crash.
The intuition: a node that has gone quiet is indistinguishable from a node
that is slow. If you wait for it, you may wait forever (no progress). If you
decide without it, it might have decided otherwise (no safety). Some
execution always sits on that knife edge.

Practical protocols (Paxos, Raft, Viewstamped Replication) get around FLP by
splitting the two goals:

- **Safety never depends on timing.** No two nodes ever decide differently,
  whatever the delays, drops or crashes.
- **Liveness depends on timing being "good enough" for a while.** Progress
  needs a period where messages arrive within the election timeout.

Keep that split in mind for everything below. Every timer in Raft (election
timeout, heartbeat, lease) is there for liveness, with one exception: leader
leases (section 8) put a timing assumption into safety, which is why they are
the risky read path.

<details><summary>Answer to the opening question</summary>

Both choices break. Wait, and a crashed node stalls you forever (no liveness). Go on, and a slow node that was still alive may have decided differently (no safety). Raft goes on with a majority and makes sure a minority can never decide anything, which is why it needs timing only for progress.
</details>

## 2. Raft in one page, rule by rule

> **Question.** A candidate wins a majority of votes. How can we be sure it already holds every committed entry, when nobody checked its log against the leader's?


Raft elects a leader, the leader appends client commands to its log and
replicates them, and an entry is committed once a majority stores it.
Figure 2 of the paper is the checklist; each rule exists to stop a specific
failure. Code: `src/raft/mod.rs`, tests in `src/raft/tests.rs` (one or more
per rule).

**Terms.** Time is cut into numbered terms, each with at most one leader.
Every message carries the sender's term.
- *If you see a higher term, adopt it and become a follower.* Prevents a
  deposed leader from carrying on after the cluster moved on.
- *Reject messages with a lower term.* A stale leader's AppendEntries must
  not overwrite anything.

**Elections (§5.2).**
- *Vote at most once per term, and persist the vote before answering.*
  Otherwise two candidates can each collect a majority in the same term: two
  leaders. The `forget-vote` mutation removes the persistence. It is hard to
  catch: a voter must crash right after voting and be asked again in the same
  term by a second candidate. Before candidates retransmitted vote requests it
  survived 2,000 seeds; afterwards an earlier version of the code hit two
  leaders in term 7 at seed 3,917, and the final code broke log matching at
  seed 430 (one seed in 432).
- *Only vote for a candidate whose log is at least as up to date as yours*
  (higher last term, or same last term and at least as long). This is what
  makes **leader completeness** hold: a majority holds every committed entry,
  the candidate needs a majority of votes, so at least one voter has every
  committed entry and refuses a candidate missing one. The `skip-log-check`
  mutation broke leader completeness in 56% of seeds.
- *Randomized election timeouts* make split votes rare. Timer resets matter
  too: reset only when you hear from the current leader or grant a vote.
  Section 6 tells how I got this wrong.

**Log replication (§5.3).**
- *AppendEntries carries (prev_index, prev_term); the follower rejects it if
  its log has no matching entry there.* By induction this gives **log
  matching**: if two logs have an entry with the same index and term, they
  are identical up to that point.
- *On a conflict (same index, different term), delete that entry and
  everything after it, then append.* Only on a real conflict: a delayed or
  duplicated AppendEntries carries entries the follower already has; if it
  truncated "everything after prev_index" anyway, it would drop entries it
  had already acknowledged and that may be committed. The
  `truncate-on-append` mutation does exactly this and fails every seed.
- *Follower commit index = min(leaderCommit, index of last new entry).* The
  follower only trusts the leader's commit index for the prefix this message
  proved matches.

**Commitment (§5.4.2, figure 8).**
- *A leader only commits entries from its own term by counting replicas.*
  Entries from earlier terms become committed indirectly, when a later entry
  of the current term commits. Figure 8 of the paper shows an old-term
  entry replicated on a majority that can still be overwritten by a later
  leader. That's why a new leader appends a no-op right away
  (`become_leader`).
- The `commit-old-term` mutation was **never** caught by the simulator in
  20,000 seeds. The no-op hides it: the old-term entries and the no-op
  usually travel in the same AppendEntries, so the no-op commits in the same
  step and the buggy shortcut never matters. The unit test
  `leader_only_commits_current_term_entries_figure_8` pins the rule instead.
  A blind spot of random testing worth remembering: a defence elsewhere in
  the design can hide a bug from end-to-end tests.

**Persistence.** Term, vote and log must be on stable storage *before* the
node answers any RPC that depends on them. In this code the core returns
`persist` actions and `messages` separately, and the contract (enforced by
both drivers) is: fsync the persist actions, then send. The `fsync-lies`
mutation (the disk drops the last batch it said was synced) broke leader
completeness in 2.7% of seeds.

**Common wrong idea.** "An entry stored on a majority is committed." Only for
entries of the leader's current term; figure 8 shows an older one being
overwritten.

**Try it.** Predict how many of 200 seeds fail with the up-to-date check
removed, then run:

```sh
cargo run --release --bin mbolo-sim -- --seeds 0..200 --bug skip-log-check --threads 4
```

<details><summary>What you should see</summary>

Around 55 to 60% of seeds fail (119 of 200 on the dev laptop), almost all on
leader completeness. Replay one with the printed `--trace` command and find
the vote that should have been refused.
</details>

<details><summary>Check yourself: why must the vote be fsynced before the reply leaves?</summary>

A node that votes, crashes and restarts without the vote can vote again in
the same term for another candidate: two leaders in one term. That is the
`forget-vote` mutation, caught in 1 seed of 432 because it needs a crash at
exactly that moment.
</details>

## 3. Engineering choices in the core

> **Question.** Why would you write a consensus core that cannot read the clock, open a socket or touch the disk?


**Pure state machine.** `Node` has no clock, socket or disk. Inputs:
`tick()`, `step(msg)`, `propose()`, `read_index()`. Output: an `Output` with
persist actions, messages, entries to apply, read results. Three benefits:
the unit tests drive it message by message; the simulator runs the real
code; the TCP node is a thin loop. This is the etcd/raft design.

**Determinism.** No `HashMap` iteration in the core (its order is randomised
per process); `BTreeMap`s instead. Randomness comes from a seeded PRNG
(`src/rng.rs`).

**Pipelining with probe/replicate states.** A leader can wait for each
AppendEntries ack (stop-and-wait) or keep a window of entries in flight. Acks
carry the follower's match index and are cumulative, so a lost ack is
repaired by the next one. When the leader does not know where a follower's
log diverges (a new leader, or after a rejection) it *probes* with one
message at a time. See section 6 for the bug that taught me this.

**Fast backup.** A rejection carries a hint (the follower's first index of
the conflicting term, or its log length), so the leader skips a whole term
per round trip instead of one entry.

**Pre-vote and check-quorum (thesis §9.6).** A node cut off from the cluster
keeps timing out. Without pre-vote it increments its term each time, and
when it comes back its higher term forces the healthy leader to step down.
With pre-vote it first asks "would you vote for me?" without changing any
state, and only starts a real election if a majority says yes.
Check-quorum makes a leader that has not heard from a majority for an
election timeout step down, and makes followers ignore vote requests while
they have a live leader.

**Leadership transfer (thesis §3.10).** The leader brings the target up to
date, then sends `TimeoutNow`; the target starts an election immediately,
skipping pre-vote and the leader-stickiness check.

## 4. Linearizability vs serializability

> **Question.** A write returns OK at 10:00:00. A read starts at 10:00:01 on another node and returns the old value. Which guarantee is broken, and which one is not?


Both are "it looks like one copy", but about different things.

- **Serializability** is about transactions over many objects: the result
  equals *some* serial order of the transactions. That order need not match
  real time: a serializable database may let you miss a write that finished
  before your read started.
- **Linearizability** is about single operations on one object: each
  operation appears to take effect at one instant between its call and its
  return, so the order respects real time. If a write returned before a read
  began, the read must see it (or something newer).
- *Strict serializability* is both.

Mbolo promises linearizable get/put/cas per key. That's what the checker
verifies.

**Exactly-once effects.** A client that times out does not know whether its
write was applied. If it retries naively, a `cas` may apply twice. Each
command carries `(client_id, seq)`; the state machine keeps the last seq and
its result per client (`src/kv.rs`) and returns the stored result for a
duplicate. The session table is part of the snapshot, otherwise a node
restored from a snapshot would forget it.

**How the checker works** (`src/check.rs`). The history is a list of
operations with call time, return time and result; an operation with an
unknown outcome gets return time infinity (it may have applied at any point
after its call, or never). Wing and Gong's algorithm searches for an order:
take, in time order, any operation whose call has happened; if the model
(a register) accepts it, linearize it and continue; when we reach the
*return* of an operation we have not placed yet, backtrack. Lowe's
memoisation caches (set of linearized operations, register value) pairs
already explored, which turns an exponential search into something that
checks thousands of operations in milliseconds. Keys are independent
registers, so the history is split per key first.

<details><summary>Answer to the opening question</summary>

Linearizability is broken: the read began after the write returned, so it
must see it. Serializability alone would allow it, because it only asks for
some serial order, not one that respects real time.
</details>

<details><summary>Check yourself: a client's `cas` times out. Is it safe to resend?</summary>

Only with the same `(client_id, seq)`. The session table then returns the
stored result instead of applying it again. Resending as a new command could
apply the compare-and-set twice.
</details>

## 5. Why deterministic simulation finds bugs normal tests miss

> **Question.** A test suite of 30,000 runs passes with zero failures. What does that prove about the code, and what would you do to find out?


Distributed bugs need a particular interleaving: this message delayed past
that election, this node crashing between two writes. On real machines those
interleavings are rare and, when they happen, you cannot reproduce them.

The simulator (`src/sim.rs`) replaces time, network and disk with a priority
queue of events, driven by one seeded PRNG:

- network: latency 0.1-5 ms or 0.1-20 ms, drops up to 10%, duplicates up to
  5% (so reordering comes for free), 1% of messages delayed up to 2 s,
  two-way and one-way partitions;
- crashes: of the leader or a random node, restarted after 10-60 ms
  (supervisor) or 0.2-2 s; *torn* crashes in the middle of a persist batch,
  where only a prefix of the writes reach the disk;
- clocks: each node ticks at its own rate (drift of +-2% by default, up to
  +-50% in the drift sweeps);
- config: 3 or 5 nodes, pipelining on/off, pre-vote and check-quorum on/off,
  per seed.

Invariants are checked after every step: one leader per term (election
safety), every (index, term) names the same entry with the same predecessor
on every node forever (log matching, checked on every append), a new leader
holds every committed entry (leader completeness), committed entries never
change (state machine safety). At the end: the client history must be
linearizable, replicas at the same applied index must have the same state,
and clients must make progress after faults stop (liveness).

A failing seed prints a replay command; `--trace` prints every role change,
crash, partition and client event. The same seed always produces the same
run (`tests/sim.rs` checks the event-trace fingerprint).

**Is the simulator any good? Mutation testing.** A test suite that never
fails proves little. So the core has switches that inject known bugs
(`Bugs` in `src/raft/mod.rs`) and the sweep counts how many seeds catch each
one. Seven of eight were caught, at very different rates: from every seed
(`truncate-on-append`) to one seed in 2,000 (`long-lease`). The rates teach
as much as the catches. `long-lease` is mostly hidden by check-quorum, which
makes an isolated leader step down within about 300 ms and so shrinks the
window where an overlong lease can serve a stale read; the one catch is a
real stale read found by the linearizability checker. `commit-old-term` was
never caught in 20,000 seeds: the no-op hides it (section 2). Random search
covers the common shape of failures well and rare corners poorly; targeted
scenarios or a model checker (TLA+/TLC) are the next step.

**Common wrong idea.** "Zero failures means no bugs." It means no bugs *this
search can see*. Mutation testing measures what it can see; figure 8 is the
counter-example.

**Try it.** Pick a mutation, guess its catch rate from what you know of the
rule it breaks, then check:

```sh
cargo run --release --bin mbolo-sim -- --seeds 0..2000 --bug read-without-quorum --stop-on-failure
```

<details><summary>What you should see</summary>

It stops at seed 19 with a linearizability violation: a deposed leader on the
minority side served a stale read. The full sweep catches it in 66 of 2,000
seeds.
</details>

## 6. Bugs found in my code

The first two are real bugs I wrote, found by the simulator, not injected on purpose. The third I found by hand.

**Bug 1: an exponential message storm from pipelining.** The first pipelined
version reacted to any AppendEntries rejection by resetting `next_index` and
sending the window again. When a leader had k messages in flight and they all
bounced, each rejection re-sent a full window, whose rejections each re-sent
a full window, and so on. Found while running the `truncate-on-append`
mutation: seed 0 never finished (the injected bug made rejections frequent,
but the storm was my code's fault). Fix: etcd's probe/replicate states. A
rejection moves the follower to *probe*: one message at a time, and
rejections that don't answer the current probe are ignored as stale. The
simulator now also fails any run with more than 5M events, so a storm shows
up as a failure, not a hang.

**Bug 2: an election livelock under clock drift.** With nodes' clocks
differing by 30-50%, 1-4% of seeds ended with no leader at all, forever,
and the liveness check failed. The trace (seed 18, `--drift 0.5`) showed a
node with a stale log and the fastest clock timing out over and over: term
70, 71, 72... Every other node rejected it (log not up to date) but adopted
its term, and my `become_follower` reset the election timer when it did. So
the stale node's frequent requests kept resetting everyone else's timers, and
none of the nodes that *could* win ever timed out. Figure 2 says the timer
resets only on AppendEntries from the current leader or when granting a
vote. Fix plus regression test:
`higher_term_vote_request_does_not_reset_election_timer`. Pre-vote would
also have masked it, which is why the sweeps randomise pre-vote off in 30%
of seeds.

**A third one, found by hand, not by the simulator.** Running the README's
membership example on a real cluster, the node I had just removed still
listed itself as a voter and kept pre-voting forever. The leader dropped its
replication state the moment it *appended* the removal, so the removed node
never received the entry that removes it. Nothing broke: pre-vote and
check-quorum stopped it from disturbing anyone, so no invariant, no
linearizability check and no liveness check failed, and the simulator was
silent. Fix: keep replicating to a removed node until its removal commits
(its acks never count toward a quorum); regression test
`removed_node_learns_its_removal`. Lesson: checkers only see what they
check. "Wasteful but harmless" behaviour needs either a metric (here, vote
requests after faults stop) or someone looking at a real system.

## 7. fsync and durability

> **Question.** `kill -9` a node right after `write()` returns. Is the data lost? And if you pull the power instead?


`write()` puts bytes in the OS page cache. A process crash (kill -9) does not
lose them; a power loss or kernel crash does. `fsync`/`fdatasync` returns only
once the device has the data. Raft's safety argument assumes that what a node
acknowledged survives any crash, so acknowledged means fsynced.

The WAL (`src/storage.rs`): records are `[len][crc32][payload]`, appended,
then one `fdatasync` per batch. A crash mid-write leaves a torn tail;
recovery stops at the first record whose length or checksum is wrong and
truncates there. That's safe because nothing from that batch was sent
before the fsync finished. Snapshots go through write-temp, fsync, rename,
fsync-the-directory (the rename itself is metadata and needs the directory
synced).

What fsync costs here (WSL2, ext4 on a virtual disk): about 3.3 ms alone,
about 7 ms when the three nodes sync at once. A write is committed after at
least two fsyncs in sequence (leader, then follower), so one client sees
about 8 ms per put on a quiet machine, 17 ms in the recorded runs (other jobs
were using the disk and CPU, load average about 6). With fsync off it is
1.7 ms. Under load the node's
single event loop blocks during fsync, so requests queue behind other
batches' syncs.

**Group commit** is the answer: the node loop takes every event already
waiting, then one fsync covers them all. With 64 clients that turns a
few hundred puts/s into thousands. With batching off (one event, one fsync)
and 64 clients the queue grows faster than it drains: heartbeats queue
behind client work, followers time out, leadership churns, and throughput
collapses. The README's throughput table shows this.

What is *not* done: the thesis (§10.2.1) lets the leader write to its own
disk in parallel with replicating, and a separate fsync thread would stop the
event loop from blocking. Both would cut latency under load.

<details><summary>Answer to the opening question</summary>

`kill -9`: no, the bytes are in the page cache and the kernel writes them
later. Power loss: yes, unless `fsync` returned first. That is also why the
Jepsen-style harness (kill -9 on one machine) cannot test fsync, and the
simulator's torn crashes and `fsync-lies` mutation do instead.
</details>

<details><summary>Check yourself: why does turning batching off make 5 nodes with 64 clients complete nothing?</summary>

One fsync per event makes the queue grow faster than it drains. Heartbeats
wait behind client writes, followers time out, leadership churns, and no
leader lives long enough to commit (README throughput table, 5-node rows).
</details>

## 8. Snapshots and log compaction

The log grows forever unless the state machine is snapshotted. Every N
applied entries the server serialises the state machine (data and session
table), the core records `(last_included_index, term)` and drops the prefix.
A follower too far behind (its `next_index` is inside the compacted prefix)
gets an InstallSnapshot instead of entries. On receipt: if its log contains
the snapshot's last entry with the same term, it keeps the suffix; otherwise
it discards the whole log. Either way the snapshot replaces its state
machine. The simulator takes a snapshot every 40 entries so this path runs
constantly; the process test (`tests/cluster.rs`) checks a killed leader
restarts from snapshot + WAL and catches up.

## 9. Read paths

> **Question.** The leader has every committed write applied in memory. Why can't it just answer a `get` from there?


Reads are where "linearizable" is easiest to lose. A leader can't simply
answer from its state: it may have been deposed by a partition without
knowing it, and a new leader may already have accepted writes.

| path | how | cost | assumption |
|---|---|---|---|
| log read | put the read through the log like a write | a log append, replication and two fsyncs | none |
| ReadIndex (§6.4) | record commit index, confirm leadership with one heartbeat round to a majority, wait until applied >= that index, answer | one round trip, no disk | none |
| lease | after a majority acked a heartbeat sent at time t, no other leader can exist before t + election timeout; answer locally until t + lease | nothing | bounded clock drift |

Two details in ReadIndex: a new leader must first commit an entry of its own
term (the no-op), or its commit index may be behind the old leader's; and the
heartbeat round must be *sent after* the read arrived, so the acks prove
leadership at a time after the read began.

Leases are only safe if the followers promise not to vote for anyone else
for an election timeout after hearing from the leader (here: leader
stickiness via check-quorum), and if no node's clock runs so far off that
the promise expires before the leader thinks it does. Here the lease is 10
ticks against a 15-tick minimum election timeout, which tolerates about 20%
of relative drift. One subtle case: a node that restarts has forgotten its
promise, so it refuses to vote for its first election timeout after boot.

The `read-without-quorum` mutation (ReadIndex without the heartbeat round)
was caught by the linearizability checker in 3.3% of seeds: stale reads
from a deposed leader on the minority side of a partition. Measured cost on
3 local nodes is in the README's read-path table.

<details><summary>Check yourself: why must the ReadIndex heartbeat round be sent *after* the read arrived?</summary>

The acks must prove the node was still leader at some instant after the read
began. Acks to a heartbeat sent earlier only prove it was leader before, and
a new leader could have committed a write in between.
</details>

## 10. Membership changes

> **Question.** Going from {1,2,3} to {1,2,3,4,5} in one step: find two majorities, one per configuration, that share no node.


Adding or removing servers is dangerous because, during the switch, some
nodes use the old configuration and some the new. If both could form a
majority at the same moment, two leaders could be elected in one term.
Raft offers two ways out (thesis chapter 4):

- **Joint consensus**: an intermediate configuration that needs a majority
  of the old *and* of the new set. General, but more code.
- **Single-server changes**: add or remove one voter at a time. Any majority
  of {old} and any majority of {old plus or minus one} overlap, so no
  intermediate state is needed. This is what Mbolo implements.

Rules, in `src/raft/mod.rs` (`propose_conf_change`, `refresh_conf`):

- A configuration is a log entry and takes effect on each node *as soon as
  it is appended*, committed or not. If it is truncated later (a new leader
  overwrote it), the node falls back to the previous one.
- Only one change can be uncommitted at a time. Two in a row could jump from
  {1,2,3} to {1,2,3,4,5} without the overlap guarantee.
- A new leader must commit an entry of its own term (its no-op) before
  proposing a change. Without this rule, found by Ongaro after the thesis
  (raft-dev, 2015), a change proposed by a leader of an old term and one by a
  newer leader can combine into disjoint majorities.
- Nodes outside the configuration never start elections. A leader that
  removes itself keeps replicating but does not count its own copy toward
  the quorum, and steps down once the change commits.
- Snapshots record the voter set at their index, so a node restored from a
  snapshot knows the configuration.

Tested by unit tests (add, remove the leader, truncated config entry,
snapshot), a process test (`tests/membership.rs`: add node 4, remove the
leader while writing), simulator sweeps with membership changes as a fault,
and a Jepsen run with a membership nemesis. The `unsafe-conf-change`
mutation (drop both rules above) is in the mutation table; see section 5
for what random search can and cannot find.

<details><summary>Answer to the opening question</summary>

A majority of {1,2,3} needs two nodes: {1,2}. A majority of {1,2,3,4,5}
needs three: {3,4,5}. They share nothing, so
both sides could elect a leader in the same term. Adding one node at a time
makes every pair of majorities overlap.
</details>

## 11. What I would do next

- Joint consensus, and a learner (non-voting catch-up) phase before a new
  node becomes a voter.
- Leader fsync in parallel with replication; fsync off the event loop.
- A TLA+ spec of the core rules, checked with TLC, to cover the corners
  random simulation misses (`commit-old-term`).
- Targeted fault schedules in the simulator ("crash the voter right after it
  votes").
- Exercising the Jepsen harness with a deliberately broken node build, the
  way the simulator's mutations do.

## Explain it back

Without looking, explain to a colleague in five sentences how Mbolo can lose
the leader, a network link and a disk write at once and still return only
linearizable answers. Name the rule that covers each failure. If one is
missing, reread its section.

## Read next

- The Raft paper, extended version: https://raft.github.io/raft.pdf (figure 2 is the checklist).
- Ongaro's thesis, chapters 3, 4, 6 and 9: https://github.com/ongardie/dissertation
- Jepsen on linearizability: https://jepsen.io/consistency/models/linearizable
- Will Wilson, "Testing distributed systems w/ deterministic simulation" (FoundationDB, Strange Loop 2014).
- In this repo: `src/raft/tests.rs` reads as an executable version of section 2.
