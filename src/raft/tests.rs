//! One test (or more) per rule of figure 2, plus the extensions we rely on.
use super::*;

fn cfg() -> Config {
    Config {
        election_ticks_min: 10,
        election_ticks_max: 10,
        heartbeat_ticks: 2,
        max_entries_per_msg: 64,
        max_inflight: 4,
        pre_vote: false,
        check_quorum: false,
        lease_ticks: 0,
        bugs: Bugs::default(),
    }
}

fn node(id: NodeId, n: u64) -> Node {
    Node::new(id, (1..=n).collect(), cfg(), 42)
}

fn node_cfg(id: NodeId, n: u64, c: Config) -> Node {
    Node::new(id, (1..=n).collect(), c, 42)
}

fn ent(index: Index, term: Term) -> Entry {
    Entry::new(index, term, vec![index as u8])
}

/// A node restored with a given log and term.
fn with_log(id: NodeId, n: u64, term: Term, terms: &[Term]) -> Node {
    let entries = terms
        .iter()
        .enumerate()
        .map(|(i, &t)| ent(i as Index + 1, t))
        .collect();
    Node::restore(
        id,
        (1..=n).collect(),
        cfg(),
        42,
        HardState {
            term,
            voted_for: None,
        },
        None,
        entries,
    )
}

fn ticks(n: &mut Node, k: u64) -> Output {
    let mut out = Output::default();
    for _ in 0..k {
        n.tick(&mut out);
    }
    out
}

fn msgs_to(out: &Output, to: NodeId) -> Vec<Message> {
    out.messages
        .iter()
        .filter(|e| e.to == to)
        .map(|e| e.msg.clone())
        .collect()
}

/// Deliver messages among `nodes` until nothing is left (no faults).
fn settle(nodes: &mut [Node], mut queue: Vec<Envelope>) {
    let mut rounds = 0;
    while !queue.is_empty() {
        rounds += 1;
        assert!(rounds < 10_000, "no quiescence");
        let mut next = Vec::new();
        for env in queue {
            let n = nodes.iter_mut().find(|n| n.id() == env.to).unwrap();
            let mut out = Output::default();
            n.step(env.from, env.msg, &mut out);
            n.flush(&mut out);
            next.extend(out.messages);
        }
        queue = next;
    }
}

fn elect(nodes: &mut [Node], id: NodeId) {
    let n = nodes.iter_mut().find(|n| n.id() == id).unwrap();
    let out = ticks(n, 10);
    settle(nodes, out.messages);
    assert!(nodes.iter().find(|n| n.id() == id).unwrap().is_leader());
}

// ----- Rules for all servers ---------------------------------------------

#[test]
fn higher_term_converts_to_follower_and_clears_vote() {
    let mut n = node(1, 3);
    ticks(&mut n, 10); // candidate in term 1, voted for itself
    assert_eq!(n.role(), Role::Candidate);
    let mut out = Output::default();
    n.step(
        2,
        Message::RequestVoteResp {
            term: 5,
            granted: false,
            pre_vote: false,
        },
        &mut out,
    );
    assert_eq!(n.role(), Role::Follower);
    assert_eq!(n.term(), 5);
    assert_eq!(n.voted_for(), None);
    assert!(out.persist.contains(&Persist::HardState(HardState {
        term: 5,
        voted_for: None
    })));
}

#[test]
fn commit_is_applied_in_order() {
    let mut n = with_log(1, 3, 1, &[1, 1, 1]);
    let mut out = Output::default();
    n.step(
        2,
        Message::AppendEntries {
            term: 1,
            prev_index: 3,
            prev_term: 1,
            entries: vec![],
            commit: 2,
            read_seq: 0,
        },
        &mut out,
    );
    let applied: Vec<Index> = out
        .apply
        .iter()
        .map(|a| match a {
            Apply::Entry(e) => e.index,
            _ => 0,
        })
        .collect();
    assert_eq!(applied, vec![1, 2]);
    assert_eq!(n.applied_index(), 2);
}

// ----- Followers -----------------------------------------------------------

#[test]
fn follower_starts_election_after_timeout() {
    let mut n = node(1, 3);
    let out = ticks(&mut n, 9);
    assert_eq!(n.role(), Role::Follower);
    assert!(out.messages.is_empty());
    let out = ticks(&mut n, 1);
    assert_eq!(n.role(), Role::Candidate);
    assert_eq!(n.term(), 1);
    assert_eq!(n.voted_for(), Some(1));
    // Term and vote are persisted in the same output as the vote requests.
    assert_eq!(
        out.persist,
        vec![Persist::HardState(HardState {
            term: 1,
            voted_for: Some(1)
        })]
    );
    assert_eq!(out.messages.len(), 2);
}

#[test]
fn append_entries_resets_election_timer() {
    let mut n = node(1, 3);
    for _ in 0..5 {
        ticks(&mut n, 8);
        let mut out = Output::default();
        n.step(
            2,
            Message::AppendEntries {
                term: 1,
                prev_index: 0,
                prev_term: 0,
                entries: vec![],
                commit: 0,
                read_seq: 0,
            },
            &mut out,
        );
    }
    assert_eq!(n.role(), Role::Follower);
    assert_eq!(n.leader(), Some(2));
}

// ----- RequestVote RPC -----------------------------------------------------

#[test]
fn vote_rejected_for_stale_term() {
    let mut n = with_log(1, 3, 3, &[]);
    let mut out = Output::default();
    n.step(
        2,
        Message::RequestVote {
            term: 2,
            last_log_index: 0,
            last_log_term: 0,
            pre_vote: false,
            transfer: false,
        },
        &mut out,
    );
    assert_eq!(
        msgs_to(&out, 2),
        vec![Message::RequestVoteResp {
            term: 3,
            granted: false,
            pre_vote: false
        }]
    );
}

#[test]
fn at_most_one_vote_per_term() {
    let mut n = node(1, 3);
    let mut out = Output::default();
    let rv = |t| Message::RequestVote {
        term: t,
        last_log_index: 0,
        last_log_term: 0,
        pre_vote: false,
        transfer: false,
    };
    n.step(2, rv(1), &mut out);
    n.step(3, rv(1), &mut out);
    n.step(2, rv(1), &mut out); // a retry from the same candidate is fine
    let granted: Vec<(NodeId, bool)> = out
        .messages
        .iter()
        .map(|e| {
            (
                e.to,
                matches!(e.msg, Message::RequestVoteResp { granted: true, .. }),
            )
        })
        .collect();
    assert_eq!(granted, vec![(2, true), (3, false), (2, true)]);
    assert!(out.persist.contains(&Persist::HardState(HardState {
        term: 1,
        voted_for: Some(2)
    })));
}

#[test]
fn vote_requires_up_to_date_log() {
    // Voter log: terms [1, 2]. A candidate whose last term is older loses
    // even with a longer log; equal last term needs >= length.
    let cases = [
        ((5, 1), false), // longer but older last term
        ((1, 2), false), // same last term, shorter
        ((2, 2), true),  // same last term, same length
        ((1, 3), true),  // newer last term, shorter
    ];
    for ((lli, llt), want) in cases {
        let mut n = with_log(1, 3, 2, &[1, 2]);
        let mut out = Output::default();
        n.step(
            2,
            Message::RequestVote {
                term: 3,
                last_log_index: lli,
                last_log_term: llt,
                pre_vote: false,
                transfer: false,
            },
            &mut out,
        );
        let got = matches!(
            msgs_to(&out, 2)[0],
            Message::RequestVoteResp { granted: true, .. }
        );
        assert_eq!(got, want, "candidate ({lli},{llt})");
    }
}

// ----- Candidates ----------------------------------------------------------

#[test]
fn candidate_with_quorum_becomes_leader_and_appends_noop() {
    let mut n = node(1, 3);
    ticks(&mut n, 10);
    let mut out = Output::default();
    n.step(
        2,
        Message::RequestVoteResp {
            term: 1,
            granted: true,
            pre_vote: false,
        },
        &mut out,
    );
    assert!(n.is_leader());
    assert_eq!(n.last_index(), 1);
    assert_eq!(n.entries()[0].data, Vec::<u8>::new());
    // Immediately announces itself with AppendEntries to every peer.
    assert_eq!(
        out.messages
            .iter()
            .filter(|e| matches!(e.msg, Message::AppendEntries { .. }))
            .count(),
        2
    );
}

#[test]
fn candidate_steps_down_on_append_from_same_term_leader() {
    let mut n = node(1, 3);
    ticks(&mut n, 10);
    let mut out = Output::default();
    n.step(
        3,
        Message::AppendEntries {
            term: 1,
            prev_index: 0,
            prev_term: 0,
            entries: vec![],
            commit: 0,
            read_seq: 0,
        },
        &mut out,
    );
    assert_eq!(n.role(), Role::Follower);
    assert_eq!(n.leader(), Some(3));
}

#[test]
fn split_vote_starts_new_election() {
    let mut n = node(1, 3);
    ticks(&mut n, 10);
    assert_eq!(n.term(), 1);
    ticks(&mut n, 10);
    assert_eq!(n.term(), 2);
    assert_eq!(n.role(), Role::Candidate);
}

// ----- AppendEntries RPC -----------------------------------------------------

#[test]
fn append_rejects_stale_term() {
    let mut n = with_log(1, 3, 4, &[]);
    let mut out = Output::default();
    n.step(
        2,
        Message::AppendEntries {
            term: 3,
            prev_index: 0,
            prev_term: 0,
            entries: vec![ent(1, 3)],
            commit: 0,
            read_seq: 0,
        },
        &mut out,
    );
    assert!(matches!(
        msgs_to(&out, 2)[0],
        Message::AppendEntriesResp {
            term: 4,
            success: false,
            ..
        }
    ));
    assert_eq!(n.last_index(), 0);
}

#[test]
fn append_rejects_missing_prev_with_hint() {
    let mut n = with_log(1, 3, 2, &[1, 1]);
    let mut out = Output::default();
    n.step(
        2,
        Message::AppendEntries {
            term: 2,
            prev_index: 5,
            prev_term: 2,
            entries: vec![],
            commit: 0,
            read_seq: 0,
        },
        &mut out,
    );
    match &msgs_to(&out, 2)[0] {
        Message::AppendEntriesResp {
            success: false,
            conflict_index: 3,
            conflict_term: None,
            reject_index: 5,
            ..
        } => {}
        m => panic!("{m:?}"),
    }
}

#[test]
fn append_rejects_term_mismatch_with_first_index_of_term() {
    let mut n = with_log(1, 3, 3, &[1, 2, 2, 2]);
    let mut out = Output::default();
    n.step(
        2,
        Message::AppendEntries {
            term: 3,
            prev_index: 4,
            prev_term: 3,
            entries: vec![],
            commit: 0,
            read_seq: 0,
        },
        &mut out,
    );
    match &msgs_to(&out, 2)[0] {
        Message::AppendEntriesResp {
            success: false,
            conflict_index: 2,
            conflict_term: Some(2),
            ..
        } => {}
        m => panic!("{m:?}"),
    }
}

#[test]
fn append_truncates_conflicting_suffix() {
    let mut n = with_log(1, 3, 3, &[1, 2, 2]);
    let mut out = Output::default();
    n.step(
        2,
        Message::AppendEntries {
            term: 3,
            prev_index: 1,
            prev_term: 1,
            entries: vec![ent(2, 3), ent(3, 3)],
            commit: 0,
            read_seq: 0,
        },
        &mut out,
    );
    let terms: Vec<Term> = n.entries().iter().map(|e| e.term).collect();
    assert_eq!(terms, vec![1, 3, 3]);
    assert_eq!(
        out.persist,
        vec![
            Persist::Truncate { from: 2 },
            Persist::Append(vec![ent(2, 3), ent(3, 3)])
        ]
    );
}

#[test]
fn stale_append_does_not_truncate_matching_entries() {
    // The follower already has [1,1,1] from this leader; a delayed message
    // carrying only entry 2 must not cut entry 3.
    let mut n = with_log(1, 3, 1, &[1, 1, 1]);
    let mut out = Output::default();
    n.step(
        2,
        Message::AppendEntries {
            term: 1,
            prev_index: 1,
            prev_term: 1,
            entries: vec![ent(2, 1)],
            commit: 0,
            read_seq: 0,
        },
        &mut out,
    );
    assert_eq!(n.last_index(), 3);
    assert!(out.persist.is_empty());
    assert!(matches!(
        msgs_to(&out, 2)[0],
        Message::AppendEntriesResp {
            success: true,
            match_index: 2,
            ..
        }
    ));
}

#[test]
fn follower_commit_is_min_of_leader_commit_and_last_new() {
    // Leader says commit=10 but only vouches for entries up to 2.
    let mut n = with_log(1, 3, 1, &[1, 1, 1]);
    let mut out = Output::default();
    n.step(
        2,
        Message::AppendEntries {
            term: 1,
            prev_index: 1,
            prev_term: 1,
            entries: vec![ent(2, 1)],
            commit: 10,
            read_seq: 0,
        },
        &mut out,
    );
    assert_eq!(n.commit_index(), 2);
}

// ----- Leaders ---------------------------------------------------------------

#[test]
fn leader_sends_heartbeats() {
    let mut nodes: Vec<Node> = (1..=3).map(|i| node(i, 3)).collect();
    elect(&mut nodes, 1);
    let out = ticks(&mut nodes[0], 2);
    assert_eq!(
        out.messages
            .iter()
            .filter(
                |e| matches!(&e.msg, Message::AppendEntries { entries, .. } if entries.is_empty())
            )
            .count(),
        2
    );
}

#[test]
fn leader_replicates_and_commits_on_quorum() {
    let mut nodes: Vec<Node> = (1..=3).map(|i| node(i, 3)).collect();
    elect(&mut nodes, 1);
    let mut out = Output::default();
    let (idx, _) = nodes[0].propose(b"x".to_vec(), &mut out).unwrap();
    nodes[0].flush(&mut out);
    settle(&mut nodes, out.messages);
    assert_eq!(nodes[0].commit_index(), idx);
    // Followers learn the commit index on the next heartbeat.
    let out = ticks(&mut nodes[0], 2);
    settle(&mut nodes, out.messages);
    for n in &nodes {
        assert_eq!(n.commit_index(), idx);
    }
}

#[test]
fn leader_backs_up_next_index_to_repair_follower() {
    // Follower 2 has a divergent suffix from an old term.
    let mut l = with_log(1, 3, 3, &[1, 1, 1]);
    let f2 = with_log(2, 3, 3, &[1, 2, 2, 2]);
    let f3 = with_log(3, 3, 3, &[1, 1, 1]);
    let mut nodes = vec![l, f2, f3];
    elect(&mut nodes, 1);
    l = nodes.remove(0);
    nodes.insert(0, l);
    let out = ticks(&mut nodes[0], 2);
    settle(&mut nodes, out.messages);
    let t1: Vec<Term> = nodes[0].entries().iter().map(|e| e.term).collect();
    let t2: Vec<Term> = nodes[1].entries().iter().map(|e| e.term).collect();
    assert_eq!(t1, t2);
    assert_eq!(t2, vec![1, 1, 1, 4]);
}

#[test]
fn leader_only_commits_current_term_entries_figure_8() {
    // Leader in term 4 holds an old term-2 entry at index 2, replicated to a
    // quorum. Counting replicas must not commit it until a term-4 entry is.
    let mut l = Node::restore(
        1,
        vec![1, 2, 3],
        cfg(),
        1,
        HardState {
            term: 3,
            voted_for: None,
        },
        None,
        vec![ent(1, 1), ent(2, 2)],
    );
    ticks(&mut l, 10); // candidate, term 4
    let mut out = Output::default();
    l.step(
        2,
        Message::RequestVoteResp {
            term: 4,
            granted: true,
            pre_vote: false,
        },
        &mut out,
    );
    assert!(l.is_leader());
    // Follower 2 acknowledges index 2 only (it has not received the no-op).
    let mut out = Output::default();
    l.step(
        2,
        Message::AppendEntriesResp {
            term: 4,
            success: true,
            match_index: 2,
            reject_index: 0,
            conflict_index: 0,
            conflict_term: None,
            read_seq: 0,
        },
        &mut out,
    );
    assert_eq!(
        l.commit_index(),
        0,
        "old-term entry committed by counting replicas"
    );
    l.step(
        2,
        Message::AppendEntriesResp {
            term: 4,
            success: true,
            match_index: 3,
            reject_index: 0,
            conflict_index: 0,
            conflict_term: None,
            read_seq: 0,
        },
        &mut out,
    );
    assert_eq!(
        l.commit_index(),
        3,
        "committing the no-op commits everything before it"
    );
}

#[test]
fn figure_8_bug_flag_does_commit_old_term() {
    let mut c = cfg();
    c.bugs.commit_old_term = true;
    let mut l = Node::restore(
        1,
        vec![1, 2, 3],
        c,
        1,
        HardState {
            term: 3,
            voted_for: None,
        },
        None,
        vec![ent(1, 1), ent(2, 2)],
    );
    ticks(&mut l, 10);
    let mut out = Output::default();
    l.step(
        2,
        Message::RequestVoteResp {
            term: 4,
            granted: true,
            pre_vote: false,
        },
        &mut out,
    );
    l.step(
        2,
        Message::AppendEntriesResp {
            term: 4,
            success: true,
            match_index: 2,
            reject_index: 0,
            conflict_index: 0,
            conflict_term: None,
            read_seq: 0,
        },
        &mut out,
    );
    assert_eq!(l.commit_index(), 2);
}

#[test]
fn pipelining_respects_window() {
    let mut c = cfg();
    c.max_entries_per_msg = 1;
    c.max_inflight = 2;
    let mut nodes: Vec<Node> = (1..=3).map(|i| node_cfg(i, 3, c.clone())).collect();
    elect(&mut nodes, 1);
    let mut out = Output::default();
    for i in 0..5 {
        nodes[0].propose(vec![i], &mut out).unwrap();
    }
    nodes[0].flush(&mut out);
    // Two one-entry messages per follower, then wait for acks.
    assert_eq!(msgs_to(&out, 2).len(), 2);
    settle(&mut nodes, out.messages);
    assert_eq!(nodes[0].commit_index(), 6);
}

// ----- Persistence -----------------------------------------------------------

#[test]
fn restart_remembers_vote() {
    let mut n = node(1, 3);
    let mut out = Output::default();
    n.step(
        2,
        Message::RequestVote {
            term: 1,
            last_log_index: 0,
            last_log_term: 0,
            pre_vote: false,
            transfer: false,
        },
        &mut out,
    );
    let hs = out
        .persist
        .iter()
        .rev()
        .find_map(|p| {
            if let Persist::HardState(h) = p {
                Some(*h)
            } else {
                None
            }
        })
        .unwrap();
    let mut r = Node::restore(1, vec![1, 2, 3], cfg(), 7, hs, None, vec![]);
    let mut out = Output::default();
    r.step(
        3,
        Message::RequestVote {
            term: 1,
            last_log_index: 0,
            last_log_term: 0,
            pre_vote: false,
            transfer: false,
        },
        &mut out,
    );
    assert!(matches!(
        msgs_to(&out, 3)[0],
        Message::RequestVoteResp { granted: false, .. }
    ));
}

// ----- Extensions --------------------------------------------------------------

#[test]
fn pre_vote_does_not_bump_term() {
    let mut c = cfg();
    c.pre_vote = true;
    let mut n = node_cfg(1, 3, c);
    let out = ticks(&mut n, 10);
    assert_eq!(n.role(), Role::PreCandidate);
    assert_eq!(n.term(), 0);
    assert!(out.persist.is_empty());
    // A partitioned node keeps pre-voting forever without inflating its term.
    ticks(&mut n, 100);
    assert_eq!(n.term(), 0);
}

#[test]
fn check_quorum_leader_steps_down_when_isolated() {
    let mut c = cfg();
    c.check_quorum = true;
    let mut nodes: Vec<Node> = (1..=3).map(|i| node_cfg(i, 3, c.clone())).collect();
    // Let 1 time out first (others are within their boot lease until tick 10).
    let out = ticks(&mut nodes[0], 10);
    for n in nodes.iter_mut().skip(1) {
        ticks(n, 10);
    }
    let _ = out;
    let out = ticks(&mut nodes[0], 10);
    settle(&mut nodes, out.messages);
    let leader = nodes.iter().position(|n| n.is_leader()).expect("a leader");
    // Isolate the leader: tick it with no deliveries.
    ticks(&mut nodes[leader], 25);
    assert!(!nodes[leader].is_leader());
}

#[test]
fn read_index_needs_quorum_ack() {
    let mut nodes: Vec<Node> = (1..=3).map(|i| node(i, 3)).collect();
    elect(&mut nodes, 1);
    let mut out = Output::default();
    nodes[0].read_index(99, &mut out).unwrap();
    assert!(
        out.reads.is_empty(),
        "read served before quorum confirmation"
    );
    // Deliver to node 2 only and route its answer back.
    let to2: Vec<Envelope> = out.messages.into_iter().filter(|e| e.to == 2).collect();
    let mut resp = Output::default();
    for e in to2 {
        nodes[1].step(e.from, e.msg, &mut resp);
    }
    let mut out = Output::default();
    for e in resp.messages {
        nodes[0].step(e.from, e.msg, &mut out);
    }
    assert_eq!(out.reads, vec![ReadState { ctx: 99, index: 1 }]);
}

#[test]
fn read_index_waits_for_noop_commit() {
    let mut n = node(1, 3);
    ticks(&mut n, 10);
    let mut out = Output::default();
    n.step(
        2,
        Message::RequestVoteResp {
            term: 1,
            granted: true,
            pre_vote: false,
        },
        &mut out,
    );
    let mut out = Output::default();
    n.read_index(5, &mut out).unwrap();
    // Not even a confirmation round yet: commit index is not from this term.
    assert!(
        !out.messages
            .iter()
            .any(|e| matches!(e.msg, Message::AppendEntries { read_seq: 1.., .. }))
            || out.reads.is_empty()
    );
    assert!(out.reads.is_empty());
}

#[test]
fn snapshot_installs_on_lagging_follower() {
    let mut nodes: Vec<Node> = (1..=3).map(|i| node(i, 3)).collect();
    elect(&mut nodes, 1);
    // Commit some entries with node 3 cut off.
    let mut out = Output::default();
    for i in 0..10u8 {
        nodes[0].propose(vec![i], &mut out).unwrap();
    }
    nodes[0].flush(&mut out);
    let msgs: Vec<Envelope> = out.messages.into_iter().filter(|e| e.to != 3).collect();
    {
        let (a, b) = nodes.split_at_mut(2);
        let _ = b;
        settle(a, msgs);
    }
    assert_eq!(nodes[0].commit_index(), 11);
    let mut out = Output::default();
    nodes[0].compact(11, b"state".to_vec(), &mut out);
    assert_eq!(
        nodes[0].snapshot_meta(),
        SnapshotMeta { index: 11, term: 1 }
    );
    // Heal: the leader's probes discover node 3 needs a snapshot.
    for _ in 0..4 {
        let out = ticks(&mut nodes[0], 2);
        settle(&mut nodes, out.messages);
    }
    assert_eq!(nodes[2].snapshot_meta().index, 11);
    assert_eq!(nodes[2].commit_index(), 11);
}

#[test]
fn leadership_transfer() {
    let mut nodes: Vec<Node> = (1..=3).map(|i| node(i, 3)).collect();
    elect(&mut nodes, 1);
    let mut out = Output::default();
    assert!(nodes[0].transfer_leadership(3, &mut out));
    assert!(nodes[0].propose(vec![1], &mut Output::default()).is_err());
    settle(&mut nodes, out.messages);
    assert!(nodes[2].is_leader());
    assert!(!nodes[0].is_leader());
}

#[test]
fn higher_term_vote_request_does_not_reset_election_timer() {
    // Found by the simulator under clock drift: a stale node with a fast
    // clock kept resetting everyone's timer and no leader was ever elected.
    let mut n = with_log(1, 3, 1, &[1, 1, 1]);
    ticks(&mut n, 9);
    let mut out = Output::default();
    n.step(
        2,
        Message::RequestVote {
            term: 5,
            last_log_index: 1,
            last_log_term: 1,
            pre_vote: false,
            transfer: false,
        },
        &mut out,
    );
    assert!(matches!(
        msgs_to(&out, 2)[0],
        Message::RequestVoteResp { granted: false, .. }
    ));
    assert_eq!(n.term(), 5);
    ticks(&mut n, 1);
    assert_eq!(
        n.role(),
        Role::Candidate,
        "rejecting a stale candidate must not delay our own election"
    );
}

// ----- Membership changes (single-server, thesis §4.1) ----------------------

fn heartbeat_rounds(nodes: &mut [Node], leader: NodeId, rounds: usize) {
    for _ in 0..rounds {
        let i = nodes.iter().position(|n| n.id() == leader).unwrap();
        let out = ticks(&mut nodes[i], 2);
        settle(nodes, out.messages);
    }
}

#[test]
fn non_voter_never_campaigns() {
    let mut n = Node::new(4, vec![1, 2, 3], cfg(), 1);
    let out = ticks(&mut n, 100);
    assert_eq!(n.role(), Role::Follower);
    assert!(out.messages.is_empty());
}

#[test]
fn add_voter_then_quorum_includes_it() {
    let mut nodes: Vec<Node> = (1..=3).map(|i| node(i, 3)).collect();
    nodes.push(Node::new(4, vec![1, 2, 3], cfg(), 9));
    elect(&mut nodes, 1);
    heartbeat_rounds(&mut nodes, 1, 1); // commit the no-op everywhere
    let mut out = Output::default();
    let idx = nodes[0]
        .propose_conf_change(ConfChange::AddVoter(4), &mut out)
        .unwrap();
    assert_eq!(nodes[0].voters(), &[1, 2, 3, 4]);
    // A second change must wait for the first to commit.
    assert!(
        nodes[0]
            .propose_conf_change(ConfChange::RemoveVoter(2), &mut Output::default())
            .is_err()
    );
    nodes[0].flush(&mut out);
    settle(&mut nodes, out.messages);
    heartbeat_rounds(&mut nodes, 1, 2);
    assert!(nodes[0].commit_index() >= idx);
    assert_eq!(nodes[3].voters(), &[1, 2, 3, 4]);
    assert_eq!(nodes[3].last_index(), nodes[0].last_index());
    // Now 3 of 4 are needed: with 3 and 4 cut off, nothing commits.
    let mut out = Output::default();
    let (i2, _) = nodes[0].propose(b"x".to_vec(), &mut out).unwrap();
    nodes[0].flush(&mut out);
    let to_2: Vec<Envelope> = out.messages.into_iter().filter(|e| e.to == 2).collect();
    let mut resp = Output::default();
    for e in to_2 {
        nodes[1].step(e.from, e.msg, &mut resp);
    }
    for e in resp.messages {
        nodes[0].step(e.from, e.msg, &mut Output::default());
    }
    assert!(nodes[0].commit_index() < i2, "committed with 2 of 4 voters");
}

#[test]
fn conf_change_needs_commit_in_current_term() {
    let mut n = node(1, 3);
    ticks(&mut n, 10);
    let mut out = Output::default();
    n.step(
        2,
        Message::RequestVoteResp {
            term: 1,
            granted: true,
            pre_vote: false,
        },
        &mut out,
    );
    assert!(n.is_leader());
    assert!(
        n.propose_conf_change(ConfChange::AddVoter(4), &mut Output::default())
            .is_err()
    );
}

#[test]
fn leader_removes_itself_and_steps_down() {
    let mut nodes: Vec<Node> = (1..=3).map(|i| node(i, 3)).collect();
    elect(&mut nodes, 1);
    heartbeat_rounds(&mut nodes, 1, 1);
    let mut out = Output::default();
    nodes[0]
        .propose_conf_change(ConfChange::RemoveVoter(1), &mut out)
        .unwrap();
    nodes[0].flush(&mut out);
    settle(&mut nodes, out.messages);
    assert!(!nodes[0].is_leader());
    assert!(!nodes[0].is_voter());
    // The others elect a new leader among themselves.
    let out = ticks(&mut nodes[1], 10);
    settle(&mut nodes, out.messages);
    assert!(nodes[1].is_leader());
    assert_eq!(nodes[1].voters(), &[2, 3]);
    // node 1 never campaigns again
    assert!(
        ticks(&mut nodes[0], 100)
            .messages
            .iter()
            .all(|e| !matches!(e.msg, Message::RequestVote { .. }))
    );
}

#[test]
fn truncated_conf_entry_reverts_configuration() {
    let mut f = with_log(2, 3, 1, &[1]);
    let mut out = Output::default();
    let conf = Entry {
        index: 2,
        term: 1,
        data: vec![],
        conf: Some(vec![1, 2, 3, 4]),
    };
    f.step(
        1,
        Message::AppendEntries {
            term: 1,
            prev_index: 1,
            prev_term: 1,
            entries: vec![conf],
            commit: 1,
            read_seq: 0,
        },
        &mut out,
    );
    assert_eq!(f.voters(), &[1, 2, 3, 4]);
    // A new leader in term 2 overwrites index 2 with a normal entry.
    f.step(
        3,
        Message::AppendEntries {
            term: 2,
            prev_index: 1,
            prev_term: 1,
            entries: vec![ent(2, 2)],
            commit: 1,
            read_seq: 0,
        },
        &mut out,
    );
    assert_eq!(f.voters(), &[1, 2, 3]);
}

#[test]
fn snapshot_carries_configuration() {
    let mut nodes: Vec<Node> = (1..=3).map(|i| node(i, 3)).collect();
    nodes.push(Node::new(4, vec![1, 2, 3], cfg(), 9));
    elect(&mut nodes, 1);
    heartbeat_rounds(&mut nodes, 1, 1);
    let mut out = Output::default();
    nodes[0]
        .propose_conf_change(ConfChange::RemoveVoter(3), &mut out)
        .unwrap();
    nodes[0].flush(&mut out);
    settle(&mut nodes, out.messages);
    let a = nodes[0].applied_index();
    nodes[0].compact(a, b"sm".to_vec(), &mut Output::default());
    // A node restored from that snapshot alone knows the configuration.
    let blob = wrap_snapshot(&[1, 2], b"sm");
    let r = Node::restore(
        5,
        vec![1, 2, 3],
        cfg(),
        3,
        HardState::default(),
        Some((nodes[0].snapshot_meta(), blob)),
        vec![],
    );
    assert_eq!(r.voters(), &[1, 2]);
    assert_eq!(unwrap_snapshot(&nodes[0].snap_data).0, vec![1, 2]);
}

#[test]
fn removed_node_learns_its_removal() {
    // Found running the README's membership example: the leader stopped
    // replicating to node 3 the moment it appended the removal, so node 3
    // never saw it and kept pre-voting forever.
    let mut nodes: Vec<Node> = (1..=3).map(|i| node(i, 3)).collect();
    elect(&mut nodes, 1);
    heartbeat_rounds(&mut nodes, 1, 1);
    let mut out = Output::default();
    nodes[0]
        .propose_conf_change(ConfChange::RemoveVoter(3), &mut out)
        .unwrap();
    nodes[0].flush(&mut out);
    settle(&mut nodes, out.messages);
    heartbeat_rounds(&mut nodes, 1, 2);
    assert_eq!(nodes[2].voters(), &[1, 2]);
    assert!(!nodes[2].is_voter());
    assert!(ticks(&mut nodes[2], 100).messages.is_empty());
}
