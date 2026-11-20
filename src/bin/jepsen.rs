//! Jepsen-style test against a real cluster: concurrent clients record a
//! history while a nemesis kills nodes (SIGKILL) and cuts links through the
//! proxy; the history is then checked for linearizability.
//!
//! mbolo-jepsen --nodes 5 --runs 3 --duration-s 60 --out bench/results/jepsen-5.json

use mbolo::check::{self, HistOp, Verdict};
use mbolo::client::Client;
use mbolo::harness::{Cluster, ClusterSpec};
use mbolo::kv::{Op, OpResult};
use mbolo::raft::ConfChange;
use mbolo::rng::Rng;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Serialize, Default, Clone)]
struct RunReport {
    run: u64,
    seed: u64,
    nodes: u64,
    read_mode: String,
    duration_s: u64,
    ops: usize,
    ok: usize,
    unknown: usize,
    reads: usize,
    writes: usize,
    cas: usize,
    kills: u64,
    leader_kills: u64,
    partitions: u64,
    one_way_cuts: u64,
    conf_changes: u64,
    membership: bool,
    ops_after_heal: usize,
    verdict: String,
    keys_checked: usize,
    check_ms: u128,
    check_steps: u64,
}

struct Args {
    nodes: u64,
    runs: u64,
    duration: u64,
    clients: u64,
    keys: u64,
    read_mode: String,
    out: Option<String>,
    base: u16,
    seed: u64,
    membership: bool,
}

fn parse() -> Args {
    let mut a = Args {
        nodes: 5,
        runs: 1,
        duration: 60,
        clients: 10,
        keys: 10,
        read_mode: "readindex".into(),
        out: None,
        base: 21000,
        seed: 1,
        membership: false,
    };
    let v: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < v.len() {
        let val = v.get(i + 1).cloned().unwrap_or_default();
        if v[i] == "--membership" {
            a.membership = true;
            i += 1;
            continue;
        }
        match v[i].as_str() {
            "--nodes" => a.nodes = val.parse().unwrap(),
            "--runs" => a.runs = val.parse().unwrap(),
            "--duration-s" => a.duration = val.parse().unwrap(),
            "--clients" => a.clients = val.parse().unwrap(),
            "--keys" => a.keys = val.parse().unwrap(),
            "--read-mode" => a.read_mode = val,
            "--out" => a.out = Some(val),
            "--base-port" => a.base = val.parse().unwrap(),
            "--seed" => a.seed = val.parse().unwrap(),
            _ => {
                eprintln!(
                    "usage: mbolo-jepsen [--nodes N] [--runs R] [--duration-s S] [--clients C] [--keys K] [--read-mode M] [--seed X] [--membership] [--out PATH]"
                );
                std::process::exit(2)
            }
        }
        i += 2;
    }
    a
}

async fn run_once(a: &Args, run: u64) -> RunReport {
    let seed = a.seed * 1000 + run;
    let mut rng = Rng::new(seed);
    let dir = std::env::temp_dir().join(format!("mbolo-jepsen-{}-{run}", std::process::id()));
    let mut cluster = Cluster::start(ClusterSpec {
        nodes: a.nodes,
        // Each run gets its own ports: proxy listeners of earlier runs live on.
        base: a.base + run as u16 * 300,
        dir: dir.clone(),
        proxy: true,
        node_args: {
            let mut v = vec![
                "--read-mode".to_string(),
                a.read_mode.clone(),
                "--snapshot-every".into(),
                "2000".into(),
            ];
            if a.membership {
                v.extend(["--voters".to_string(), "1,2,3".to_string()]);
            }
            v
        },
    })
    .await;
    cluster
        .wait_leader(Duration::from_secs(10))
        .await
        .expect("initial leader");
    let addrs = cluster.client_addrs();
    let t0 = Instant::now();
    let history: Arc<Mutex<Vec<HistOp>>> = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for cid in 0..a.clients {
        let (history, stop, addrs) = (history.clone(), stop.clone(), addrs.clone());
        let mut r = rng.fork();
        let keys = a.keys;
        tasks.push(tokio::spawn(async move {
            let mut c = Client::new(addrs, run * 10_000 + cid + 1);
            c.attempt_timeout = Duration::from_millis(500);
            c.op_timeout = Duration::from_secs(3);
            let mut seen: BTreeMap<String, Option<String>> = BTreeMap::new();
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                let key = format!("k{}", r.range(0, keys - 1));
                let x = r.f64();
                let val = format!("c{cid}-{n}");
                let op = if x < 0.45 {
                    Op::Get { key: key.clone() }
                } else if x < 0.75 {
                    Op::Put {
                        key: key.clone(),
                        value: val,
                    }
                } else {
                    Op::Cas {
                        key: key.clone(),
                        from: seen.get(&key).cloned().flatten(),
                        to: val,
                    }
                };
                let call = t0.elapsed().as_micros() as u64;
                let res = c.call(op.clone()).await;
                let ret = t0.elapsed().as_micros() as u64;
                let (ret, result) = match res {
                    Ok(r) => {
                        let s = match (&op, &r) {
                            (_, OpResult::Value(v)) => Some(v.clone()),
                            (Op::Put { value, .. }, _) => Some(Some(value.clone())),
                            (Op::Cas { to, .. }, OpResult::Cas(true)) => Some(Some(to.clone())),
                            _ => None,
                        };
                        if let Some(s) = s {
                            seen.insert(key, s);
                        }
                        (Some(ret), Some(r))
                    }
                    Err(_) => (None, None),
                };
                history.lock().unwrap().push(HistOp {
                    client: cid,
                    op,
                    call,
                    ret,
                    result,
                });
            }
        }));
    }

    // Nemesis: one fault at a time, each held for a while, then repaired.
    let mut rep = RunReport {
        run,
        seed,
        nodes: a.nodes,
        read_mode: a.read_mode.clone(),
        duration_s: a.duration,
        membership: a.membership,
        ..Default::default()
    };
    let fault_until = Duration::from_secs(a.duration.saturating_sub(8));
    let proxy = cluster.proxy.clone().unwrap();
    let mut mc = Client::new(addrs.clone(), u64::MAX - 1);
    tokio::time::sleep(Duration::from_secs(2)).await;
    while t0.elapsed() < fault_until {
        let choice = rng.range(0, if a.membership { 6 } else { 4 });
        let leader = mc.find_leader().await;
        match choice {
            0 | 1 => {
                // kill -9 a random node, or the leader; possibly a second one
                let victim = if choice == 0 {
                    leader.unwrap_or(rng.range(1, a.nodes))
                } else {
                    rng.range(1, a.nodes)
                };
                if choice == 0 && leader.is_some() {
                    rep.leader_kills += 1;
                }
                cluster.kill(victim);
                rep.kills += 1;
                if a.nodes == 5 && rng.chance(0.3) {
                    let v2 = rng.range(1, a.nodes);
                    if cluster.is_up(v2) {
                        cluster.kill(v2);
                        rep.kills += 1;
                    }
                }
            }
            2 => {
                let mut side = BTreeSet::new();
                if rng.chance(0.5) {
                    if let Some(l) = leader {
                        side.insert(l);
                    }
                } else {
                    for i in 1..=a.nodes {
                        if rng.chance(0.5) {
                            side.insert(i);
                        }
                    }
                }
                proxy.partition(a.nodes, &side);
                rep.partitions += 1;
            }
            5 | 6 => {
                // Membership change: add a non-voter or remove a voter (>= 3 stay).
                if let Some(l) = leader {
                    if let Ok(st) = mc.status(l).await {
                        let outside: Vec<u64> =
                            (1..=a.nodes).filter(|i| !st.voters.contains(i)).collect();
                        let change = if (choice == 5 || st.voters.len() <= 3) && !outside.is_empty()
                        {
                            ConfChange::AddVoter(*rng.pick(&outside))
                        } else {
                            ConfChange::RemoveVoter(*rng.pick(&st.voters))
                        };
                        if let Ok(Ok(_)) = mc.conf_change(l, change).await {
                            rep.conf_changes += 1;
                        }
                    }
                }
            }
            _ => {
                // One-way: the leader's outbound (or inbound) traffic is cut.
                if let Some(l) = leader {
                    let inbound = rng.chance(0.5);
                    let links = (1..=a.nodes)
                        .filter(|&i| i != l)
                        .map(|i| if inbound { (i, l) } else { (l, i) })
                        .collect();
                    proxy.set_blocked(links);
                    rep.one_way_cuts += 1;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(rng.range(1500, 4000))).await;
        proxy.heal();
        for i in cluster.down() {
            cluster.restart(i);
        }
        tokio::time::sleep(Duration::from_millis(rng.range(500, 2000))).await;
    }
    proxy.heal();
    for i in cluster.down() {
        cluster.restart(i);
    }
    let healed_at = t0.elapsed().as_micros() as u64;
    let remaining = Duration::from_secs(a.duration).saturating_sub(t0.elapsed());
    tokio::time::sleep(remaining).await;
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        let _ = t.await;
    }
    drop(cluster);
    let _ = std::fs::remove_dir_all(&dir);

    let h = history.lock().unwrap().clone();
    rep.ops = h.len();
    rep.ok = h.iter().filter(|o| o.ret.is_some()).count();
    rep.unknown = rep.ops - rep.ok;
    rep.reads = h.iter().filter(|o| matches!(o.op, Op::Get { .. })).count();
    rep.writes = h.iter().filter(|o| matches!(o.op, Op::Put { .. })).count();
    rep.cas = h.iter().filter(|o| matches!(o.op, Op::Cas { .. })).count();
    rep.ops_after_heal = h
        .iter()
        .filter(|o| o.call > healed_at && o.ret.is_some())
        .count();
    let started = Instant::now();
    let report = check::check(&h, 50_000_000);
    rep.check_ms = started.elapsed().as_millis();
    rep.check_steps = report.keys.iter().map(|k| k.steps).sum();
    rep.keys_checked = report.keys.len();
    rep.verdict = format!("{:?}", report.verdict());
    if report.verdict() == Verdict::Violation {
        let p = std::env::temp_dir().join(format!("mbolo-history-{seed}.json"));
        std::fs::write(&p, serde_json::to_string(&h).unwrap()).unwrap();
        eprintln!("VIOLATION: history saved to {}", p.display());
    }
    rep
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    if std::env::args()
        .nth(1)
        .is_some_and(|a| a == "--version" || a == "-V")
    {
        println!("mbolo-jepsen {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let a = parse();
    let mut reports = Vec::new();
    for run in 0..a.runs {
        let r = run_once(&a, run).await;
        println!(
            "run {run}: {} nodes, {}: {} ops ({} ok, {} unknown), {} kills ({} of the leader), {} partitions, {} one-way cuts, {} conf changes, {} ops ok after heal -> {} (checked in {} ms)",
            r.nodes,
            r.read_mode,
            r.ops,
            r.ok,
            r.unknown,
            r.kills,
            r.leader_kills,
            r.partitions,
            r.one_way_cuts,
            r.conf_changes,
            r.ops_after_heal,
            r.verdict,
            r.check_ms
        );
        reports.push(r);
    }
    if let Some(p) = &a.out {
        std::fs::write(p, serde_json::to_string_pretty(&reports).unwrap()).unwrap();
    }
    if reports.iter().any(|r| r.verdict != "Linearizable") {
        std::process::exit(1);
    }
}
