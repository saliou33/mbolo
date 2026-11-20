//! Benchmarks against a real local cluster.
//!
//! mbolo-bench throughput --nodes 3 --batch on --pipeline on --clients 64 --seconds 10
//! mbolo-bench failover --nodes 3 --trials 30
//! Results are appended as JSON lines to --out.

use mbolo::client::Client;
use mbolo::harness::{Cluster, ClusterSpec};
use mbolo::kv::Op;
use mbolo::rng::Rng;
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn arg(v: &[String], name: &str, default: &str) -> String {
    v.iter()
        .position(|a| a == name)
        .and_then(|i| v.get(i + 1).cloned())
        .unwrap_or_else(|| default.to_string())
}

fn pct(sorted: &[u64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i] as f64 / 1000.0 // us -> ms
}

fn loadavg() -> f64 {
    std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|s| s.split_whitespace().next()?.parse().ok())
        .unwrap_or(-1.0)
}

fn append(out: &str, mut j: serde_json::Value) {
    use std::io::Write;
    j["loadavg_1m"] = json!(loadavg());
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out)
        .unwrap();
    writeln!(f, "{j}").unwrap();
    println!("{j}");
}

async fn cluster(nodes: u64, base: u16, args: Vec<String>) -> Cluster {
    let dir = std::env::temp_dir().join(format!("mbolo-bench-{}", std::process::id()));
    let c = Cluster::start(ClusterSpec {
        nodes,
        base,
        dir,
        proxy: false,
        node_args: args,
    })
    .await;
    c.wait_leader(Duration::from_secs(10))
        .await
        .expect("leader");
    c
}

async fn throughput(v: &[String]) {
    let nodes: u64 = arg(v, "--nodes", "3").parse().unwrap();
    let batch = arg(v, "--batch", "on");
    let pipeline = arg(v, "--pipeline", "on");
    let clients: u64 = arg(v, "--clients", "64").parse().unwrap();
    let secs: u64 = arg(v, "--seconds", "10").parse().unwrap();
    let workload = arg(v, "--workload", "put");
    let read_mode = arg(v, "--read-mode", "readindex");
    let fsync = arg(v, "--fsync", "on");
    let out = arg(v, "--out", "bench/results/throughput.jsonl");
    let mut node_args = vec![
        "--batch".into(),
        batch.clone(),
        "--pipeline".into(),
        pipeline.clone(),
        "--read-mode".into(),
        read_mode.clone(),
    ];
    if fsync == "off" {
        node_args.push("--unsafe-no-fsync".into());
    }
    let c = cluster(nodes, 23000, node_args).await;
    let addrs = c.client_addrs();
    let lats: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let errors = Arc::new(AtomicU64::new(0));
    let measuring = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for cid in 0..clients {
        let (addrs, lats, errors, measuring, stop, workload) = (
            addrs.clone(),
            lats.clone(),
            errors.clone(),
            measuring.clone(),
            stop.clone(),
            workload.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let mut r = Rng::new(cid);
            let mut cl = Client::new(addrs, cid + 1);
            let mut local = Vec::new();
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                let key = format!("key{}", r.range(0, 9999));
                let op = if workload == "get" {
                    Op::Get { key }
                } else {
                    Op::Put {
                        key,
                        value: format!("{cid}-{n}-0123456789abcdef"),
                    }
                };
                let t = Instant::now();
                let res = cl.call(op).await;
                if measuring.load(Ordering::Relaxed) {
                    match res {
                        Ok(_) => local.push(t.elapsed().as_micros() as u64),
                        Err(_) => {
                            errors.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
            lats.lock().unwrap().extend(local);
        }));
    }
    tokio::time::sleep(Duration::from_secs(2)).await; // warm-up
    measuring.store(true, Ordering::Relaxed);
    let t = Instant::now();
    tokio::time::sleep(Duration::from_secs(secs)).await;
    measuring.store(false, Ordering::Relaxed);
    let elapsed = t.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        let _ = t.await;
    }
    let mut l = lats.lock().unwrap().clone();
    l.sort_unstable();
    append(
        &out,
        json!({
            "bench": "throughput", "nodes": nodes, "batch": batch, "pipeline": pipeline, "fsync": fsync,
            "workload": workload, "read_mode": read_mode, "clients": clients, "seconds": secs,
            "ops": l.len(), "ops_per_s": (l.len() as f64 / elapsed).round(),
            "p50_ms": pct(&l, 0.50), "p99_ms": pct(&l, 0.99), "max_ms": pct(&l, 1.0),
            "errors": errors.load(Ordering::Relaxed),
        }),
    );
}

async fn failover(v: &[String]) {
    let nodes: u64 = arg(v, "--nodes", "3").parse().unwrap();
    let trials: u64 = arg(v, "--trials", "30").parse().unwrap();
    let out = arg(v, "--out", "bench/results/failover.jsonl");
    let mut c = cluster(nodes, 24000, vec![]).await;
    let addrs = c.client_addrs();
    let mut samples = Vec::new();
    let mut probe = Client::new(addrs.clone(), 999_999);
    for trial in 0..trials {
        let Some(leader) = c.wait_leader(Duration::from_secs(10)).await else {
            continue;
        };
        // A writer that keeps trying with short timeouts, so it notices the
        // new leader quickly.
        let mut w = Client::new(addrs.clone(), 1_000 + trial);
        w.attempt_timeout = Duration::from_millis(50);
        w.op_timeout = Duration::from_secs(10);
        w.call(Op::Put {
            key: "warm".into(),
            value: trial.to_string(),
        })
        .await
        .expect("warm-up write");
        let t0 = Instant::now();
        c.kill(leader);
        let mut n = 0;
        loop {
            n += 1;
            if w.call(Op::Put {
                key: "f".into(),
                value: format!("{trial}-{n}"),
            })
            .await
            .is_ok()
            {
                break;
            }
        }
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        samples.push(ms);
        println!("trial {trial}: killed leader {leader}, writes resumed after {ms:.0} ms");
        c.restart(leader);
        // Let it rejoin and catch up before the next trial.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let _ = probe.find_leader().await;
    }
    let mut s = samples.clone();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let q = |p: f64| s[((s.len() as f64 - 1.0) * p).round() as usize];
    append(
        &out,
        json!({
            "bench": "failover", "nodes": nodes, "trials": s.len(),
            "election_timeout_ms": [150, 300], "heartbeat_ms": 30,
            "min_ms": q(0.0), "p50_ms": q(0.5), "p90_ms": q(0.9), "p99_ms": q(0.99), "max_ms": q(1.0),
            "mean_ms": s.iter().sum::<f64>() / s.len() as f64, "samples_ms": samples,
        }),
    );
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    if std::env::args()
        .nth(1)
        .is_some_and(|a| a == "--version" || a == "-V")
    {
        println!("mbolo-bench {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let v: Vec<String> = std::env::args().skip(1).collect();
    match v.first().map(|s| s.as_str()) {
        Some("throughput") => throughput(&v).await,
        Some("failover") => failover(&v).await,
        _ => {
            eprintln!("usage: mbolo-bench throughput|failover [--nodes N] ...");
            std::process::exit(2)
        }
    }
}
