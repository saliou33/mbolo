//! Simulation runner: `mbolo-sim --seeds 0..1000 --threads 4`,
//! `mbolo-sim --seed 17 --trace` to replay one seed.
use mbolo::raft::Bugs;
use mbolo::server::ReadMode;
use mbolo::sim::{MS, SimConfig, SimResult, run_seed};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

fn usage() -> ! {
    eprintln!(
        "usage: mbolo-sim [--seed N | --seeds A..B] [--threads T] [--trace] [--read-mode log|readindex|lease]
                   [--duration-ms MS] [--drift F] [--no-crashes] [--no-partitions] [--json PATH]
                   [--bug forget-vote|commit-old-term|truncate-on-append|skip-log-check|read-without-quorum|long-lease|fsync-lies|unsafe-conf-change]
                   [--stop-on-failure] [--membership]"
    );
    std::process::exit(2)
}

struct Opts {
    seeds: (u64, u64),
    threads: usize,
    trace: bool,
    read_mode: ReadMode,
    duration: Option<u64>,
    drift: Option<f64>,
    crashes: bool,
    partitions: bool,
    bugs: Bugs,
    fsync_lies: bool,
    json: Option<String>,
    stop: bool,
    membership: bool,
}

fn configure(o: &Opts, seed: u64) -> SimConfig {
    let mut c = SimConfig::new(seed);
    c.trace = o.trace;
    c.read_mode = o.read_mode;
    if let Some(d) = o.duration {
        c.duration = d * MS;
    }
    if let Some(d) = o.drift {
        c.drift = d;
    }
    c.crashes = o.crashes;
    c.partitions = o.partitions;
    c.bugs = o.bugs;
    c.fsync_lies = o.fsync_lies;
    if o.membership {
        c.membership = true;
        c.nodes = 5;
    }
    c
}

#[cfg(unix)]
unsafe extern "C" {
    fn signal(sig: i32, handler: usize) -> usize;
}

fn main() {
    // Default SIGPIPE handling, so `mbolo-sim --trace | head` exits quietly
    // instead of panicking on a closed pipe (13 = SIGPIPE, 0 = SIG_DFL).
    #[cfg(unix)]
    unsafe {
        signal(13, 0);
    }
    if std::env::args()
        .nth(1)
        .is_some_and(|a| a == "--version" || a == "-V")
    {
        println!("mbolo-sim {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let mut o = Opts {
        seeds: (0, 100),
        threads: 4,
        trace: false,
        read_mode: ReadMode::ReadIndex,
        duration: None,
        drift: None,
        crashes: true,
        partitions: true,
        bugs: Bugs::default(),
        fsync_lies: false,
        json: None,
        stop: false,
        membership: false,
    };
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    let val = |i: &mut usize| -> String {
        *i += 1;
        args.get(*i).cloned().unwrap_or_else(|| usage())
    };
    while i < args.len() {
        match args[i].as_str() {
            "--seed" => {
                let s: u64 = val(&mut i).parse().unwrap_or_else(|_| usage());
                o.seeds = (s, s + 1);
            }
            "--seeds" => {
                let v = val(&mut i);
                let (a, b) = v.split_once("..").unwrap_or_else(|| usage());
                o.seeds = (
                    a.parse().unwrap_or_else(|_| usage()),
                    b.parse().unwrap_or_else(|_| usage()),
                );
            }
            "--threads" => o.threads = val(&mut i).parse().unwrap_or_else(|_| usage()),
            "--trace" => o.trace = true,
            "--read-mode" => o.read_mode = val(&mut i).parse().unwrap_or_else(|_| usage()),
            "--duration-ms" => o.duration = Some(val(&mut i).parse().unwrap_or_else(|_| usage())),
            "--drift" => o.drift = Some(val(&mut i).parse().unwrap_or_else(|_| usage())),
            "--no-crashes" => o.crashes = false,
            "--no-partitions" => o.partitions = false,
            "--json" => o.json = Some(val(&mut i)),
            "--stop-on-failure" => o.stop = true,
            "--membership" => o.membership = true,
            "--bug" => match val(&mut i).as_str() {
                "forget-vote" => o.bugs.forget_vote = true,
                "commit-old-term" => o.bugs.commit_old_term = true,
                "truncate-on-append" => o.bugs.truncate_on_append = true,
                "skip-log-check" => o.bugs.skip_log_check = true,
                "read-without-quorum" => o.bugs.read_without_quorum = true,
                "long-lease" => o.bugs.long_lease = true,
                "fsync-lies" => o.fsync_lies = true,
                "unsafe-conf-change" => o.bugs.unsafe_conf_change = true,
                _ => usage(),
            },
            _ => usage(),
        }
        i += 1;
    }
    if o.trace {
        o.threads = 1;
    }
    let started = Instant::now();
    let next = Arc::new(AtomicU64::new(o.seeds.0));
    let results: Arc<Mutex<Vec<SimResult>>> = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let o = Arc::new(o);
    let handles: Vec<_> = (0..o.threads.max(1))
        .map(|_| {
            let (next, results, o, stop) = (next.clone(), results.clone(), o.clone(), stop.clone());
            std::thread::spawn(move || {
                loop {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= o.seeds.1 {
                        break;
                    }
                    let r = run_seed(configure(&o, seed));
                    if let Some(f) = &r.failure {
                        println!(
                            "FAIL seed {seed}: {f}\n  replay: mbolo-sim --seed {seed}{} --trace",
                            replay_flags(&o)
                        );
                        if o.stop {
                            stop.store(true, Ordering::Relaxed);
                        }
                    }
                    results.lock().unwrap().push(r);
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    let mut results = results.lock().unwrap().clone();
    results.sort_by_key(|r| r.seed);
    let elapsed = started.elapsed().as_secs_f64();
    let failed: Vec<u64> = results
        .iter()
        .filter(|r| r.failure.is_some())
        .map(|r| r.seed)
        .collect();
    let sum = |f: fn(&SimResult) -> u64| results.iter().map(f).sum::<u64>();
    println!(
        "seeds: {}  failed: {}  conf changes: {}  wall: {:.1}s  ({:.1} seeds/s)\nsimulated: {} events, {} messages ({} dropped), {} crashes ({} torn), {} partitions, {} elections, {} client ops ok, {} indeterminate",
        results.len(),
        failed.len(),
        sum(|r| r.stats.conf_changes),
        elapsed,
        results.len() as f64 / elapsed,
        sum(|r| r.stats.events),
        sum(|r| r.stats.messages),
        sum(|r| r.stats.dropped),
        sum(|r| r.stats.crashes),
        sum(|r| r.stats.torn_crashes),
        sum(|r| r.stats.partitions),
        sum(|r| r.stats.elections),
        sum(|r| r.stats.ops_ok),
        sum(|r| r.stats.ops_indeterminate),
    );
    if let [r] = results.as_slice() {
        // Same value the web visualizer shows after replaying this seed.
        println!("fingerprint: {:016x}", r.fingerprint);
    }
    if let Some(p) = &o.json {
        let j = serde_json::json!({
            "seeds": [o.seeds.0, o.seeds.1],
            "read_mode": format!("{:?}", o.read_mode),
            "bugs": format!("{:?}", o.bugs),
            "fsync_lies": o.fsync_lies,
            "runs": results.len(),
            "failed_seeds": failed,
            "first_failure": results.iter().find(|r| r.failure.is_some()).map(|r| (r.seed, r.failure.clone())),
            "wall_seconds": elapsed,
            "events": sum(|r| r.stats.events),
            "messages": sum(|r| r.stats.messages),
            "dropped": sum(|r| r.stats.dropped),
            "crashes": sum(|r| r.stats.crashes),
            "torn_crashes": sum(|r| r.stats.torn_crashes),
            "partitions": sum(|r| r.stats.partitions),
            "conf_changes": sum(|r| r.stats.conf_changes),
            "membership": o.membership,
            "elections": sum(|r| r.stats.elections),
            "ops_ok": sum(|r| r.stats.ops_ok),
            "ops_indeterminate": sum(|r| r.stats.ops_indeterminate),
        });
        std::fs::write(p, serde_json::to_string_pretty(&j).unwrap()).unwrap();
    }
    if !failed.is_empty() {
        std::process::exit(1);
    }
}

fn replay_flags(o: &Opts) -> String {
    let mut s = String::new();
    if o.read_mode != ReadMode::ReadIndex {
        s += &format!(" --read-mode {:?}", o.read_mode).to_lowercase();
    }
    if let Some(d) = o.duration {
        s += &format!(" --duration-ms {d}");
    }
    if let Some(d) = o.drift {
        s += &format!(" --drift {d}");
    }
    if !o.crashes {
        s += " --no-crashes";
    }
    if !o.partitions {
        s += " --no-partitions";
    }
    if o.membership {
        s += " --membership";
    }
    let b = o.bugs;
    for (on, name) in [
        (b.forget_vote, "forget-vote"),
        (b.commit_old_term, "commit-old-term"),
        (b.truncate_on_append, "truncate-on-append"),
        (b.skip_log_check, "skip-log-check"),
        (b.read_without_quorum, "read-without-quorum"),
        (b.long_lease, "long-lease"),
        (b.unsafe_conf_change, "unsafe-conf-change"),
        (o.fsync_lies, "fsync-lies"),
    ] {
        if on {
            s += &format!(" --bug {name}");
        }
    }
    s
}
