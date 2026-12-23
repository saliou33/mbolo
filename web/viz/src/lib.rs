//! Mbolo's simulator in the browser. The page drives the same `Sim` (and so
//! the same Raft code) that the 30,000-seed sweeps run: it advances simulated
//! time frame by frame, reads node state and recorded messages, and injects
//! the faults the visitor clicks.
//!
//! Plain C ABI, no wasm-bindgen: numbers in, JSON out through a buffer the
//! page reads with `out_ptr()` / the returned length.

use mbolo::server::ReadMode;
use mbolo::sim::{MS, Sim, SimConfig};
use serde_json::json;
use std::cell::RefCell;

thread_local! {
    // Two independent clusters: slot 0 (the playground), slot 1 (seed replay).
    static SIM: RefCell<[Option<Sim>; 2]> = const { RefCell::new([None, None]) };
    static IN: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static OUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static FINAL: RefCell<[Option<String>; 2]> = const { RefCell::new([None, None]) };
}

fn emit(v: serde_json::Value) -> u32 {
    let s = v.to_string().into_bytes();
    let n = s.len() as u32;
    OUT.with(|o| *o.borrow_mut() = s);
    n
}

#[unsafe(no_mangle)]
pub extern "C" fn out_ptr() -> *const u8 {
    OUT.with(|o| o.borrow().as_ptr())
}

/// The interactive cluster: 5 nodes, a light steady load from two clients,
/// no random faults (the visitor makes them), latency 4-12 ms so messages
/// are visible in slow motion.
fn playground(seed: u64) -> SimConfig {
    let mut c = SimConfig::new(seed);
    c.nodes = 5;
    c.nemesis = false;
    c.crashes = false;
    c.partitions = false;
    c.drop = 0.0;
    c.dup = 0.0;
    c.slow = 0.0;
    c.latency = (4 * MS, 12 * MS);
    c.split_votes = false;
    c.clients = 2;
    c.keys = 3;
    c.duration = 6 * 3600 * 1000 * MS;
    c.quiet = 0;
    c.read_mode = ReadMode::ReadIndex;
    c.snapshot_every = 60;
    c.record = true;
    c
}

/// The step-by-step demo at the top of the home page: 3 nodes, one client
/// that writes only when the page says so, no random faults.
fn story(seed: u64) -> SimConfig {
    let mut c = playground(seed);
    c.nodes = 3;
    c.clients = 1;
    c.manual_clients = true;
    c.snapshot_every = 10_000;
    c
}

/// mode 0: playground; mode 1: replay test seed `seed` exactly as
/// `mbolo-sim --seed N` runs it (random faults included); mode 2: story.
#[unsafe(no_mangle)]
pub extern "C" fn sim_new(slot: usize, mode: u32, seed: f64) -> u32 {
    let slot = slot.min(1);
    let seed = seed as u64;
    let cfg = match mode {
        0 => playground(seed),
        2 => story(seed),
        _ => {
            let mut c = SimConfig::new(seed);
            c.record = true;
            c
        }
    };
    let info = json!({
        "seed": seed,
        "nodes": cfg.nodes,
        "duration_ms": if mode != 1 { 0 } else { cfg.duration / MS },
        "faults_end_ms": if mode != 1 { 0 } else { (cfg.duration - cfg.quiet) / MS },
        "latency_ms": [cfg.latency.0 as f64 / MS as f64, cfg.latency.1 as f64 / MS as f64],
        "drop": cfg.drop,
    });
    SIM.with(|s| s.borrow_mut()[slot] = Some(Sim::new(cfg)));
    FINAL.with(|f| f.borrow_mut()[slot] = None);
    emit(info)
}

/// Advance to `until_ms` of simulated time and return everything the page
/// draws: node views, new records, cut links, counters.
#[unsafe(no_mangle)]
pub extern "C" fn sim_advance(slot: usize, until_ms: f64) -> u32 {
    SIM.with(|s| {
        let mut g = s.borrow_mut();
        let Some(sim) = g[slot.min(1)].as_mut() else {
            return emit(json!(null));
        };
        let until = (until_ms * MS as f64) as u64;
        sim.advance(until);
        let recs = sim.take_records();
        let st = sim.stats().clone();
        let v = json!({
            "now": sim.now() as f64 / MS as f64,
            "nodes": sim.view(8),
            "recs": recs,
            "blocked": sim.blocked(),
            "stats": {
                "events": st.events, "messages": st.messages, "dropped": st.dropped,
                "crashes": st.crashes, "partitions": st.partitions, "elections": st.elections,
                "ops": st.ops_ok,
            },
            "failure": sim.failure(),
            "done": sim.done(),
        });
        emit(v)
    })
}

fn with_sim(slot: usize, f: impl FnOnce(&mut Sim)) {
    SIM.with(|s| {
        if let Some(sim) = s.borrow_mut()[slot.min(1)].as_mut() {
            f(sim)
        }
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn sim_crash(slot: usize, id: u32) {
    with_sim(slot, |s| s.crash_node(id as u64, false))
}

#[unsafe(no_mangle)]
pub extern "C" fn sim_restart(slot: usize, id: u32) {
    with_sim(slot, |s| s.restart_node(id as u64))
}

#[unsafe(no_mangle)]
pub extern "C" fn sim_isolate(slot: usize, id: u32) {
    with_sim(slot, |s| s.isolate(id as u64))
}

#[unsafe(no_mangle)]
pub extern "C" fn sim_heal(slot: usize) {
    with_sim(slot, |s| s.heal())
}

/// A buffer of `len` bytes for the page to write text into.
#[unsafe(no_mangle)]
pub extern "C" fn in_buf(len: usize) -> *mut u8 {
    IN.with(|b| {
        let mut b = b.borrow_mut();
        b.clear();
        b.resize(len, 0);
        b.as_mut_ptr()
    })
}

/// The client writes a key: `in_buf` holds the key (`klen` bytes), then the
/// value. Returns 1 when the write was sent.
#[unsafe(no_mangle)]
pub extern "C" fn sim_put(slot: usize, klen: usize) -> u32 {
    let text = IN.with(|b| b.borrow().clone());
    let (k, v) = text.split_at(klen.min(text.len()));
    let (k, v) = (String::from_utf8_lossy(k), String::from_utf8_lossy(v));
    let mut sent = false;
    with_sim(slot, |s| {
        sent = s.client_put(k.into_owned(), v.into_owned())
    });
    sent as u32
}

/// Linearizability check of every client operation so far.
#[unsafe(no_mangle)]
pub extern "C" fn sim_check(slot: usize) -> u32 {
    SIM.with(|s| {
        let g = s.borrow();
        let Some(sim) = g[slot.min(1)].as_ref() else {
            return emit(json!(null));
        };
        let (v, n) = sim.check_history();
        emit(json!({ "verdict": format!("{v:?}"), "ops": n }))
    })
}

/// Replay mode: once the run reached its end, run the end-of-run checks
/// (linearizability, convergence, liveness) and return the seed's result.
#[unsafe(no_mangle)]
pub extern "C" fn sim_finish(slot: usize) -> u32 {
    let slot = slot.min(1);
    if let Some(f) = FINAL.with(|f| f.borrow()[slot].clone()) {
        let n = f.len() as u32;
        OUT.with(|o| *o.borrow_mut() = f.into_bytes());
        return n;
    }
    let Some(sim) = SIM.with(|s| s.borrow_mut()[slot].take()) else {
        return emit(json!(null));
    };
    let r = sim.finish();
    let v = json!({
        "seed": r.seed, "failure": r.failure, "fingerprint": format!("{:016x}", r.fingerprint),
        "stats": r.stats,
    })
    .to_string();
    FINAL.with(|f| f.borrow_mut()[slot] = Some(v.clone()));
    let n = v.len() as u32;
    OUT.with(|o| *o.borrow_mut() = v.into_bytes());
    n
}
