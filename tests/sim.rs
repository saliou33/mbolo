//! The simulator as a test suite: determinism, a batch of clean seeds, and a
//! check that a known-bad mutation is caught.
use mbooloo::server::ReadMode;
use mbooloo::sim::{MS, SimConfig, run_seed};

fn cfg(seed: u64) -> SimConfig {
    let mut c = SimConfig::new(seed);
    c.duration = 6_000 * MS;
    c.quiet = 2_500 * MS;
    c
}

#[test]
fn same_seed_same_run() {
    let a = run_seed(cfg(7));
    let b = run_seed(cfg(7));
    assert_eq!(a.fingerprint, b.fingerprint);
    assert_eq!(a.stats.events, b.stats.events);
    assert_ne!(run_seed(cfg(8)).fingerprint, a.fingerprint);
}

#[test]
fn clean_seeds_pass() {
    for seed in 0..12 {
        for mode in [ReadMode::ReadIndex, ReadMode::Lease, ReadMode::Log] {
            let mut c = cfg(seed);
            c.read_mode = mode;
            let r = run_seed(c);
            assert!(r.failure.is_none(), "seed {seed} {mode:?}: {:?}", r.failure);
            assert!(r.stats.ops_ok > 0);
        }
    }
}

#[test]
fn injected_bug_is_caught() {
    let caught = (0..10).any(|seed| {
        let mut c = cfg(seed);
        c.bugs.truncate_on_append = true;
        run_seed(c).failure.is_some()
    });
    assert!(caught);
}
