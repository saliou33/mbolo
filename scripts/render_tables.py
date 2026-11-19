#!/usr/bin/env python3
"""Render bench/results/* as Markdown tables (stdout). Usage: scripts/render_tables.py"""
import glob
import json
import os
import statistics as st

R = os.path.join(os.path.dirname(__file__), "..", "bench", "results")


def load(name):
    p = os.path.join(R, name)
    return json.load(open(p)) if os.path.exists(p) else None


def lines(name):
    p = os.path.join(R, name)
    return [json.loads(l) for l in open(p)] if os.path.exists(p) else []


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "|".join("---" for _ in head) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def fmt(n):
    return f"{n:,.0f}"


def sim():
    rows = []
    for f, label in [
        ("sim-readindex.json", "ReadIndex reads"),
        ("sim-lease.json", "lease reads"),
        ("sim-log.json", "reads through the log"),
        ("sim-readindex-drift-0.3.json", "ReadIndex, clock drift +-30%"),
        ("sim-lease-drift-0.3.json", "lease, clock drift +-30%"),
        ("sim-readindex-drift-0.5.json", "ReadIndex, clock drift +-50%"),
        ("sim-lease-drift-0.5.json", "lease, clock drift +-50%"),
        ("sim-membership.json", "membership changes (5 slots, voters added/removed)"),
        ("sim-membership-lease-drift-0.3.json", "membership + lease + drift +-30%"),
    ]:
        d = load(f)
        if not d:
            continue
        rows.append([label, fmt(d["runs"]), len(d["failed_seeds"]), fmt(d["events"]), fmt(d["messages"]),
                     fmt(d["dropped"]), fmt(d["crashes"]), fmt(d["torn_crashes"]), fmt(d["partitions"]),
                     fmt(d["elections"]), fmt(d["ops_ok"]), f"{d['runs'] / d['wall_seconds']:.0f}"])
    return table(["config", "seeds", "failed", "events", "messages", "dropped", "crashes", "torn writes",
                  "partitions", "elections", "client ops checked", "seeds/s (4 threads)"], rows)


CAUGHT = {
    "truncate-on-append": "truncate the log on every AppendEntries, even when entries match",
    "skip-log-check": "grant votes without the up-to-date log check",
    "read-without-quorum": "serve ReadIndex without the quorum heartbeat",
    "fsync-lies": "disk loses the last batch it reported as synced",
    "forget-vote": "persist the term but not the vote",
    "commit-old-term": "commit earlier-term entries by counting replicas (figure 8)",
    "long-lease": "leader lease 8x the election timeout",
    "unsafe-conf-change": "allow overlapping config changes, and before the leader commits in its term",
}


def mutations():
    rows = []
    for b, what in CAUGHT.items():
        d = load(f"mutation-{b}.json")
        if not d:
            continue
        ff = d["first_failure"]
        first = f"seed {ff[0]}: {ff[1].split(': ', 1)[1].split(':')[0].split(' on keys')[0]}" if ff else "not caught"
        rows.append([f"`{b}`", what, fmt(d["runs"]), len(d["failed_seeds"]), first])
    return table(["mutation", "what it breaks", "seeds run", "seeds failing", "first failure (invariant)"], rows)


def jepsen():
    rows = []
    for f in sorted(glob.glob(os.path.join(R, "jepsen-*.json"))):
        for r in json.load(open(f)):
            rows.append([r["nodes"], r["read_mode"], r["run"], r["duration_s"], fmt(r["ops"]), fmt(r["unknown"]),
                         r["kills"], r["leader_kills"], r["partitions"], r["one_way_cuts"], r.get("conf_changes", 0),
                         fmt(r["ops_after_heal"]), r["verdict"], r["check_ms"]])
    return table(["nodes", "reads", "run", "seconds", "ops", "unknown outcome", "kill -9", "of leader",
                  "partitions", "one-way cuts", "membership changes", "ops ok after heal", "verdict", "check ms"], rows)


def med(rs, k):
    return st.median(r[k] for r in rs)


def grouped(pred, key):
    groups = {}
    for r in lines("throughput.jsonl"):
        if pred(r):
            groups.setdefault(key(r), []).append(r)
    return groups


def throughput():
    g = grouped(lambda r: r["workload"] == "put" and r["fsync"] == "on" and r["clients"] in (4, 64),
                lambda r: (r["nodes"], r["batch"], r["pipeline"], r["clients"]))
    rows = []
    for (n, b, p, c), rs in sorted(g.items(), key=lambda kv: (kv[0][0], kv[0][3], kv[0][1] != "on", kv[0][2] != "on")):
        rows.append([n, c, b, p, fmt(med(rs, "ops_per_s")), f"{med(rs, 'p50_ms'):.1f}", f"{med(rs, 'p99_ms'):.1f}",
                     sum(r["errors"] for r in rs), len(rs), f"{med(rs, 'loadavg_1m'):.1f}"])
    return table(["nodes", "clients", "batching", "pipelining", "puts/s", "p50 ms", "p99 ms", "client timeouts",
                  "runs", "load avg"], rows)


def latency():
    g = grouped(lambda r: r["workload"] == "put" and r["nodes"] == 3 and r["batch"] == "on" and r["pipeline"] == "on",
                lambda r: (r["fsync"], r["clients"]))
    rows = []
    for (f, c), rs in sorted(g.items(), key=lambda kv: (kv[0][0] != "on", kv[0][1])):
        rows.append([f, c, fmt(med(rs, "ops_per_s")), f"{med(rs, 'p50_ms'):.1f}", f"{med(rs, 'p99_ms'):.1f}", len(rs)])
    return table(["fsync", "clients", "puts/s", "p50 ms", "p99 ms", "runs"], rows)


def reads():
    g = grouped(lambda r: r["workload"] == "get", lambda r: r["read_mode"])
    rows = []
    for m in ("log", "readindex", "lease"):
        rs = g.get(m)
        if rs:
            rows.append([m, fmt(med(rs, "ops_per_s")), f"{med(rs, 'p50_ms'):.1f}", f"{med(rs, 'p99_ms'):.1f}", len(rs)])
    return table(["read path", "gets/s", "p50 ms", "p99 ms", "runs"], rows)


def failover():
    rows = []
    for r in lines("failover.jsonl"):
        rows.append([r["nodes"], r["trials"], f"{r['min_ms']:.0f}", f"{r['p50_ms']:.0f}", f"{r['p90_ms']:.0f}",
                     f"{r['p99_ms']:.0f}", f"{r['max_ms']:.0f}", f"{r['mean_ms']:.0f}"])
    return table(["nodes", "trials", "min ms", "p50 ms", "p90 ms", "p99 ms", "max ms", "mean ms"], rows)


def render():
    parts = []
    for title, fn in [("Simulation", sim), ("Mutation testing", mutations), ("Jepsen-style runs", jepsen),
                      ("Write throughput (median of runs)", throughput), ("Latency vs load, fsync cost", latency),
                      ("Read paths (3 nodes, 64 clients)", reads), ("Leader failover (kill -9 to first acknowledged write)", failover)]:
        parts.append(f"### {title}\n\n{fn()}\n")
    return "\n".join(parts)


if __name__ == "__main__":
    import sys
    out = render()
    if "--readme" in sys.argv:
        p = os.path.join(os.path.dirname(__file__), "..", "README.md")
        s = open(p).read()
        a = s.index("<!-- TABLES START")
        a = s.index("\n", a) + 1
        b = s.index("<!-- TABLES END -->")
        open(p, "w").write(s[:a] + out.rstrip() + "\n" + s[b:])
    else:
        print(out)
