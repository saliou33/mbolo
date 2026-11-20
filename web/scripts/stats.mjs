// Reads ../bench/results (the raw benchmark and test data) and writes
// src/stats.json: every number the pages quote. Run after new results:
//   node scripts/stats.mjs
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const R = join(here, "..", "..", "bench", "results");
const json = (f) => JSON.parse(readFileSync(join(R, f), "utf8"));
const lines = (f) => readFileSync(join(R, f), "utf8").trim().split("\n").map((l) => JSON.parse(l));
const median = (xs) => { const s = [...xs].sort((a, b) => a - b); const m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };
const files = readdirSync(R);

const sims = files.filter((f) => f.startsWith("sim-")).map(json);
const sum = (xs, k) => xs.reduce((a, x) => a + x[k], 0);
const sim = {
  seeds: sum(sims, "runs"),
  failed: sims.reduce((a, x) => a + x.failed_seeds.length, 0),
  ops: sum(sims, "ops_ok"),
  crashes: sum(sims, "crashes"),
  torn: sum(sims, "torn_crashes"),
  partitions: sum(sims, "partitions"),
};

const jruns = files.filter((f) => f.startsWith("jepsen-")).flatMap(json);
const jepsen = {
  runs: jruns.length,
  ops: sum(jruns, "ops"),
  kills: sum(jruns, "kills"),
  cuts: sum(jruns, "partitions") + sum(jruns, "one_way_cuts"),
  conf: sum(jruns, "conf_changes"),
  anomalies: jruns.filter((r) => r.verdict !== "Linearizable").length,
};

const muts = files.filter((f) => f.startsWith("mutation-")).map(json);
const mutation = { total: muts.length, caught: muts.filter((m) => m.failed_seeds.length > 0).length };

// Medians over the repeated runs, as scripts/render_tables.py does.
const tp = lines("throughput.jsonl");
const pick = (f) => { const rs = tp.filter(f); return { ops: median(rs.map((r) => r.ops_per_s)), p50: median(rs.map((r) => r.p50_ms)), p99: median(rs.map((r) => r.p99_ms)) }; };
const writes = pick((r) => r.workload === "put" && r.nodes === 3 && r.clients === 64 && r.batch === "on" && r.pipeline === "on" && r.fsync === "on");
const reads = Object.fromEntries(["log", "readindex", "lease"].map((m) => [m, pick((r) => r.workload === "get" && r.read_mode === m && r.nodes === 3 && r.clients === 64)]));
const fo = lines("failover.jsonl");
const failover = Object.fromEntries(fo.map((r) => [r.nodes, { p50: r.p50_ms, p99: r.p99_ms, trials: r.trials }]));

const out = { sim, jepsen, mutation, writes, reads, failover, machine: "i7-10510U, 4 cores, WSL2, ext4" };
writeFileSync(join(here, "..", "src", "stats.json"), JSON.stringify(out, null, 2) + "\n");
console.log(JSON.stringify(out));
