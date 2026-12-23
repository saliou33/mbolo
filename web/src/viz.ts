// The visualizer: Mbolo's deterministic simulator (src/sim.rs, which runs
// the real Raft code in src/raft) compiled to WebAssembly. This file only
// draws what the simulator reports and forwards the visitor's faults.
import wasmUrl from "./wasm/mbolo_viz.wasm?url";

export type Exports = {
  memory: WebAssembly.Memory;
  out_ptr(): number;
  sim_new(slot: number, mode: number, seed: number): number;
  sim_advance(slot: number, ms: number): number;
  sim_crash(slot: number, id: number): void;
  sim_restart(slot: number, id: number): void;
  sim_isolate(slot: number, id: number): void;
  sim_heal(slot: number): void;
  sim_check(slot: number): number;
  sim_finish(slot: number): number;
  in_buf(len: number): number;
  sim_put(slot: number, klen: number): number;
};
type NodeView = {
  id: number; up: boolean; role: string; term: number; leader: number | null;
  commit: number; applied: number; last: number; snapshot: number; voters: number[];
  log: [number, number, string][];
};
type Rec =
  | { t: "m"; from: number; to: number; kind: string; n: number; sent: number; at: number; drop: boolean }
  | { t: "l"; from: number; to: number; at: number }
  | { t: "f"; at: number; what: string }
  | { t: "o"; at: number; node: number; op: string; res: string };
export type Frame = {
  now: number; nodes: NodeView[]; recs: Rec[]; blocked: [number, number][];
  stats: { ops: number; elections: number; crashes: number; partitions: number; messages: number };
  failure: string | null; done: boolean;
};
type Info = { seed: number; nodes: number; duration_ms: number; faults_end_ms: number };

let wasm: Promise<Exports> | null = null;
export function load(): Promise<Exports> {
  if (!wasm) {
    wasm = (async () => {
      const res = fetch(wasmUrl);
      let inst: WebAssembly.Instance;
      try {
        inst = (await WebAssembly.instantiateStreaming(res, {})).instance;
      } catch {
        const buf = await (await fetch(wasmUrl)).arrayBuffer();
        inst = (await WebAssembly.instantiate(buf, {})).instance;
      }
      return inst.exports as unknown as Exports;
    })();
  }
  return wasm;
}
const dec = new TextDecoder();
export function read<T>(e: Exports, n: number): T {
  return JSON.parse(dec.decode(new Uint8Array(e.memory.buffer, e.out_ptr(), n))) as T;
}

const lang = document.documentElement.lang === "en" ? "en" : "fr";
const T = {
  fr: {
    leader: "leader", follower: "suiveur", candidate: "candidat", precandidate: "pré-vote", down: "arrêté",
    term: "mandat", ops: "ops", t: "t",
    stop: (n: number) => `Arrêter N${n}`, restart: (n: number) => `Relancer N${n}`, isolate: (n: number) => `Isoler N${n}`,
    killLeader: "Arrêter le leader", heal: "Réparer le réseau", check: "Vérifier l’historique",
    hintNone: "Cliquez un nœud pour l’arrêter ou l’isoler.", hintSel: (n: number) => `Nœud ${n} sélectionné.`,
    elected: (n: number, t: number) => `N${n} élu leader, mandat ${t}`,
    noLeader: "Pas de leader : élection en cours",
    checking: "Vérification…",
    lin: (n: number) => `Linéarisable : ${fmtInt(n)} opérations vérifiées`,
    notLin: (n: number) => `Violation trouvée sur ${fmtInt(n)} opérations`,
    unknown: "Budget de vérification dépassé",
    pause: "Pause", play: "Lecture",
    start: "Lancer", loading: "Chargement du simulateur…",
    failed: "Le simulateur n’a pas pu se charger dans ce navigateur (WebAssembly requis).",
    noFaults: "Les pannes de cette graine s’afficheront ici.",
    ok: (seed: number, ops: number) => `Graine ${seed} : aucune violation. ${fmtInt(ops)} opérations linéarisables, les répliques convergent.`,
    bad: (seed: number, f: string) => `Graine ${seed} : échec. ${f}`,
    fp: "Empreinte", same: "Même empreinte que",
    faultsEnd: "fin des pannes : le cluster doit se remettre",
    entry: "entrée", committed: "validée", uncommitted: "non validée",
    commit: "c",
  },
  en: {
    leader: "leader", follower: "follower", candidate: "candidate", precandidate: "pre-vote", down: "down",
    term: "term", ops: "ops", t: "t",
    stop: (n: number) => `Stop N${n}`, restart: (n: number) => `Restart N${n}`, isolate: (n: number) => `Isolate N${n}`,
    killLeader: "Stop the leader", heal: "Heal the network", check: "Check the history",
    hintNone: "Click a node to stop or isolate it.", hintSel: (n: number) => `Node ${n} selected.`,
    elected: (n: number, t: number) => `N${n} elected leader, term ${t}`,
    noLeader: "No leader: election under way",
    checking: "Checking…",
    lin: (n: number) => `Linearizable: ${fmtInt(n)} operations checked`,
    notLin: (n: number) => `Violation found in ${fmtInt(n)} operations`,
    unknown: "Check budget exceeded",
    pause: "Pause", play: "Play",
    start: "Start", loading: "Loading the simulator…",
    failed: "The simulator could not load in this browser (WebAssembly required).",
    noFaults: "This seed’s faults will show up here.",
    ok: (seed: number, ops: number) => `Seed ${seed}: no violation. ${fmtInt(ops)} linearizable operations, replicas converge.`,
    bad: (seed: number, f: string) => `Seed ${seed}: failed. ${f}`,
    fp: "Fingerprint", same: "Same fingerprint as",
    faultsEnd: "faults stop: the cluster must recover",
    entry: "entry", committed: "committed", uncommitted: "not committed",
    commit: "c",
  },
}[lang];
const nf = new Intl.NumberFormat(lang === "fr" ? "fr-FR" : "en-GB");
function fmtInt(n: number) { return nf.format(n); }
function fmtSec(ms: number) {
  return new Intl.NumberFormat(lang === "fr" ? "fr-FR" : "en-GB", { minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(ms / 1000) + " s";
}
// Fault notes come from the simulator in English; translate the few shapes it emits.
function faultText(s: string): string {
  if (lang === "en") return s;
  return s
    .replace(/^node (\d+): disk write torn by the crash$/, "N$1 : écriture disque coupée par le crash")
    .replace(/^node (\d+) crashed$/, "N$1 tombe (crash)")
    .replace(/^node (\d+) restarted from its disk$/, "N$1 redémarre depuis son disque")
    .replace(/^node (\d+) cut off from the others$/, "N$1 isolé des autres")
    .replace(/^network healed$/, "réseau réparé")
    .replace(/^network split: \{([^}]*)\} \| the rest$/, "réseau coupé : {$1} | le reste")
    .replace(/^one-way cut: leader (\d+) can send but not hear$/, "coupure à sens unique : le leader N$1 parle mais n’entend plus")
    .replace(/^one-way cut: leader (\d+) can hear but not send$/, "coupure à sens unique : le leader N$1 entend mais ne parle plus")
    .replace(/^leader (\d+) hands leadership to (\d+)$/, "le leader N$1 passe la main à N$2")
    .replace(/^leader (\d+) proposes (.*)$/, "le leader N$1 propose $2")
    .replace(/ :/g, " :");
}
function enText(s: string) {
  return s.replace(/^node (\d+)/, "N$1").replace(/leader (\d+)/g, "leader N$1");
}

const SVGNS = "http://www.w3.org/2000/svg";
const W = 560, H = 330, R = 30;
export function svgEl<K extends keyof SVGElementTagNameMap>(tag: K, attrs: Record<string, string | number> = {}): SVGElementTagNameMap[K] {
  const e = document.createElementNS(SVGNS, tag);
  for (const k in attrs) e.setAttribute(k, String(attrs[k]));
  return e;
}
export function positions(n: number): [number, number][] {
  const cx = W / 2, cy = H / 2 + 6, rx = n === 3 ? 150 : 190, ry = n === 3 ? 108 : 118;
  return Array.from({ length: n }, (_, i) => {
    const a = -Math.PI / 2 + (i * 2 * Math.PI) / n;
    return [cx + rx * Math.cos(a), cy + ry * Math.sin(a)];
  });
}

type Msg = { from: number; to: number; kind: string; n: number; sent: number; at: number; drop: boolean; lostAt?: number; el?: SVGCircleElement };
const RADIUS: Record<string, number> = { heartbeat: 3, append: 5, ack: 3.2, nack: 3.2, vote: 5.5, prevote: 4.5, "vote-yes": 4.5, "vote-no": 4.5, snapshot: 6, "timeout-now": 5 };

const reduce = matchMedia("(prefers-reduced-motion: reduce)").matches;

export class Cluster {
  root: HTMLElement;
  slot: number;
  mode: 0 | 1;
  e!: Exports;
  info!: Info;
  seed: number;
  speed: number;
  playing = false;
  visible = true;
  simMs = 0;
  last = 0;
  raf = 0;
  frame: Frame | null = null;
  msgs: Msg[] = [];
  sel: number | null = null;
  nodeEls = new Map<number, SVGGElement>();
  linkEls = new Map<string, SVGLineElement>();
  pos: [number, number][] = [];
  msgLayer!: SVGGElement;
  rowEls = new Map<number, HTMLElement>();
  rowKeys = new Map<number, string>();
  roleKey = "";
  finished = false;
  onFrame?: (f: Frame) => void;

  constructor(root: HTMLElement, slot: number, mode: 0 | 1, seed: number, speed: number) {
    this.root = root;
    this.slot = slot;
    this.mode = mode;
    this.seed = seed;
    this.speed = speed;
  }

  q<E extends Element = HTMLElement>(s: string) { return this.root.querySelector(s) as E | null; }

  async start(autoplay: boolean) {
    this.e = await load();
    this.reset(this.seed);
    this.wireCommon();
    const io = new IntersectionObserver((es) => { this.visible = es[0].isIntersecting; this.kick(); }, { rootMargin: "100px" });
    io.observe(this.root);
    document.addEventListener("visibilitychange", () => this.kick());
    this.root.setAttribute("data-ready", "");
    this.setPlaying(autoplay && !reduce);
    if (!this.playing) this.draw(0);
  }

  reset(seed: number) {
    this.seed = seed;
    this.info = read<Info>(this.e, this.e.sim_new(this.slot, this.mode, seed));
    this.simMs = 0;
    this.msgs = [];
    this.finished = false;
    this.sel = null;
    this.roleKey = "";
    this.buildStage(this.info.nodes);
    this.frame = read<Frame>(this.e, this.e.sim_advance(this.slot, 0));
    this.ingest(this.frame);
    this.render();
  }

  // ---- DOM -------------------------------------------------------------
  buildStage(n: number) {
    const stage = this.q(".viz-stage")!;
    const svg = svgEl("svg", { class: "ring", viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": lang === "fr" ? `Cluster de ${n} nœuds` : `${n}-node cluster` });
    this.pos = positions(n);
    const links = svgEl("g");
    this.linkEls.clear();
    for (let a = 1; a <= n; a++)
      for (let b = a + 1; b <= n; b++) {
        const [x1, y1] = this.pos[a - 1], [x2, y2] = this.pos[b - 1];
        const l = svgEl("line", { class: "link", x1, y1, x2, y2 });
        links.append(l);
        this.linkEls.set(`${a}-${b}`, l);
      }
    svg.append(links);
    this.msgLayer = svgEl("g");
    svg.append(this.msgLayer);
    this.nodeEls.clear();
    for (let i = 1; i <= n; i++) {
      const [x, y] = this.pos[i - 1];
      const g = svgEl("g", { class: "node", transform: `translate(${x} ${y})`, "data-role": "follower", "data-id": i });
      if (this.mode === 0) { g.setAttribute("tabindex", "0"); g.setAttribute("role", "button"); }
      g.append(svgEl("circle", { class: "halo", r: R + 5 }), svgEl("circle", { class: "body", r: R }));
      const id = svgEl("text", { class: "id", y: 6 });
      id.textContent = `N${i}`;
      const role = svgEl("text", { class: "role", y: R + 18 });
      const term = svgEl("text", { class: "term", y: -R - 9 });
      g.append(id, role, term);
      if (this.mode === 0) {
        const pick = () => { this.sel = this.sel === i ? null : i; this.render(); };
        g.addEventListener("click", pick);
        g.addEventListener("keydown", (ev) => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); pick(); } });
      }
      svg.append(g);
      this.nodeEls.set(i, g);
    }
    stage.replaceChildren(svg);
    const logs = this.q(".logs")!;
    logs.replaceChildren();
    this.rowEls.clear();
    this.rowKeys.clear();
    for (let i = 1; i <= n; i++) {
      const row = document.createElement("div");
      row.className = "log-row";
      row.innerHTML = `<span class="who">N${i}</span><span class="cells"></span><span class="ci"></span>`;
      logs.append(row);
      this.rowEls.set(i, row);
    }
  }

  wireCommon() {
    this.root.querySelectorAll<HTMLButtonElement>(".seg button[data-speed]").forEach((b) => {
      b.addEventListener("click", () => {
        this.speed = Number(b.dataset.speed);
        this.root.querySelectorAll<HTMLButtonElement>(".seg button[data-speed]").forEach((o) => o.setAttribute("aria-pressed", String(o === b)));
      });
    });
    this.q<HTMLButtonElement>("[data-act=playpause]")?.addEventListener("click", () => this.setPlaying(!this.playing));
  }

  setPlaying(p: boolean) {
    this.playing = p && !this.finished;
    const b = this.q<HTMLButtonElement>("[data-act=playpause]");
    if (b) {
      b.textContent = this.playing ? T.pause : T.play;
      b.setAttribute("aria-pressed", String(this.playing));
    }
    if (this.playing) this.root.setAttribute("data-live", "");
    else this.root.removeAttribute("data-live");
    this.kick();
  }

  kick() {
    const run = this.playing && this.visible && !document.hidden;
    if (run && !this.raf) {
      this.last = performance.now();
      this.raf = requestAnimationFrame((t) => this.tick(t));
    } else if (!run && this.raf) {
      cancelAnimationFrame(this.raf);
      this.raf = 0;
    }
  }

  tick(now: number) {
    this.raf = 0;
    const dt = Math.min(now - this.last, 100);
    this.last = now;
    this.step(dt * this.speed);
    this.kick();
  }

  step(simDelta: number) {
    let target = this.simMs + simDelta;
    if (this.mode === 1) target = Math.min(target, this.info.duration_ms);
    this.simMs = target;
    const f = read<Frame>(this.e, this.e.sim_advance(this.slot, target));
    this.frame = f;
    this.ingest(f);
    this.render();
    this.draw(now());
    this.onFrame?.(f);
    if (this.mode === 1 && (f.done || f.failure || this.simMs >= this.info.duration_ms)) this.finish();
  }

  ingest(f: Frame) {
    for (const r of f.recs) {
      if (r.t === "m") {
        if (this.msgs.length < 400) this.msgs.push({ ...r, sent: r.sent / 1000, at: r.at / 1000 });
      } else if (r.t === "l") {
        const at = r.at / 1000;
        const m = this.msgs.find((x) => x.from === r.from && x.to === r.to && !x.lostAt && Math.abs(x.at - at) < 0.002);
        if (m) m.lostAt = at;
      } else if (r.t === "f") {
        this.onFault(r.at / 1000, r.what);
      } else if (r.t === "o") {
        this.onOp(r);
      }
    }
    // Elections, from the node views.
    const ldr = f.nodes.filter((n) => n.role === "leader").sort((a, b) => b.term - a.term)[0];
    const key = ldr ? `${ldr.id}@${ldr.term}` : "none";
    if (key !== this.roleKey) {
      const was = this.roleKey;
      this.roleKey = key;
      if (ldr) this.onFeed(f.now, T.elected(ldr.id, ldr.term), true);
      else if (was) this.onFeed(f.now, T.noLeader, false);
    }
  }

  onFault(_at: number, _what: string) {}
  onOp(_r: Extract<Rec, { t: "o" }>) {}
  onFeed(at: number, text: string, _important: boolean) {
    const feed = this.q(".feed");
    if (feed) feed.innerHTML = `<time>${fmtSec(at)}</time><span>${text}</span>`;
  }

  render() {
    const f = this.frame;
    if (!f) return;
    for (const nv of f.nodes) {
      const g = this.nodeEls.get(nv.id);
      if (!g) continue;
      g.setAttribute("data-role", nv.up ? nv.role : "down");
      if (this.sel === nv.id) g.setAttribute("data-sel", "");
      else g.removeAttribute("data-sel");
      const role = g.querySelector(".role")!, term = g.querySelector(".term")!;
      const rl = nv.up ? (T as Record<string, unknown>)[nv.role] as string : T.down;
      if (role.textContent !== rl) role.textContent = rl;
      const tt = `${T.term} ${nv.term}`;
      if (term.textContent !== tt) term.textContent = tt;
      g.setAttribute("aria-label", `N${nv.id}, ${rl}, ${tt}`);
      // log row
      const k = `${nv.up}|${nv.commit}|${nv.log.map((e) => e[0] + ":" + e[1]).join(",")}`;
      if (this.rowKeys.get(nv.id) !== k) {
        this.rowKeys.set(nv.id, k);
        const row = this.rowEls.get(nv.id)!;
        if (nv.up) row.removeAttribute("data-down");
        else row.setAttribute("data-down", "");
        const cells = row.querySelector(".cells")!;
        cells.innerHTML = nv.log
          .map(([i, t, label]) => {
            const unc = nv.up && i > nv.commit;
            const cls = "cell" + (unc ? " unc" : "") + (label === "no-op" ? " noop" : "");
            const tip = `${T.entry} ${i}, ${T.term} ${t}: ${label} (${unc ? T.uncommitted : T.committed})`;
            return `<span class="${cls}" style="--tc:var(--t${t % 6})" title="${tip.replace(/"/g, "&quot;")}">${i > 999 ? String(i).slice(-3) : i}</span>`;
          })
          .join("");
        row.querySelector(".ci")!.textContent = nv.up ? `${T.commit} ${nv.commit}` : "";
      }
    }
    const cut = new Set(f.blocked.map(([a, b]) => (a < b ? `${a}-${b}` : `${b}-${a}`)));
    for (const [k, l] of this.linkEls) l.setAttribute("class", cut.has(k) ? "link cut" : "link");
    const clock = this.q(".viz-clock");
    if (clock) clock.textContent = `${T.t} = ${fmtSec(f.now)} · ${fmtInt(f.stats.ops)} ${T.ops}`;
    this.renderControls();
  }

  renderControls() {}

  // Messages travel at their simulated speed, but never faster than ~140 ms
  // of screen time, so they stay visible at high playback speeds.
  draw(_t: number) {
    const minVis = 140 * this.speed;
    const now = this.simMs;
    const keep: Msg[] = [];
    for (const m of this.msgs) {
      const dur = Math.max(m.at - m.sent, minVis);
      const endAt = m.drop ? m.sent + dur * 0.5 : m.lostAt !== undefined ? m.sent + dur : m.sent + dur;
      const linger = m.drop || m.lostAt !== undefined ? 180 * this.speed : 0;
      if (now > endAt + linger) {
        m.el?.remove();
        continue;
      }
      if (now < m.sent) { keep.push(m); continue; }
      const p = Math.min((now - m.sent) / dur, m.drop ? 0.5 : 1);
      const [x1, y1] = this.pos[m.from - 1] ?? [0, 0], [x2, y2] = this.pos[m.to - 1] ?? [0, 0];
      const dx = x2 - x1, dy = y2 - y1, len = Math.hypot(dx, dy) || 1;
      const ux = dx / len, uy = dy / len;
      const sx = x1 + ux * R, sy = y1 + uy * R, ex = x2 - ux * R, ey = y2 - uy * R;
      // offset to the right of travel so request and reply don't overlap
      const ox = -uy * 4, oy = ux * 4;
      const x = sx + (ex - sx) * p + ox, y = sy + (ey - sy) * p + oy;
      if (!m.el) {
        m.el = svgEl("circle", { r: RADIUS[m.kind] ?? 3.5, class: `msg ${m.kind}` });
        this.msgLayer.append(m.el);
      }
      if ((m.drop && p >= 0.5) || (m.lostAt !== undefined && p >= 1)) m.el.setAttribute("class", "msg lost");
      m.el.setAttribute("cx", x.toFixed(1));
      m.el.setAttribute("cy", y.toFixed(1));
      keep.push(m);
    }
    this.msgs = keep;
  }

  finish() {}
}
function now() { return performance.now(); }

// ---- the hero playground --------------------------------------------------
export class Playground extends Cluster {
  constructor(root: HTMLElement) {
    super(root, 0, 0, 7, 0.02);
  }
  async init() {
    await this.start(true);
    // At this speed the first election is a long wait on an idle screen: skip it.
    while (this.leaderId() == null && this.simMs < 2000) this.step(5);
    const act = (a: string, fn: () => void) => this.q<HTMLButtonElement>(`[data-act=${a}]`)?.addEventListener("click", () => { fn(); this.refresh(); });
    act("stop", () => {
      const id = this.target();
      if (id == null) return;
      const nv = this.frame?.nodes.find((n) => n.id === id);
      if (nv?.up) this.e.sim_crash(0, id);
      else this.e.sim_restart(0, id);
    });
    act("isolate", () => { if (this.sel != null) this.e.sim_isolate(0, this.sel); });
    act("heal", () => this.e.sim_heal(0));
    this.q<HTMLButtonElement>("[data-act=check]")?.addEventListener("click", () => {
      const out = this.q(".viz-check")!;
      out.removeAttribute("data-ok");
      out.removeAttribute("data-bad");
      out.textContent = T.checking;
      setTimeout(() => {
        const r = read<{ verdict: string; ops: number }>(this.e, this.e.sim_check(0));
        if (r.verdict === "Linearizable") { out.textContent = T.lin(r.ops); out.setAttribute("data-ok", ""); }
        else if (r.verdict === "Violation") { out.textContent = T.notLin(r.ops); out.setAttribute("data-bad", ""); }
        else out.textContent = T.unknown;
      }, 30);
    });
    this.onFault = (at, what) => this.onFeed(at, faultText(lang === "en" ? enText(what) : what), true);
    this.renderControls();
  }
  // Apply a fault right away so the still-paused frame shows it too.
  refresh() { this.step(0); }
  leaderId() {
    return this.frame?.nodes.filter((n) => n.role === "leader" && n.up).sort((a, b) => b.term - a.term)[0]?.id ?? null;
  }
  target() { return this.sel ?? this.leaderId(); }
  renderControls() {
    const f = this.frame;
    if (!f) return;
    const stop = this.q<HTMLButtonElement>("[data-act=stop]"), iso = this.q<HTMLButtonElement>("[data-act=isolate]"), heal = this.q<HTMLButtonElement>("[data-act=heal]"), hint = this.q(".hint");
    if (!stop || !iso || !heal || !hint) return;
    const t = this.target();
    const nv = f.nodes.find((n) => n.id === t);
    const sl = this.sel == null ? T.killLeader : nv?.up ? T.stop(this.sel) : T.restart(this.sel);
    if (stop.textContent !== sl) stop.textContent = sl;
    stop.disabled = t == null;
    iso.hidden = this.sel == null;
    if (this.sel != null) iso.textContent = T.isolate(this.sel);
    heal.disabled = f.blocked.length === 0;
    const h = this.sel == null ? T.hintNone : T.hintSel(this.sel);
    if (hint.textContent !== h) hint.textContent = h;
  }
}

// ---- the seed replay ----------------------------------------------------
export class Replay extends Cluster {
  constructor(root: HTMLElement, seed: number) {
    super(root, 1, 1, seed, 0.25);
  }
  async init() {
    this.onFault = (at, what) => this.addFault(at, faultText(lang === "en" ? enText(what) : what));
    this.onFeed = () => {};
    await this.start(false);
    this.prepare();
    const form = this.q<HTMLFormElement>("form.seed-form") ?? document.querySelector<HTMLFormElement>("#seed-form");
    const input = document.querySelector<HTMLInputElement>("#seed-input");
    form?.addEventListener("submit", (ev) => {
      ev.preventDefault();
      const s = Math.max(0, Math.min(1_000_000_000, Math.floor(Number(input?.value) || 0)));
      if (input) input.value = String(s);
      this.reset(s);
      this.prepare();
      this.setPlaying(true);
    });
    this.q<HTMLButtonElement>("[data-act=end]")?.addEventListener("click", () => {
      if (this.finished) return;
      this.msgs.forEach((m) => m.el?.remove());
      this.msgs = [];
      this.step(this.info.duration_ms - this.simMs);
    });
  }
  prepare() {
    const list = this.q(".faults")!;
    list.innerHTML = `<li class="empty">${T.noFaults}</li>`;
    const v = this.q(".verdict")!;
    v.hidden = true;
    const quiet = this.q<HTMLElement>(".progress .quiet");
    if (quiet) quiet.style.width = `${(100 * (this.info.duration_ms - this.info.faults_end_ms)) / this.info.duration_ms}%`;
    this.bar(0);
    this.onFrame = (f) => this.bar(f.now);
    this.addedEnd = false;
    this.root.querySelectorAll("[data-seed]").forEach((el) => (el.textContent = String(this.seed)));
  }
  addedEnd = false;
  bar(t: number) {
    const b = this.q<HTMLElement>(".progress .bar");
    if (b) b.style.width = `${Math.min(100, (100 * t) / this.info.duration_ms)}%`;
    if (!this.addedEnd && t >= this.info.faults_end_ms) {
      this.addedEnd = true;
      this.addFault(this.info.faults_end_ms, T.faultsEnd);
    }
  }
  addFault(at: number, text: string) {
    const list = this.q(".faults")!;
    list.querySelector(".empty")?.remove();
    const li = document.createElement("li");
    li.dataset.at = String(at);
    li.innerHTML = `<time>${fmtSec(at)}</time><span></span>`;
    li.querySelector("span")!.textContent = text;
    // keep time order (the "faults stop" marker can arrive after later events when skipping)
    const after = [...list.children].find((c) => Number((c as HTMLElement).dataset.at) > at);
    list.insertBefore(li, after ?? null);
    list.scrollTop = list.scrollHeight;
  }
  finish() {
    if (this.finished) return;
    this.finished = true;
    this.setPlaying(false);
    const r = read<{ seed: number; failure: string | null; fingerprint: string; stats: { ops_ok: number } }>(this.e, this.e.sim_finish(1));
    const v = this.q(".verdict")!;
    v.hidden = false;
    v.classList.toggle("bad", !!r.failure);
    v.innerHTML = `<div><strong></strong></div><div class="muted">${T.fp} <code>${r.fingerprint}</code> · ${T.same} <code>mbolo-sim --seed ${r.seed}</code></div>`;
    v.querySelector("strong")!.textContent = r.failure ? T.bad(r.seed, r.failure) : T.ok(r.seed, r.stats.ops_ok);
    const b = this.q<HTMLButtonElement>("[data-act=playpause]");
    if (b) b.disabled = true;
  }
  setPlaying(p: boolean) {
    super.setPlaying(p);
    const b = this.q<HTMLButtonElement>("[data-act=playpause]");
    if (b) b.disabled = this.finished;
  }
}

export async function mount(el: HTMLElement) {
  const kind = el.dataset.viz;
  try {
    if (kind === "play") await new Playground(el).init();
    else await new Replay(el, Number(el.dataset.seed) || 18).init();
  } catch (err) {
    console.error(err);
    const s = el.querySelector(".viz-stage");
    if (s) s.insertAdjacentHTML("afterbegin", `<p class="viz-error">${T.failed}</p>`);
  }
}
