// The step-by-step demo at the top of the home page: 3 nodes, one write, a
// crash, a recovery. The nodes run the real Raft code in Mbolo's simulator
// (mode 2 of web/viz); this file decides when the client writes and which node
// stops, waits for the cluster to react, and slows simulated time down so each
// message can be followed. The run is deterministic: going back a step replays
// the same run up to that point.
import { load, read, svgEl, type Exports, type Frame } from "./viz";

const SEED = 87; // N1 leads first, N3 takes over
const QUANTUM = 0.25; // ms of simulated time between two looks at the cluster
// Simulated ms per ms on screen.
const SLOW = 0.005; // a message that matters is travelling: 10 ms takes 2 s
const BEAT = 0.012; // only heartbeats
const WAIT = 0.08; // nothing on the network
const LEAD = 1500; // read the caption before anything moves
const HOLD = 2800; // look at the result
const MIN_STEP = 7000;

const fr = document.documentElement.lang !== "en";
const KEY = fr ? "ville" : "city";
const T = fr
  ? {
      role: { leader: "leader", follower: "suiveur", candidate: "candidat", precandidate: "candidat", down: "en panne" } as Record<string, string>,
      empty: "vide", client: "client", pause: "Pause", play: "Lecture", again: "Rejouer", of: (a: number, b: number) => `Étape ${a} sur ${b}`,
      label: "Trois nœuds et un client", failed: "La démo n’a pas pu se charger : ce navigateur ne gère pas WebAssembly.",
    }
  : {
      role: { leader: "leader", follower: "follower", candidate: "candidate", precandidate: "candidate", down: "down" } as Record<string, string>,
      empty: "empty", client: "client", pause: "Pause", play: "Play", again: "Replay", of: (a: number, b: number) => `Step ${a} of ${b}`,
      label: "Three nodes and a client", failed: "The demo could not load: this browser does not support WebAssembly.",
    };

type Step = {
  title: string; text: string;
  act?: (s: Story) => void;
  /** The step is over when this holds. */
  end: (f: Frame, s: Story) => boolean;
  /** Skipped off screen after the hold: the empty entry a new leader commits. */
  settle?: (f: Frame) => boolean;
  rate?: number;
  beat?: number;
};
const up = (f: Frame) => f.nodes.filter((n) => n.up);
const leads = (f: Frame, id: number) => f.nodes[id - 1].role === "leader";
const STEPS: Step[] = [
  {
    title: fr ? "Un vote choisit le leader" : "A vote picks the leader",
    text: fr ? "N1 demande leur voix aux deux autres. Ils disent oui, N1 devient leader." : "N1 asks the other two for their vote. They say yes, so N1 leads.",
    end: (f) => leads(f, 1),
    settle: (f) => f.nodes.every((n) => n.commit >= 1),
  },
  {
    title: fr ? "Un client écrit une valeur" : "A client writes a value",
    text: fr ? "Il envoie ville = Dakar au leader. Toutes les écritures passent par lui." : "It sends city = Dakar to the leader. Every write goes through it.",
    act: (s) => s.put("Dakar"),
    end: (f) => f.nodes[0].last === 2,
  },
  {
    title: fr ? "Le leader copie la valeur" : "The leader copies the value",
    text: fr ? "Il l’écrit sur son disque, puis l’envoie à N2 et N3, qui font pareil." : "It writes it to its disk, then sends it to N2 and N3, which do the same.",
    end: (f) => f.nodes.every((n) => n.last === 2),
  },
  {
    title: fr ? "L’écriture est validée" : "The write is confirmed",
    text: fr ? "Au moins deux nœuds sur trois ont la valeur sur disque. Le leader répond OK au client." : "At least two of three nodes have it on disk. The leader answers OK to the client.",
    end: (f, s) => s.answered && f.nodes.every((n) => n.commit === 2),
  },
  {
    title: fr ? "Le leader tombe en panne" : "The leader goes down",
    text: fr ? "N2 et N3 n’ont plus de nouvelles de N1. Sans leader, personne ne peut écrire." : "N2 and N3 stop hearing from N1. With no leader, nobody can write.",
    act: (s) => s.e.sim_crash(0, 1),
    end: (f) => f.nodes.some((n) => n.role === "candidate"),
  },
  {
    title: fr ? "N3 prend le relais" : "N3 takes over",
    text: fr ? "N2 vote pour N3. Deux voix sur trois, ça suffit. Dakar n’est pas perdu." : "N2 votes for N3. Two votes out of three are enough. Dakar is not lost.",
    end: (f) => leads(f, 3),
    settle: (f) => up(f).every((n) => n.commit >= 3),
  },
  {
    title: fr ? "On peut écrire à nouveau" : "Writes work again",
    text: fr ? "Le client envoie ville = Thiès à N3. N2 la copie, et c’est validé sans N1." : "The client sends city = Thiès to N3. N2 copies it: confirmed without N1.",
    act: (s) => s.put("Thiès"),
    end: (f, s) => s.answered && up(f).every((n) => n.commit === 4),
    rate: 0.007,
  },
  {
    title: fr ? "N1 redémarre et rattrape son retard" : "N1 restarts and catches up",
    text: fr ? "Il retrouve Dakar sur son disque, puis N3 lui envoie Thiès." : "It finds Dakar on its disk, then N3 sends it Thiès.",
    act: (s) => s.e.sim_restart(0, 1),
    end: (f) => f.nodes.every((n) => n.commit >= 4),
    beat: SLOW, // here heartbeats are how N3 finds out what N1 misses
  },
];

// Same geometry as the still picture in scripts/gen-pages.mjs.
const W = 360, H = 340, R = 30;
const POS: [number, number][] = [[46, 92], [206, 92], [290, 240], [106, 240]]; // client, N1, N2, N3

type Dot = { from: number; to: number; kind: string; sent: number; at: number; beat: boolean; lost?: boolean; el?: SVGCircleElement };
type Phase = "lead" | "run" | "hold" | "done";

export class Story {
  e!: Exports;
  frame!: Frame;
  t = 0; // simulated ms
  answered = false;
  private i = 0;
  private phase: Phase = "lead";
  private inPhase = 0; // ms on screen
  private inStep = 0;
  private auto = false; // goes on to the next step by itself
  private moving = false;
  private visible = false;
  private raf = 0;
  private last = 0;
  private dots: Dot[] = [];
  private appended = new Set<string>();
  private nodeEls: SVGGElement[] = [];
  private layer!: SVGGElement;
  private reduce = matchMedia("(prefers-reduced-motion: reduce)").matches;

  constructor(private root: HTMLElement) {}
  private q<E extends Element = HTMLElement>(s: string) { return this.root.querySelector(s) as E; }

  async init() {
    try { this.e = await load(); } catch (err) {
      this.q(".story-text p").textContent = T.failed;
      throw err;
    }
    this.build();
    this.q("[data-act=playpause]").addEventListener("click", () => {
      if (this.i === STEPS.length - 1 && this.phase === "done") { this.go(0); this.auto = this.moving = true; }
      else if (this.moving) this.auto = this.moving = false;
      else {
        this.auto = this.moving = true;
        if (this.phase === "done") this.go(this.i + 1);
      }
      this.sync();
    });
    this.q("[data-act=next]").addEventListener("click", () => this.jump(this.i + 1));
    this.q("[data-act=prev]").addEventListener("click", () => this.jump(this.i - 1));
    this.go(0);
    if (this.reduce) { this.q("[data-act=playpause]").hidden = true; this.finishStep(); }
    else this.auto = this.moving = true;
    new IntersectionObserver((es) => { this.visible = es[es.length - 1].isIntersecting; this.kick(); }, { threshold: 0.35 }).observe(this.root);
    document.addEventListener("visibilitychange", () => this.kick());
    this.root.setAttribute("data-ready", "");
    this.sync();
  }

  put(value: string) {
    const enc = new TextEncoder(), k = enc.encode(KEY), v = enc.encode(value);
    const p = this.e.in_buf(k.length + v.length);
    const buf = new Uint8Array(this.e.memory.buffer, p, k.length + v.length);
    buf.set(k); buf.set(v, k.length);
    this.answered = false;
    this.e.sim_put(0, k.length);
  }

  // ---- steps -------------------------------------------------------------
  /** Play one step chosen by the visitor, then wait. */
  private jump(i: number) {
    this.go(i);
    this.auto = false;
    this.moving = !this.reduce;
    if (this.reduce) this.finishStep();
    this.sync();
  }

  /** Put the cluster at the start of step `i`. */
  private go(i: number) {
    if (i === this.i + 1 && this.frame) { this.complete(); }
    else {
      this.e.sim_new(0, 2, SEED);
      this.t = 0;
      this.answered = false;
      this.appended.clear();
      this.dots.forEach((d) => d.el?.remove());
      this.dots = [];
      this.advance(0);
      this.phase = "lead";
      for (this.i = 0; this.i < i; this.i++) { this.phase = "lead"; this.complete(); }
    }
    this.i = i;
    this.phase = "lead";
    this.inPhase = this.inStep = this.carry = 0;
    this.render();
    this.draw();
  }

  /** Run what is left of the current step at once, including what it skips. */
  private complete() {
    const s = STEPS[this.i];
    if (this.phase === "lead") s.act?.(this);
    if (this.phase === "lead" || this.phase === "run") this.until(s.end);
    if (s.settle) this.until(s.settle);
  }
  private until(ok: Step["end"]) {
    const limit = this.t + 3000;
    do this.advance(QUANTUM); while (!ok(this.frame, this) && this.t < limit);
  }
  private finishStep() {
    const s = STEPS[this.i];
    s.act?.(this);
    this.until(s.end);
    this.dots.forEach((d) => d.el?.remove());
    this.dots = [];
    this.phase = "done";
    this.render();
  }

  private advance(ms: number) {
    this.t += ms;
    const f = (this.frame = read<Frame>(this.e, this.e.sim_advance(0, this.t)));
    for (const r of f.recs) {
      if (r.t === "m") {
        // An ack is worth watching when it answers a copy, not a heartbeat.
        if (r.kind === "append") this.appended.add(`${r.to}@${r.at}`);
        const beat = r.kind === "heartbeat" || (r.kind === "ack" && !this.appended.has(`${r.from}@${r.sent}`));
        this.dots.push({ from: r.from, to: r.to, kind: r.kind, sent: r.sent / 1000, at: r.at / 1000, beat });
      } else if (r.t === "l") {
        const d = this.dots.find((x) => x.from === r.from && x.to === r.to && Math.abs(x.at - r.at / 1000) < 0.002);
        if (d) d.lost = true;
      } else if (r.t === "o") this.answered = true;
    }
  }

  // ---- time ----------------------------------------------------------------
  private kick() {
    const run = this.moving && this.visible && !document.hidden;
    if (run && !this.raf) {
      this.last = performance.now();
      this.raf = requestAnimationFrame((t) => this.tick(t));
    } else if (!run && this.raf) {
      cancelAnimationFrame(this.raf);
      this.raf = 0;
    }
  }
  private carry = 0;
  private tick(now: number) {
    this.raf = 0;
    const dt = Math.max(0, Math.min(now - this.last, 100));
    this.last = now;
    this.inPhase += dt;
    this.inStep += dt;
    const s = STEPS[this.i];
    if (this.phase === "lead" && this.inPhase >= LEAD) {
      s.act?.(this);
      this.to("run");
      this.carry = 0;
    } else if (this.phase === "run") {
      const live = this.dots.filter((d) => this.t < d.at);
      const rate = live.some((d) => !d.beat) ? s.rate ?? SLOW : live.length ? s.beat ?? BEAT : WAIT;
      this.carry += dt * rate;
      while (this.carry >= QUANTUM) {
        this.carry -= QUANTUM;
        this.advance(QUANTUM);
        if (s.end(this.frame, this)) { this.carry = 0; this.to("hold"); break; }
      }
      this.render();
      this.draw();
    } else if (this.phase === "hold" && this.inPhase >= HOLD && (!this.auto || this.inStep >= MIN_STEP)) {
      if (this.auto && this.i < STEPS.length - 1) this.go(this.i + 1);
      else { this.to("done"); this.auto = this.moving = false; }
      this.sync();
    }
    this.kick();
  }
  private to(p: Phase) { this.phase = p; this.inPhase = 0; }

  // ---- picture -------------------------------------------------------------
  private build() {
    const svg = svgEl("svg", { class: "ring story", viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": T.label });
    for (const [a, b] of [[1, 2], [2, 3], [1, 3]]) svg.append(svgEl("line", { class: "link", x1: POS[a][0], y1: POS[a][1], x2: POS[b][0], y2: POS[b][1] }));
    this.layer = svgEl("g");
    svg.append(this.layer);
    const c = svgEl("g", { class: "client", transform: `translate(${POS[0][0]} ${POS[0][1]})` });
    const ct = svgEl("text", { y: 5 });
    ct.textContent = T.client;
    c.append(svgEl("rect", { x: -32, y: -18, width: 64, height: 36, rx: 8 }), ct);
    svg.append(c);
    // N1 wears its labels on top, so messages leave it in the open.
    this.nodeEls = [1, 2, 3].map((i) => {
      const g = svgEl("g", { class: "node", transform: `translate(${POS[i][0]} ${POS[i][1]})` });
      const id = svgEl("text", { class: "id", y: 6 });
      id.textContent = `N${i}`;
      const chip = svgEl("g", { class: "chip", transform: `translate(0 ${i === 1 ? -R - 46 : R + 40})` });
      chip.append(svgEl("rect", { x: -64, y: -14, width: 128, height: 28, rx: 7 }), svgEl("text", { y: 5 }));
      g.append(svgEl("circle", { class: "body", r: R }), id, svgEl("text", { class: "role", y: i === 1 ? -R - 12 : R + 19 }), chip);
      svg.append(g);
      return g;
    });
    this.q(".viz-stage").replaceChildren(svg);
  }

  private render() {
    this.frame.nodes.forEach((n, k) => {
      const g = this.nodeEls[k];
      g.setAttribute("data-role", n.up ? n.role : "down");
      const put = (sel: string, s: string) => { const e = g.querySelector(sel)!; if (e.textContent !== s) e.textContent = s; };
      put(".role", T.role[n.up ? n.role : "down"]);
      const e = n.log.filter((x) => x[2].startsWith("put ")).pop();
      const chip = g.querySelector(".chip")!;
      if (!e) { chip.setAttribute("data-state", "empty"); put(".chip text", T.empty); return; }
      // A stopped node keeps showing what its disk holds.
      if (n.up) chip.setAttribute("data-state", e[0] <= n.commit ? "ok" : "wait");
      put(".chip text", e[2].slice(4).replace("=", " = "));
    });
  }

  private draw() {
    const keep: Dot[] = [];
    // Between two looks at the cluster, dots keep gliding.
    const now = this.t + this.carry;
    for (const d of this.dots) {
      if (now >= d.at + (d.lost ? 2 : 0)) { d.el?.remove(); continue; }
      keep.push(d);
      const p = Math.max(0, Math.min((now - d.sent) / (d.at - d.sent), 1));
      const [x1, y1] = POS[d.from], [x2, y2] = POS[d.to];
      const len = Math.hypot(x2 - x1, y2 - y1), ux = (x2 - x1) / len, uy = (y2 - y1) / len;
      const a = R + 4, b = len - R - 4, at = a + (b - a) * p;
      if (!d.el) {
        d.el = svgEl("circle", { r: d.beat ? 3 : 7 });
        this.layer.append(d.el);
      }
      const kind = d.kind === "client-req" ? "append" : d.kind === "client-resp" ? "ack" : d.kind;
      d.el.setAttribute("class", `msg ${d.lost && p >= 1 ? "lost" : d.beat ? "heartbeat" : kind}`);
      d.el.setAttribute("cx", (x1 + ux * at - uy * 5).toFixed(1));
      d.el.setAttribute("cy", (y1 + uy * at + ux * 5).toFixed(1));
    }
    this.dots = keep;
  }

  /** Caption, buttons and progress. */
  private sync() {
    const s = STEPS[this.i], n = STEPS.length;
    const h = this.q(".story-text h2");
    if (h.textContent !== s.title) { h.textContent = s.title; this.q(".story-text p").textContent = s.text; }
    // Announce the steps the visitor asks for, not the ones that go by.
    this.q(".story-text").setAttribute("aria-live", this.auto ? "off" : "polite");
    this.q(".viz-clock").textContent = T.of(this.i + 1, n);
    this.q(".story-bar").replaceChildren(...STEPS.map((_, k) => { const i = document.createElement("i"); if (k <= this.i) i.className = "on"; return i; }));
    const end = this.i === n - 1 && this.phase === "done";
    this.q("[data-act=playpause]").textContent = this.moving ? T.pause : end ? T.again : T.play;
    this.q<HTMLButtonElement>("[data-act=prev]").disabled = this.i === 0;
    this.q<HTMLButtonElement>("[data-act=next]").disabled = this.i === n - 1;
    this.root.toggleAttribute("data-live", this.moving);
    this.kick();
  }
}
