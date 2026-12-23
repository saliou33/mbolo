# Mbolo web: design

**Direction.** A CLI-product page in the Bun / TigerBeetle / Atuin family: split
hero (headline, install command with copy, live product on the right), then
quick start as real terminal transcripts, proof numbers, benchmarks, honest
limits, downloads. Identity = one signal yellow for "the leader" and the
primary action, dark terminals in both themes, and a live Raft cluster as the
hero visual (the real simulator in WASM, not an animation).

**References** (screens in the 20 Nov 2026 session scratchpad):
- bun.sh: hero composition (headline + install block + OS line, product card right), install block with copy.
- tigerbeetle.com: one saturated yellow on near-black, confident type.
- atuin.sh: terminal-window blocks for install and demos.
- turso.tech: code panel weight and borders in dark.
- jepsen.io / foundationdb.org: tone for testing claims (numbers, no hype).

**Palette** (tokens at the top of src/styles.css)
- light: bg `#fafafa`, surface `#fff`, ink `#0c0d0f`, muted `#5d636c`, line `#e3e5e9`
- dark: bg `#0b0c0e`, surface `#131519`, ink `#eceef1`, muted `#9aa1ab`, line `#23262c`
- brand yellow `#ffd43b` (leader node, primary buttons, prompt `$`), text form `#8a6a00` light / yellow dark
- terminal `#0e1013` / `#07080a` in both themes; semantic ok `#188a4a`, down `#d23a3a`
- Raft terms cycle through `--t0..--t5` (violet, teal, orange, blue, pink, green): data colours only.

**Type.** Instrument Sans Variable (display 620, -0.04em; body 400 17px/1.55),
JetBrains Mono Variable for commands, logs, numbers in the visualizer.
Scale: 76/46/28/21/17/15/13.

**Layout.** 1240 max width, 24/16 px gutters, sections 128/80 px, radius 12
(16 for cards), one border language (1px `--line`), no shadows except the
visualizer card.

**First screen.** It has to answer "what is this?" before anything else: a
server you install, what it is for, data in memory and on disk, Raft written
here, the page is only a simulation, what it is not.

**Motion.** Reveal on scroll once (12px, 500ms ease-out). The home demo
(`src/story.ts`) is 8 captioned steps of about 7 s: caption first, then the
messages (about 2 s each), then a hold on the result. It plays once, with Pause,
Back and Next. Reduced motion: no playback, each press shows the step's result.
The lesson's playground starts at x0.02.

**Distinctive element.** The visualizer: `src/story.ts` (home demo) and
`src/viz.ts` (lesson playground, seed replay) drive `web/viz` (the
`mbolo` crate's `Sim` compiled to wasm32, 128 KB gzip, lazy after load + idle).
Still frame = static SVG ring rendered by gen-pages.

**Copy rules.** Headline <= 8 words, paragraphs <= 60. Every number comes from
`src/stats.json` (scripts/stats.mjs <- bench/results) or `src/release.json`;
the quick start transcript is recorded by scripts/quickstart.sh. Banned:
"blazing fast", "production-ready", invented users or logos.
