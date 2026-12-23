import "./styles.css";

// ---- theme: system → light → dark, persisted, applied before paint in <head>
const ICON = {
  system: '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5"><circle cx="8" cy="8" r="6"/><path d="M8 2v12" /><path d="M8 2a6 6 0 0 1 0 12z" fill="currentColor"/></svg>',
  light: '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5"><circle cx="8" cy="8" r="3"/><path d="M8 1v2M8 13v2M1 8h2M13 8h2M3 3l1.4 1.4M11.6 11.6 13 13M3 13l1.4-1.4M11.6 4.4 13 3"/></svg>',
  dark: '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5"><path d="M13.5 9.5A5.5 5.5 0 0 1 6.5 2.5a5.5 5.5 0 1 0 7 7z"/></svg>',
};
type Mode = keyof typeof ICON;
const fr = document.documentElement.lang !== "en";
const LABEL: Record<Mode, string> = fr ? { system: "Thème : système", light: "Thème : clair", dark: "Thème : sombre" } : { system: "Theme: system", light: "Theme: light", dark: "Theme: dark" };
function getMode(): Mode {
  try { const m = localStorage.getItem("mbolo:theme"); return m === "light" || m === "dark" ? m : "system"; } catch { return "system"; }
}
function apply(m: Mode) {
  const root = document.documentElement;
  if (m === "system") root.removeAttribute("data-theme"); else root.setAttribute("data-theme", m);
  const dark = m === "dark" || (m === "system" && matchMedia("(prefers-color-scheme: dark)").matches);
  document.querySelector('meta[name="theme-color"]')?.setAttribute("content", dark ? "#0b0c0e" : "#fafafa");
  const b = document.getElementById("theme-btn");
  if (b) { b.innerHTML = ICON[m]; b.setAttribute("aria-label", LABEL[m].replace(" : ", " : ")); b.title = LABEL[m]; }
}
apply(getMode());
document.getElementById("theme-btn")?.addEventListener("click", () => {
  const order: Mode[] = ["system", "light", "dark"];
  const next = order[(order.indexOf(getMode()) + 1) % 3];
  try { if (next === "system") localStorage.removeItem("mbolo:theme"); else localStorage.setItem("mbolo:theme", next); } catch {}
  apply(next);
});

// ---- copy buttons: <button class="copy" data-copy="text">
const COPIED = fr ? "Copié" : "Copied";
document.querySelectorAll<HTMLButtonElement>("button.copy[data-copy]").forEach((b) => {
  const label = b.querySelector("span");
  const orig = label?.textContent ?? "";
  b.addEventListener("click", async () => {
    const text = b.dataset.copy!;
    try { await navigator.clipboard.writeText(text); } catch {
      const t = document.createElement("textarea"); t.value = text; document.body.append(t); t.select(); document.execCommand("copy"); t.remove();
    }
    b.setAttribute("data-done", "");
    if (label) label.textContent = COPIED;
    setTimeout(() => { b.removeAttribute("data-done"); if (label) label.textContent = orig; }, 1600);
  });
});

// ---- reveal on scroll, once
const rv = document.querySelectorAll(".reveal");
if (rv.length && "IntersectionObserver" in window) {
  const io = new IntersectionObserver((es) => es.forEach((e) => { if (e.isIntersecting) { e.target.classList.add("in"); io.unobserve(e.target); } }), { rootMargin: "0px 0px -8% 0px" });
  rv.forEach((el) => io.observe(el));
} else rv.forEach((el) => el.classList.add("in"));

// ---- visualizers: load the WASM simulator after first paint, when near view
const vizEls = document.querySelectorAll<HTMLElement>("[data-viz]");
if (vizEls.length) {
  const go = (el: HTMLElement) => el.dataset.viz === "story"
    ? import("./story").then((m) => new m.Story(el).init()).catch((err) => console.error(err))
    : import("./viz").then((m) => m.mount(el));
  const idle = (fn: () => void) => ("requestIdleCallback" in window ? (window as any).requestIdleCallback(fn, { timeout: 1500 }) : setTimeout(fn, 300));
  const io = new IntersectionObserver((es) => es.forEach((e) => {
    if (e.isIntersecting) { io.unobserve(e.target); idle(() => go(e.target as HTMLElement)); }
  }), { rootMargin: "200px" });
  addEventListener("load", () => vizEls.forEach((el) => io.observe(el)), { once: true });
}
