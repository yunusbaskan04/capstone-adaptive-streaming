"""Interactive timeline of one run, built from runs/<run_id>/events.jsonl.

    python scripts/make_timeline.py --run check_medium_forced_s901
    -> results/timelines/<run_id>.html  (self-contained, open in any browser)

Lanes: replay progress, Kafka backlog, Spark micro-batches, trigger, policy
decisions and restarts. Drag the scrubber or press Play to replay the run.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

TEMPLATE = r"""<!doctype html><html lang="tr"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Run timeline</title>
<style>
:root{--bg:#f7f8fa;--fg:#1c2230;--dim:#667085;--line:#d0d5dd;--panel:#fff;--replay:#0e9384;--kafka:#7a5af8;--spark:#dc6803;--policy:#16a34a;--restart:#d92d20;--check:#2e90fa}
@media (prefers-color-scheme:dark){:root{--bg:#0f1b2d;--fg:#e8eef5;--dim:#98a2b3;--line:#2b3a52;--panel:#152338;--replay:#3fb8af;--kafka:#a48afb;--spark:#f2b33d;--policy:#4ade80;--restart:#f97066;--check:#53b1fd}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.45 system-ui,Segoe UI,sans-serif}
header{padding:16px 20px 8px}h1{font-size:20px;margin:0 0 4px}.sum{color:var(--dim);font-size:13px}
.wrap{display:grid;grid-template-columns:minmax(0,1fr) 380px;gap:14px;padding:8px 20px 20px}
@media (max-width:900px){.wrap{grid-template-columns:1fr}}
.card{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:12px}
svg{width:100%;display:block}.lane{font-size:11px;fill:var(--dim)}
.ctrl{display:flex;gap:10px;align-items:center;margin:10px 0 0;flex-wrap:wrap}
button{background:var(--fg);color:var(--bg);border:0;border-radius:8px;padding:6px 14px;font-weight:600;cursor:pointer}
input[type=range]{flex:1;min-width:160px}#tlabel{font-variant-numeric:tabular-nums;min-width:90px}
.vals{display:grid;grid-template-columns:auto 1fr;gap:2px 10px;font-size:13px;margin-bottom:10px}.vals b{font-weight:600}
#log{max-height:520px;overflow:auto;font:12px/1.4 ui-monospace,Consolas,monospace}
.ev{padding:3px 6px;border-radius:6px;cursor:pointer;opacity:.45}.ev.past{opacity:1}.ev.now{background:color-mix(in srgb,var(--fg) 10%,transparent)}
.tag{font-weight:700}.legend{display:flex;gap:14px;flex-wrap:wrap;font-size:12px;color:var(--dim);margin-top:6px}
.legend i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:4px;vertical-align:-1px}
</style></head><body>
<header><h1 id="title"></h1><div class="sum" id="sum"></div></header>
<div class="wrap"><div class="card"><svg id="chart" viewBox="0 0 1000 560" preserveAspectRatio="none"></svg>
<div class="ctrl"><button id="play">â–¶ Oynat</button><select id="speed"><option value="1">1Ã—</option><option value="5" selected>5Ã—</option><option value="20">20Ã—</option></select>
<input id="scrub" type="range" min="0" max="1000" value="0"><span id="tlabel"></span></div>
<div class="legend"><span><i style="background:var(--replay)"></i>replay gÃ¶nderimi</span><span><i style="background:var(--kafka)"></i>Kafka backlog</span><span><i style="background:var(--spark)"></i>Spark micro-batch (yÃ¼kseklik = kayÄ±t sayÄ±sÄ±)</span><span><i style="background:var(--policy)"></i>trigger</span><span><i style="background:var(--restart)"></i>restart â†’ recovery</span></div></div>
<div class="card"><div class="vals" id="vals"></div><div id="log"></div></div></div>
<script>
const E = __EVENTS__, RUN = __RUN__;
const css = n => getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const T = Math.max(1, ...E.map(e => e.t)), W = 1000, X0 = 90, X1 = 990, x = t => X0 + (X1 - X0) * t / T;
const lanes = [["Replay", 20, 70], ["Kafka backlog", 110, 110], ["Spark batches", 245, 110], ["Trigger (s)", 380, 70], ["Policy / restart", 475, 60]];
const S = E.filter(e => e.event === "sample"), B = E.filter(e => e.event === "batch" && e.rows > 0);
const R = E.filter(e => e.event === "replay_progress" || e.event === "replay_start" || e.event === "replay_done");
const N = RUN.n_records || Math.max(1, ...E.filter(e => e.sent).map(e => e.sent));
document.getElementById("title").textContent = RUN.run_id || "run";
document.getElementById("sum").textContent = RUN.p95_ms ? `p95 ${Math.round(RUN.p95_ms).toLocaleString("tr")} ms Â· CPU ${RUN.cpu_per_m.toFixed(1)} CPU-s/1M Â· restart ${RUN.restarts} Â· kayÄ±p ${RUN.missing} Â· tekrar ${RUN.duplicates}` : "";
let g = "";
const ns = "http://www.w3.org/2000/svg";
lanes.forEach(([n, y, h]) => { g += `<text class="lane" x="4" y="${y + 14}">${n}</text><line x1="${X0}" x2="${X1}" y1="${y + h}" y2="${y + h}" stroke="${css("--line")}"/>`; });
// replay: cumulative sent
const rp = [[0, 0]]; R.forEach(e => rp.push([e.t, e.event === "replay_done" ? N : (e.sent || 0)]));
g += `<polyline fill="none" stroke="${css("--replay")}" stroke-width="2" points="${rp.map(([t, v]) => `${x(t)},${90 - 70 * v / N}`).join(" ")}"/>`;
// backlog area
const bmax = Math.max(1, ...S.map(s => s.backlog));
g += `<polygon fill="${css("--kafka")}" fill-opacity=".35" stroke="${css("--kafka")}" points="${x(0)},220 ${S.map(s => `${x(s.t)},${220 - 110 * s.backlog / bmax}`).join(" ")} ${x(S.length ? S[S.length - 1].t : 0)},220"/>`;
g += `<text class="lane" x="${X0 + 4}" y="124">max ${bmax.toLocaleString("tr")}</text>`;
// batches
const rmax = Math.max(1, ...B.map(b => b.rows));
B.forEach(b => { const w = Math.max(2, x(b.dur_s || 0.2) - X0), h = Math.max(3, 110 * b.rows / rmax);
  g += `<rect x="${x(b.t) - w}" y="${355 - h}" width="${w}" height="${h}" rx="2" fill="${css("--spark")}"><title>batch ${b.batch_id}: ${b.rows} kayÄ±t, ${(b.dur_s || 0).toFixed(2)} sn, p95 ${b.p95_ms} ms</title></rect>`; });
// trigger step line
const tr = []; let last = null; E.forEach(e => { if (e.trigger_s != null && e.trigger_s !== last) { if (last != null) tr.push([e.t, last]); tr.push([e.t, e.trigger_s]); last = e.trigger_s; } });
if (last != null) tr.push([T, last]);
g += `<polyline fill="none" stroke="${css("--policy")}" stroke-width="2.5" points="${tr.map(([t, v]) => `${x(t)},${450 - 60 * v / 10}`).join(" ")}"/>`;
[2, 5, 10].forEach(v => g += `<text class="lane" x="${X1 - 18}" y="${452 - 60 * v / 10}">${v}</text>`);
// policy switches + restart bands
E.filter(e => e.event === "decision" && e.switched).forEach(e => g += `<circle cx="${x(e.t)}" cy="495" r="5" fill="${css("--policy")}"><title>${e.msg}</title></circle>`);
let stop = null; E.forEach(e => { if (e.event === "stop") stop = e; if (e.event === "recovered" && stop) { g += `<rect x="${x(stop.t)}" y="505" width="${Math.max(2, x(e.t) - x(stop.t))}" height="22" rx="3" fill="${css("--restart")}" fill-opacity=".6"><title>restart ${stop.from_s}sâ†’${stop.to_s}s, recovery ${e.recovery_s?.toFixed(2)} sn</title></rect>`; stop = null; } });
// axis
for (let i = 0; i <= 10; i++) { const t = T * i / 10; g += `<text class="lane" x="${x(t) - 10}" y="552">${t.toFixed(0)}s</text>`; }
g += `<line id="cur" x1="${X0}" x2="${X0}" y1="10" y2="535" stroke="${css("--fg")}" stroke-width="1.5"/>`;
const svg = document.getElementById("chart"); svg.innerHTML = g;
// log
const colors = { run: "--dim", replay: "--replay", kafka: "--kafka", spark: "--spark", policy: "--policy", restart: "--restart", check: "--check", lab: "--fg" };
const log = document.getElementById("log");
const rows = E.filter(e => e.event !== "sample").map(e => { const d = document.createElement("div"); d.className = "ev";
  d.innerHTML = `<span style="color:var(--dim)">+${e.t.toFixed(1)}s</span> <span class="tag" style="color:var(${colors[e.c] || "--fg"})">[${e.c}]</span> `; d.append(e.msg);
  d.onclick = () => setT(e.t); log.append(d); return [e.t, d]; });
const scrub = document.getElementById("scrub"), lab = document.getElementById("tlabel"), vals = document.getElementById("vals"), cur = document.getElementById("cur");
function setT(t) { t = Math.max(0, Math.min(T, t)); scrub.value = 1000 * t / T; cur.setAttribute("x1", x(t)); cur.setAttribute("x2", x(t)); lab.textContent = `+${t.toFixed(1)} / ${T.toFixed(0)} s`;
  const s = [...S].reverse().find(s => s.t <= t) || {}; const sent = [...rp].reverse().find(([tt]) => tt <= t) || [0, 0];
  vals.innerHTML = `<span>GÃ¶nderilen</span><b>${sent[1].toLocaleString("tr")} / ${N.toLocaleString("tr")}</b><span>Kafka backlog</span><b>${(s.backlog ?? 0).toLocaleString("tr")}</b><span>Trigger</span><b>${s.trigger_s ?? "-"} s</b><span>GiriÅŸ / iÅŸleme</span><b>${Math.round(s.rate || 0).toLocaleString("tr")} / ${Math.round(s.proc_rate || 0).toLocaleString("tr")} kayÄ±t/sn</b><span>YazÄ±lan</span><b>${(s.processed ?? 0).toLocaleString("tr")}</b><span>Spark CPU</span><b>${s.cpu_s != null ? s.cpu_s.toFixed(1) + " sn" : "-"}</b>`;
  let nowRow = null; rows.forEach(([tt, d]) => { d.classList.toggle("past", tt <= t); d.classList.remove("now"); if (tt <= t) nowRow = d; });
  if (nowRow) { nowRow.classList.add("now"); const top = nowRow.offsetTop - log.offsetTop - 200; if (Math.abs(log.scrollTop - top) > 120) log.scrollTop = top; } }
scrub.oninput = () => setT(T * scrub.value / 1000);
let playing = false, lastTs = 0;
document.getElementById("play").onclick = e => { playing = !playing; e.target.textContent = playing ? "âšâš Durdur" : "â–¶ Oynat"; lastTs = performance.now(); if (playing) requestAnimationFrame(tick); };
function tick(ts) { if (!playing) return; const t = T * scrub.value / 1000 + (ts - lastTs) / 1000 * +document.getElementById("speed").value; lastTs = ts; setT(t); if (t >= T) { playing = false; document.getElementById("play").textContent = "â–¶ Oynat"; return; } requestAnimationFrame(tick); }
setT(0);
</script></body></html>"""


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True, help="run_id (folder name under runs/)")
    ap.add_argument("--runs-dir", default=str(ROOT / "runs"))
    a = ap.parse_args()
    events, bad = [], 0
    for ev_path in sorted((Path(a.runs_dir) / a.run).glob("events*.jsonl")):   # main process + replay process
        for line in ev_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                bad += 1
    if bad:
        print(f"skipped {bad} unreadable line(s) (interleaved writes in older logs)")
    events.sort(key=lambda e: e["ts"])
    t0 = events[0]["ts"]
    for e in events:
        e["t"] = round(e["ts"] - t0, 3)
    run = {"run_id": a.run}
    res = ROOT / "results" / "runs.jsonl"
    if res.exists():
        for l in res.read_text().splitlines():
            if l.strip() and json.loads(l).get("run_id") == a.run:
                run = json.loads(l)
    out = ROOT / "results" / "timelines" / f"{a.run}.html"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(TEMPLATE.replace("__EVENTS__", json.dumps(events, default=str)).replace("__RUN__", json.dumps(run)), encoding="utf-8")
    print(f"timeline -> {out}")


if __name__ == "__main__":
    main()

