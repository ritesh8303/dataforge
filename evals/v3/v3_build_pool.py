"""v3 step 3: pool the top-10 of every method and build a BLIND grading file.

    python -m evals.v3.v3_build_pool --rater author            # all pooled pairs
    python -m evals.v3.v3_build_pool --rater second --second   # 10 queries (2 per category)

Writes evals/data/v3/grading_<rater>.html (open in Chrome/Edge, works offline)
and evals/data/v3/pairs_<rater>.csv (blank template). The method that found
a job is never shown.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
V3 = ROOT / "evals" / "data" / "v3"
DEPTH = 10
SEED = 20261204


def pooled_pairs(rankings: dict, depth: int = DEPTH) -> dict[str, list[str]]:
    pool = {}
    for qid, by_method in rankings.items():
        ids = []
        for method in sorted(by_method):
            for jid in by_method[method][:depth]:
                if jid not in ids:
                    ids.append(jid)
        pool[qid] = ids
    return pool


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rater", required=True)
    ap.add_argument("--second", action="store_true", help="10-query subset for the second rater")
    ap.add_argument("--depth", type=int, default=DEPTH)
    args = ap.parse_args()

    jobs = {j["job_id"]: j for j in json.loads((V3 / "jobs_snapshot_v3.json").read_text(encoding="utf-8"))}
    queries = json.loads((V3 / "queries_v3.json").read_text(encoding="utf-8"))
    rankings = json.loads((V3 / "rankings_v3.json").read_text(encoding="utf-8"))["rankings"]
    pool = pooled_pairs(rankings, args.depth)
    rng = random.Random(SEED)

    qlist = list(queries)
    if args.second:
        chosen = []
        for cat in ("skills", "seniority", "language", "location", "visa"):
            cq = [q for q in qlist if q["category"] == cat]
            chosen += rng.sample(cq, 2)
        qlist = chosen
    rng.shuffle(qlist)

    pairs = []
    for q in qlist:
        ids = list(pool[q["query_id"]])
        rng.shuffle(ids)  # hide rank order and method
        for jid in ids:
            pairs.append({"pair_id": f"{q['query_id']}|{jid}", "query_id": q["query_id"], "job_id": jid})

    used_jobs = {p["job_id"] for p in pairs}
    payload = {
        "rater": args.rater,
        "file_id": f"dfv3_{args.rater}_{len(pairs)}",
        "queries": {q["query_id"]: q for q in qlist},
        "jobs": {
            jid: {k: jobs[jid].get(k, "") for k in ("title", "company", "location", "description", "job_types")}
            for jid in used_jobs
        },
        "pairs": pairs,
        "rubric": (V3 / "RUBRIC_v3.md").read_text(encoding="utf-8"),
    }
    html = TEMPLATE.replace("__DATA__", json.dumps(payload, ensure_ascii=False).replace("</", "<\\/"))
    (V3 / f"grading_{args.rater}.html").write_text(html, encoding="utf-8")
    with (V3 / f"pairs_{args.rater}.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["pair_id", "query_id", "job_id", "skill_fit", "constraint_status", "seconds", "rater"])
        for p in pairs:
            w.writerow([p["pair_id"], p["query_id"], p["job_id"], "", "", "", args.rater])
    import hashlib
    from datetime import datetime, timezone
    manifest = {"frozen_at": datetime.now(tz=timezone.utc).isoformat(), "pool_depth": args.depth,
                "sha256": {f: hashlib.sha256((V3 / f).read_bytes()).hexdigest()
                           for f in ("jobs_snapshot_v3.json", "queries_v3.json", "rankings_v3.json", "fields_v3.json", "RUBRIC_v3.md")
                           if (V3 / f).exists()}}
    mpath = V3 / "freeze_manifest.json"
    if not mpath.exists():  # first build freezes; later builds only check
        mpath.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    else:
        old_m = json.loads(mpath.read_text(encoding="utf-8"))["sha256"]
        changed = [f for f, h in manifest["sha256"].items() if old_m.get(f) != h]
        if changed:
            raise SystemExit(f"Frozen inputs changed since grading started: {changed}. Do not regrade on changed data.")
    print(f"{len(qlist)} queries, {len(pairs)} pairs, {len(used_jobs)} distinct jobs -> grading_{args.rater}.html")
    return 0


TEMPLATE = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>DataForge v3 blind grading</title>
<style>
body{font-family:system-ui,Segoe UI,Arial,sans-serif;margin:0;background:#f5f5f4;color:#1c1917}
header{background:#1c1917;color:#fafaf9;padding:10px 16px;display:flex;gap:16px;align-items:center;flex-wrap:wrap}
header b{font-size:15px} #prog{flex:1;min-width:200px;height:8px;background:#44403c;border-radius:4px;overflow:hidden}
#bar{height:100%;background:#22c55e;width:0}
main{display:grid;grid-template-columns:340px 1fr;gap:16px;padding:16px;max-width:1400px;margin:auto}
.card{background:#fff;border:1px solid #e7e5e4;border-radius:8px;padding:14px}
.q{font-size:17px;font-weight:600;margin:6px 0 10px}
.tag{display:inline-block;background:#e7e5e4;border-radius:4px;padding:2px 6px;font-size:12px;margin-right:4px}
.ad h2{margin:0 0 4px;font-size:18px} .meta{color:#57534e;font-size:13px;margin-bottom:10px}
.desc{white-space:pre-wrap;line-height:1.5;font-size:14px;max-height:62vh;overflow:auto;border-top:1px solid #e7e5e4;padding-top:10px}
.btns button{font-size:15px;padding:8px 12px;margin:3px 4px 3px 0;border:1px solid #a8a29e;background:#fff;border-radius:6px;cursor:pointer}
.btns button.on{background:#1c1917;color:#fff;border-color:#1c1917}
.nav button{padding:8px 14px;margin-right:6px;cursor:pointer}
.small{font-size:12px;color:#57534e} details{margin-top:10px}
pre.rub{white-space:pre-wrap;font-size:12px}
</style></head><body>
<header><b>DataForge v3 blind grading</b><span id="who"></span><div id="prog"><div id="bar"></div></div><span id="count"></span>
<button onclick="exportCsv()">Export CSV</button></header>
<main>
<section class="card">
<div class="small">Query <span id="qpos"></span></div>
<div class="q" id="qtext"></div>
<div id="qtags"></div>
<h4>1. Skill fit (keys 0–3)</h4>
<div class="btns" id="skill"></div>
<div id="conbox"><h4>2. Hard constraint: <span id="ctext"></span> (keys M / N / S)</h4>
<div class="btns" id="con"></div></div>
<div class="nav" style="margin-top:14px"><button onclick="go(-1)">← Back</button><button onclick="next()">Next →</button>
<button onclick="jumpOpen()">First ungraded</button></div>
<p class="small">Grades are saved automatically in this browser. Export the CSV every ~100 pairs and at the end.</p>
<details><summary>Rubric</summary><pre class="rub" id="rubric"></pre></details>
</section>
<section class="card ad"><h2 id="title"></h2><div class="meta" id="jmeta"></div><div class="desc" id="desc"></div></section>
</main>
<script>
const D = __DATA__;
const KEY = D.file_id;
let S = JSON.parse(localStorage.getItem(KEY) || "{}");
let i = 0, t0 = Date.now();
const SK = [["0","0 not relevant"],["1","1 weak"],["2","2 good"],["3","3 excellent"]];
const CO = [["met","M met"],["not_met","N not met"],["not_stated","S not stated"]];
document.getElementById("rubric").textContent = D.rubric;
document.getElementById("who").textContent = "rater: " + D.rater;
function save(){ localStorage.setItem(KEY, JSON.stringify(S)); }
function isCon(q){ return q.category !== "skills"; }
function done(p){ const g=S[p.pair_id]; if(!g||g.skill===undefined) return false; const q=D.queries[p.query_id]; return !isCon(q)||g.con!==undefined; }
function render(){
  const p = D.pairs[i], q = D.queries[p.query_id], j = D.jobs[p.job_id], g = S[p.pair_id] || {};
  document.getElementById("qpos").textContent = (i+1) + " / " + D.pairs.length;
  document.getElementById("qtext").textContent = q.query_text;
  document.getElementById("qtags").innerHTML = "";
  const tg=document.createElement("span"); tg.className="tag"; tg.textContent=q.category; document.getElementById("qtags").appendChild(tg);
  document.getElementById("title").textContent = j.title;
  document.getElementById("jmeta").textContent = [j.company, j.location, j.job_types].filter(Boolean).join(" · ");
  const d=document.getElementById("desc"); d.textContent = j.description; d.scrollTop=0;
  const sk=document.getElementById("skill"); sk.innerHTML="";
  SK.forEach(([v,l])=>{const b=document.createElement("button");b.textContent=l;if(String(g.skill)===v)b.className="on";b.onclick=()=>setSkill(+v);sk.appendChild(b);});
  const cb=document.getElementById("conbox"); cb.style.display = isCon(q)?"block":"none";
  document.getElementById("ctext").textContent = q.constraint || "";
  const co=document.getElementById("con"); co.innerHTML="";
  CO.forEach(([v,l])=>{const b=document.createElement("button");b.textContent=l;if(g.con===v)b.className="on";b.onclick=()=>setCon(v);co.appendChild(b);});
  const n = D.pairs.filter(done).length;
  document.getElementById("count").textContent = n + " / " + D.pairs.length + " graded";
  document.getElementById("bar").style.width = (100*n/D.pairs.length)+"%";
  t0 = Date.now();
}
function stamp(p){ S[p.pair_id]=S[p.pair_id]||{}; S[p.pair_id].sec=(S[p.pair_id].sec||0)+Math.round((Date.now()-t0)/1000); t0=Date.now(); }
function setSkill(v){ const p=D.pairs[i]; stamp(p); S[p.pair_id].skill=v; save(); if(done(p)) next(); else render(); }
function setCon(v){ const p=D.pairs[i]; stamp(p); S[p.pair_id].con=v; save(); if(done(p)) next(); else render(); }
function go(d){ i=Math.max(0,Math.min(D.pairs.length-1,i+d)); render(); }
function next(){ if(i<D.pairs.length-1){i++;} render(); const n=D.pairs.filter(done).length; if(n>0&&n%100===0&&done(D.pairs[i-1]||D.pairs[0])) {} }
function jumpOpen(){ const k=D.pairs.findIndex(p=>!done(p)); if(k>=0){i=k;render();} }
document.addEventListener("keydown",e=>{
  if(e.target.tagName==="INPUT")return;
  if("0123".includes(e.key)) setSkill(+e.key);
  else if(e.key==="m"||e.key==="M") setCon("met");
  else if(e.key==="n"||e.key==="N") setCon("not_met");
  else if(e.key==="s"||e.key==="S") setCon("not_stated");
  else if(e.key==="ArrowRight") go(1); else if(e.key==="ArrowLeft") go(-1);
});
function exportCsv(){
  const rows=[["pair_id","query_id","job_id","skill_fit","constraint_status","seconds","rater"]];
  D.pairs.forEach(p=>{const g=S[p.pair_id]||{};rows.push([p.pair_id,p.query_id,p.job_id,g.skill??"",g.con??"",g.sec??"",D.rater]);});
  const csv=rows.map(r=>r.map(x=>'"'+String(x).replace(/"/g,'""')+'"').join(",")).join("\n");
  const a=document.createElement("a"); a.href=URL.createObjectURL(new Blob([csv],{type:"text/csv"}));
  a.download="grades_"+D.rater+".csv"; a.click();
}
jumpOpen(); render();
</script></body></html>"""

if __name__ == "__main__":
    raise SystemExit(main())
