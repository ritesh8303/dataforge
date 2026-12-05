"""v3 RQ3: structured fields (model vs rules vs HUMAN) and filter-then-rank.

    python -m evals.v3.v3_rq3 extract                     # gpt-4o-mini + rule fields (OPENAI_API_KEY)
    python -m evals.v3.v3_rq3 extract --provider claude   # Claude (CLAUDE_MODEL, default claude-haiku-5-5; ANTHROPIC_API_KEY)
    python -m evals.v3.v3_rq3 sheet        # blind HTML sheet: you read 40 adverts and pick the true values
    python -m evals.v3.v3_rq3 score evals/data/v3/fields_human.csv   # accuracy + filter results

The model now receives the FULL advert (capped at 20,000 characters), not the first 1,500.
Filtered rankings are produced by v3_rankings.py once fields_v3.json exists, so they are
pooled and graded like every other method.
"""
from __future__ import annotations

import csv
import json
import os
import random
import re
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
V3 = ROOT / "evals" / "data" / "v3"
RES = ROOT / "evals" / "results"
FIELDS = ["seniority", "language", "city", "visa_stance", "work_mode"]
PROPOSAL_FIELDS = ["seniority", "language", "city", "visa_stance"]
ENUMS = {
    "seniority": ["internship", "working_student", "junior", "mid", "senior", "unclear"],
    "language": ["en", "de", "bilingual", "unclear"],
    "city": ["berlin", "munich", "hamburg", "frankfurt", "cologne", "london", "other", "unclear"],
    "visa_stance": ["sponsorship_offered", "relocation_support", "eu_citizens_only", "not_mentioned"],
    "work_mode": ["remote", "hybrid", "onsite", "unclear"],
}
LLM_CHAR_CAP = 20000
PRICE_IN, PRICE_OUT = 0.15, 0.60  # USD per 1M tokens, gpt-4o-mini


def rule_fields(job: dict) -> dict:
    """Deterministic DE/EN rules: same logic as human_fields() in run_rq3_field_check.py
    (v2), plus German spellings of Munich and Cologne. Kept self-contained so it runs
    without the AWS/gateway dependencies."""
    from evals.suggest_final_labels import INTERN, JUNIOR, SENIOR_BAD, WS

    t = f"{job.get('title') or ''} {job.get('location') or ''} {job.get('description') or ''} {job.get('tags') or ''}"
    tl, loc = t.lower(), str(job.get("location") or "").lower()
    if WS.search(t):
        sen = "working_student"
    elif INTERN.search(t):
        sen = "internship"
    elif JUNIOR.search(t) and not SENIOR_BAD.search(t):
        sen = "junior"
    elif SENIOR_BAD.search(t):
        sen = "senior"
    else:
        sen = "unclear"
    if re.search(r"only for eu citizens|no visa sponsorship", t, re.I):
        visa = "eu_citizens_only"
    elif re.search(r"visa sponsorship|eu blue card", t, re.I):
        visa = "sponsorship_offered"
    elif re.search(r"relocation", t, re.I):
        visa = "relocation_support"
    else:
        visa = "not_mentioned"
    g = bool(re.search(r"deutsch|german|flie(?:ss|ß)end", t, re.I))
    e = bool(re.search(r"\benglish\b|englisch", t, re.I))
    lang = "bilingual" if g and e else "de" if g else "en" if e else "unclear"
    if job.get("is_remote") in (True, "true", "True", 1, "1") or "remote" in loc:
        mode = "remote"
    elif "hybrid" in tl:
        mode = "hybrid"
    else:
        mode = "onsite"
    city = "unclear"
    for c, pat in (("berlin", "berlin"), ("munich", r"munich|m(ue|ü)nchen"), ("hamburg", "hamburg"),
                   ("london", "london"), ("frankfurt", "frankfurt"), ("cologne", r"cologne|k(oe|ö)ln")):
        if re.search(pat, loc) or re.search(pat, tl):
            city = c
            break
    return {"seniority": sen, "language": lang, "city": city, "visa_stance": visa, "work_mode": mode}


def norm(field: str, v) -> str:
    s = str(v or "").strip().lower().replace(" ", "_").replace("-", "_")
    if field == "city":
        for c in ENUMS["city"][:6]:
            if c in s or (c == "munich" and "nchen" in s) or (c == "cologne" and ("koeln" in s or "köln" in s)):
                return c
        return "unclear" if s in ("", "unclear", "none", "null", "unknown", "remote") else "other"
    aliases = {"intern": "internship", "werkstudent": "working_student", "entry_level": "junior",
               "english": "en", "german": "de", "both": "bilingual", "on_site": "onsite", "office": "onsite"}
    s = aliases.get(s, s)
    return s if s in ENUMS[field] else "unclear" if field != "visa_stance" else "not_mentioned"


PROMPT = (
    "Read the whole job advert and return JSON with keys seniority, language, city, visa_stance, work_mode.\n"
    "seniority: internship | working_student | junior | mid | senior | unclear.\n"
    "language: the language the job requires: en | de | bilingual | unclear.\n"
    "city: main work city: berlin | munich | hamburg | frankfurt | cologne | london | other | unclear.\n"
    "visa_stance: sponsorship_offered | relocation_support | eu_citizens_only | not_mentioned.\n"
    "work_mode: remote | hybrid | onsite | unclear.\n"
    "Use only the advert text.\n\n"
)


def llm_fields(job: dict) -> tuple[dict, dict]:
    import requests

    key = os.environ["OPENAI_API_KEY"]
    text = f"TITLE: {job['title']}\nCOMPANY: {job['company']}\nLOCATION: {job['location']}\nDESCRIPTION:\n{job['description'][:LLM_CHAR_CAP]}"
    for attempt in range(5):
        r = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {key}"},
            json={"model": "gpt-4o-mini", "temperature": 0, "response_format": {"type": "json_object"},
                  "messages": [{"role": "system", "content": "Return only valid JSON."},
                               {"role": "user", "content": PROMPT + text}]},
            timeout=90,
        )
        if r.status_code in (401, 403):
            raise SystemExit(f"OpenAI auth error {r.status_code}: check OPENAI_API_KEY in .env (stopping; nothing written)")
        if r.status_code == 200:
            d = r.json()
            raw = d["choices"][0]["message"]["content"]
            try:
                obj = json.loads(raw)
                valid = all(k in obj for k in FIELDS)
            except Exception:
                obj, valid = {}, False
            return ({k: norm(k, obj.get(k)) for k in FIELDS},
                    {"json_valid": valid, "usage": d.get("usage", {}), "truncated": len(job["description"]) > LLM_CHAR_CAP})
        time.sleep(2 * (attempt + 1))
    return ({k: "unclear" for k in FIELDS}, {"json_valid": False, "error": r.status_code})


CLAUDE_MODEL = os.environ.get("CLAUDE_MODEL", "claude-haiku-5-5")


def _parse(raw: str) -> tuple[dict, bool]:
    m = re.search(r"\{.*\}", raw or "", re.S)
    try:
        obj = json.loads(m.group(0)) if m else {}
        return obj, all(k in obj for k in FIELDS)
    except Exception:
        return {}, False


def claude_fields(job: dict) -> tuple[dict, dict]:
    """Same prompt and output schema as llm_fields, sent to the Claude Messages API."""
    import requests

    key = os.environ.get("ANTHROPIC_API_KEY", "")
    if not key:
        raise SystemExit("ANTHROPIC_API_KEY missing (put it in .env at the repo root)")
    text = f"TITLE: {job['title']}\nCOMPANY: {job['company']}\nLOCATION: {job['location']}\nDESCRIPTION:\n{job['description'][:LLM_CHAR_CAP]}"
    for attempt in range(6):
        r = requests.post(
            "https://api.anthropic.com/v1/messages",
            headers={"x-api-key": key, "anthropic-version": "2023-06-01", "content-type": "application/json"},
            json={"model": CLAUDE_MODEL, "max_tokens": 300, "temperature": 0,
                  "system": "Return only one valid JSON object and nothing else.",
                  "messages": [{"role": "user", "content": PROMPT + text}]},
            timeout=90,
        )
        if r.status_code == 200:
            d = r.json()
            raw = "".join(b.get("text", "") for b in d.get("content", []) if b.get("type") == "text")
            obj, valid = _parse(raw)
            u = d.get("usage", {})
            return ({k: norm(k, obj.get(k)) for k in FIELDS},
                    {"json_valid": valid, "usage": {"prompt_tokens": u.get("input_tokens", 0), "completion_tokens": u.get("output_tokens", 0)},
                     "truncated": len(job["description"]) > LLM_CHAR_CAP})
        time.sleep(3 * (attempt + 1))  # 429/529: back off
    return ({k: "unclear" for k in FIELDS}, {"json_valid": False, "error": r.status_code})


def cmd_extract(provider: str = "openai") -> int:
    from evals.v3.v3_rankings import _load_dotenv

    _load_dotenv()
    jobs = json.loads((V3 / "jobs_snapshot_v3.json").read_text(encoding="utf-8"))
    fn = claude_fields if provider == "claude" else llm_fields
    with ThreadPoolExecutor(4 if provider == "claude" else 6) as ex:
        model = list(ex.map(fn, jobs))
    out, tin, tout = {}, 0, 0
    for j, (mf, info) in zip(jobs, model):
        out[j["job_id"]] = {"model": mf, "rules": {k: norm(k, v) for k, v in rule_fields(j).items()}, "info": info}
        tin += info.get("usage", {}).get("prompt_tokens", 0)
        tout += info.get("usage", {}).get("completion_tokens", 0)
    meta = {"provider": provider, "model": CLAUDE_MODEL if provider == "claude" else "gpt-4o-mini",
            "n": len(out), "json_valid": sum(v["info"].get("json_valid", False) for v in out.values()),
            "truncated": sum(v["info"].get("truncated", False) for v in out.values()),
            "input_tokens": tin, "output_tokens": tout,
            # Claude cost: multiply the token counts by the current price on the Anthropic pricing page.
            "cost_usd": round(tin / 1e6 * PRICE_IN + tout / 1e6 * PRICE_OUT, 4) if provider == "openai" else None}
    (V3 / "fields_v3.json").write_text(json.dumps({"meta": meta, "fields": out}, indent=2), encoding="utf-8")
    print(meta)
    return 0


def passes(fields: dict, q: dict) -> bool:
    c = (q.get("constraint") or "").lower()
    cat = q["category"]
    if cat == "seniority":
        want = "working_student" if "working" in c else "internship" if "intern" in c else "junior"
        return fields["seniority"] == want
    if cat == "language":
        return fields["language"] in (("en", "bilingual") if "english" in c else ("de", "bilingual"))
    if cat == "location":
        if "remote" in c:
            return fields["work_mode"] == "remote"
        return fields["city"] == norm("city", c)
    if cat == "visa":
        return fields["visa_stance"] in ("sponsorship_offered", "relocation_support")
    return True


def cmd_sheet() -> int:
    jobs = json.loads((V3 / "jobs_snapshot_v3.json").read_text(encoding="utf-8"))
    rng = random.Random(20261205)
    by_bucket = {}
    for j in jobs:
        by_bucket.setdefault(j.get("bucket", "other"), []).append(j)
    sample = []
    while len(sample) < 40:  # round-robin over buckets for variety
        for b in sorted(by_bucket):
            if by_bucket[b] and len(sample) < 40:
                sample.append(by_bucket[b].pop(rng.randrange(len(by_bucket[b]))))
    payload = {"jobs": [{k: j.get(k, "") for k in ("job_id", "title", "company", "location", "description")} for j in sample],
               "enums": ENUMS, "fields": FIELDS}
    html = SHEET.replace("__DATA__", json.dumps(payload, ensure_ascii=False).replace("</", "<\\/"))
    (V3 / "field_check_human.html").write_text(html, encoding="utf-8")
    print("wrote field_check_human.html (40 adverts)")
    return 0


def cmd_score(human_csv: str) -> int:
    from evals.v3.v3_evaluate import ndcg10

    fields = json.loads((V3 / "fields_v3.json").read_text(encoding="utf-8"))
    F = fields["fields"]
    human = {}
    with open(human_csv, encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            human[r["job_id"]] = {k: norm(k, r[k]) for k in FIELDS}
    def same(k, a, b):
        # The rules can only name six cities, so "other" and "unclear" both mean
        # "none of the six listed cities" when comparing city values.
        if k == "city":
            a, b = ("none" if a in ("other", "unclear") else a), ("none" if b in ("other", "unclear") else b)
        return a == b

    acc = {}
    for src in ("model", "rules"):
        acc[src] = {}
        for k in FIELDS:
            ok = [same(k, F[j][src][k], h[k]) for j, h in human.items()]
            acc[src][k] = round(100 * sum(ok) / len(ok), 1)
        acc[src]["mean_proposal_fields"] = round(sum(acc[src][k] for k in PROPOSAL_FIELDS) / 4, 1)
    res = {"n_human_checked": len(human), "json_valid_pct": round(100 * fields["meta"]["json_valid"] / fields["meta"]["n"], 1),
           "accuracy_vs_human": acc, "cost_usd": fields["meta"]["cost_usd"]}
    # filter-then-rank, scored with human relevance labels
    lab_path = V3 / "labels_llm_v3.json" if (V3 / "labels_llm_v3.json").exists() else V3 / "labels_author_v3.json"
    if lab_path.exists():
        labels = json.loads(lab_path.read_text(encoding="utf-8"))["labels"]
        rk = json.loads((V3 / "rankings_v3.json").read_text(encoding="utf-8"))["rankings"]
        queries = json.loads((V3 / "queries_v3.json").read_text(encoding="utf-8"))
        rows = []
        for q in queries:
            if q["category"] == "skills":
                continue
            g = {j: v["grade"] for j, v in labels.get(q["query_id"], {}).items()}
            if not any(x >= 1 for x in g.values()):
                continue
            r = rk[q["query_id"]]
            rows.append({"query_id": q["query_id"], "category": q["category"],
                         **{m: ndcg10(g, r[m]) for m in ("semantic", "semantic_rulefilter", "semantic_modelfilter") if m in r}})
        if rows:
            res["filter_then_rank"] = {
                "n_queries": len(rows),
                "means": {m: round(sum(x[m] for x in rows) / len(rows), 4) for m in ("semantic", "semantic_rulefilter", "semantic_modelfilter") if m in rows[0]},
                "model_filter_vs_full": Counter("better" if x["semantic_modelfilter"] > x["semantic"] else "worse" if x["semantic_modelfilter"] < x["semantic"] else "same" for x in rows if "semantic_modelfilter" in x),
                "collapsed_to_zero_model": [x["query_id"] for x in rows if x.get("semantic_modelfilter") == 0 and x["semantic"] > 0],
                "per_query": rows,
            }
    RES.mkdir(exist_ok=True)
    (RES / "v3_rq3.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in res.items() if k != "filter_then_rank"}, indent=2))
    if "filter_then_rank" in res:
        print({k: v for k, v in res["filter_then_rank"].items() if k != "per_query"})
    return 0


SHEET = r"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>v3 field check</title>
<style>body{font-family:system-ui,Segoe UI,Arial;margin:0;background:#f5f5f4}main{display:grid;grid-template-columns:360px 1fr;gap:16px;padding:16px}
.card{background:#fff;border:1px solid #e7e5e4;border-radius:8px;padding:14px}.desc{white-space:pre-wrap;max-height:78vh;overflow:auto;font-size:14px;line-height:1.5}
label{display:block;margin-top:10px;font-weight:600}select{width:100%;padding:6px;font-size:14px}button{margin-top:12px;padding:8px 12px}</style></head><body>
<main><section class="card"><div id="pos"></div><div id="f"></div><button onclick="mv(-1)">← Back</button><button onclick="mv(1)">Next →</button><br><button onclick="exp()">Export CSV</button>
<p style="font-size:12px;color:#57534e">Pick what the advert actually says. "unclear"/"not_mentioned" when it does not say. Saved in this browser.</p></section>
<section class="card"><h2 id="t"></h2><div id="m"></div><hr><div class="desc" id="d"></div></section></main>
<script>const D=__DATA__;const K="dfv3_fields";let S=JSON.parse(localStorage.getItem(K)||"{}");let i=0;
function r(){const j=D.jobs[i];document.getElementById("pos").textContent=(i+1)+" / "+D.jobs.length+"  ("+D.jobs.filter(x=>S[x.job_id]&&D.fields.every(f=>S[x.job_id][f])).length+" complete)";
document.getElementById("t").textContent=j.title;document.getElementById("m").textContent=[j.company,j.location].join(" · ");document.getElementById("d").textContent=j.description;document.getElementById("d").scrollTop=0;
const f=document.getElementById("f");f.innerHTML="";D.fields.forEach(k=>{const l=document.createElement("label");l.textContent=k;const s=document.createElement("select");
s.innerHTML='<option value="">— choose —</option>'+D.enums[k].map(v=>'<option>'+v+'</option>').join("");s.value=(S[j.job_id]||{})[k]||"";
s.onchange=()=>{S[j.job_id]=S[j.job_id]||{};S[j.job_id][k]=s.value;localStorage.setItem(K,JSON.stringify(S));r();};f.appendChild(l);f.appendChild(s);});}
function mv(d){i=Math.max(0,Math.min(D.jobs.length-1,i+d));r();}
function exp(){const rows=[["job_id"].concat(D.fields)];D.jobs.forEach(j=>rows.push([j.job_id].concat(D.fields.map(k=>(S[j.job_id]||{})[k]||""))));
const a=document.createElement("a");a.href=URL.createObjectURL(new Blob([rows.map(r=>r.map(x=>'"'+x+'"').join(",")).join("\n")],{type:"text/csv"}));a.download="fields_human.csv";a.click();}
r();</script></body></html>"""


def main() -> int:
    if len(sys.argv) < 2 or sys.argv[1] not in ("extract", "sheet", "score"):
        print(__doc__)
        return 2
    if sys.argv[1] == "extract":
        return cmd_extract("claude" if "--provider" in sys.argv and "claude" in sys.argv else "openai")
    if sys.argv[1] == "sheet":
        return cmd_sheet()
    return cmd_score(sys.argv[2] if len(sys.argv) > 2 else str(V3 / "fields_human.csv"))


if __name__ == "__main__":
    raise SystemExit(main())
