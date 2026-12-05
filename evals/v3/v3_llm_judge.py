"""v3 LLM relevance judge: grades every pooled pair with the frozen rubric.

    python -m evals.v3.v3_llm_judge          # needs OPENAI_API_KEY; JUDGE_MODEL (default gpt-4o)
    python -m evals.v3.v3_llm_judge --test   # one tiny call to prove the key and model work (no pair is graded)

Blind: the model sees the rubric, the query and the full advert, never the method.
Resumable (cache). Writes evals/data/v3/llm_hidden/grades_llm.csv; do NOT open it
until your own sample is graded and exported.
"""
from __future__ import annotations

import csv
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
V3 = ROOT / "evals" / "data" / "v3"
OUT = V3 / "llm_hidden"
MODEL = os.environ.get("JUDGE_MODEL", "gpt-4o")
CHAR_CAP = 20000
PRICES = {"gpt-4o": (2.50, 10.00)}  # USD per 1M input/output tokens; check the OpenAI pricing page

SYSTEM = ("You are a careful relevance assessor for a job-search evaluation. Follow the rubric exactly. "
          "Judge only from the advert text. Return only JSON.")


def prompt(rubric: str, q: dict, job: dict) -> str:
    con = q.get("constraint") if q["category"] != "skills" else None
    return (
        f"RUBRIC:\n{rubric}\n\n"
        f"SEEKER QUERY ({q['category']}): {q['query_text']}\n"
        f"HARD CONSTRAINT: {con or 'none (skills query)'}\n\n"
        f"JOB ADVERT\nTITLE: {job['title']}\nCOMPANY: {job.get('company','')}\nLOCATION: {job['location']}\n"
        f"DESCRIPTION:\n{job['description'][:CHAR_CAP]}\n\n"
        'Return JSON: {"skill_fit": 0|1|2|3, "constraint_status": "met"|"not_met"|"not_stated"|null}. '
        "Use null for constraint_status only when the hard constraint is none."
    )


def judge(args):
    import requests

    pair, text = args
    key = os.environ["OPENAI_API_KEY"]
    for attempt in range(6):
        r = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {key}"},
            json={"model": MODEL, "temperature": 0, "response_format": {"type": "json_object"},
                  "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": text}]},
            timeout=120,
        )
        if r.status_code in (401, 403):
            raise SystemExit(f"OpenAI auth error {r.status_code}: check OPENAI_API_KEY in .env (stopping; nothing written)")
        if r.status_code == 200:
            d = r.json()
            try:
                obj = json.loads(d["choices"][0]["message"]["content"])
                skill = int(obj.get("skill_fit"))
                assert skill in (0, 1, 2, 3)
                con = obj.get("constraint_status")
                con = con if con in ("met", "not_met", "not_stated") else ""
            except Exception:
                skill, con = None, ""
            u = d.get("usage", {})
            return pair, skill, con, u.get("prompt_tokens", 0), u.get("completion_tokens", 0)
        time.sleep(3 * (attempt + 1))
    return pair, None, "", 0, 0


def main() -> int:
    from evals.v3.v3_rankings import _load_dotenv

    _load_dotenv()
    if not os.environ.get("OPENAI_API_KEY"):
        raise SystemExit("OPENAI_API_KEY missing in .env")
    if "--test" in sys.argv:
        import requests

        r = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {os.environ['OPENAI_API_KEY']}"},
            json={"model": MODEL, "temperature": 0, "max_tokens": 5,
                  "messages": [{"role": "user", "content": "Reply with the word ok."}]},
            timeout=60,
        )
        print(f"Key test with {MODEL}: HTTP {r.status_code} ({'works' if r.status_code == 200 else 'FAILED'})")
        return 0 if r.status_code == 200 else 1
    OUT.mkdir(exist_ok=True)
    rubric = (V3 / "RUBRIC_v3.md").read_text(encoding="utf-8")
    queries = {q["query_id"]: q for q in json.loads((V3 / "queries_v3.json").read_text(encoding="utf-8"))}
    jobs = {j["job_id"]: j for j in json.loads((V3 / "jobs_snapshot_v3.json").read_text(encoding="utf-8"))}
    pairs = list(csv.DictReader((V3 / "pairs_author.csv").open(encoding="utf-8")))
    cache_p = OUT / "llm_cache.json"
    cache = json.loads(cache_p.read_text()) if cache_p.exists() else {}
    def ok(p):
        c = cache.get(p["pair_id"])
        return bool(c) and c["skill"] is not None and (queries[p["query_id"]]["category"] == "skills" or c["con"])

    todo = [(p["pair_id"], prompt(rubric, queries[p["query_id"]], jobs[p["job_id"]])) for p in pairs if not ok(p)]
    print(f"{len(pairs)} pairs, {len(todo)} to judge with {MODEL}")
    done = 0
    with ThreadPoolExecutor(8) as ex:
        for pid, skill, con, tin, tout in ex.map(judge, todo):
            cache[pid] = {"skill": skill, "con": con, "tin": tin, "tout": tout}
            done += 1
            if done % 100 == 0:
                cache_p.write_text(json.dumps(cache))
                print(f"  {done}/{len(todo)}")
    cache_p.write_text(json.dumps(cache))
    failed = [p for p in pairs if not ok(p)]
    with (OUT / "grades_llm.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["pair_id", "query_id", "job_id", "skill_fit", "constraint_status", "seconds", "rater"])
        for p in pairs:
            c = cache[p["pair_id"]]
            w.writerow([p["pair_id"], p["query_id"], p["job_id"], "" if c["skill"] is None else c["skill"], c["con"], "", f"llm:{MODEL}"])
    tin = sum(c["tin"] for c in cache.values())
    tout = sum(c["tout"] for c in cache.values())
    pin, pout = PRICES.get(MODEL, (None, None))
    meta = {"model": MODEL, "pairs": len(pairs), "failed": len(failed), "input_tokens": tin, "output_tokens": tout,
            "cost_usd_estimate": round(tin / 1e6 * pin + tout / 1e6 * pout, 2) if pin else None, "temperature": 0}
    (OUT / "llm_judge_meta.json").write_text(json.dumps(meta, indent=2))
    print(meta)
    print("Grades written to llm_hidden/ (do not open before your own sample is exported). Rerun to retry failures.")
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
