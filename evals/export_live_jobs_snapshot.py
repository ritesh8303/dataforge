"""Export NEW jobs from the live DataForge Jobs API and freeze a final-eval snapshot.

Does NOT use evals/data/sample_jobs.json (old pilot fixtures).
"""

from __future__ import annotations

import json
import random
import re
import urllib.parse
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FINAL = ROOT / "evals" / "data" / "final"
API = "https://br1sodhn2e.execute-api.eu-central-1.amazonaws.com/"
PAGE = 500

# Keep labelling feasible; proposal: similar size to pilot (~96) or a bit larger.
TARGET_N = 120
SEED = 20261024


def fetch_all_active() -> tuple[list[dict], dict]:
    jobs: list[dict] = []
    offset = 0
    last_kpis: dict = {}
    while True:
        params = urllib.parse.urlencode(
            {
                "status": "active",
                "sort": "newest",
                "limit": PAGE,
                "offset": offset,
                "_": str(int(datetime.now(tz=timezone.utc).timestamp())),
            }
        )
        url = f"{API}?{params}"
        with urllib.request.urlopen(url, timeout=120) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        batch = data.get("jobs") or []
        last_kpis = data.get("kpis") or {}
        jobs.extend(batch)
        print(f"  fetched offset={offset} batch={len(batch)} total={len(jobs)}")
        if not batch:
            break
        filtered = int(last_kpis.get("filtered") or 0)
        offset += len(batch)
        if filtered and len(jobs) >= filtered:
            break
        if offset > 60000:
            break
    # dedupe by job_id
    seen = set()
    uniq = []
    for j in jobs:
        jid = str(j.get("job_id") or "")
        if not jid or jid in seen:
            continue
        seen.add(jid)
        uniq.append(j)
    return uniq, last_kpis


def _blob(j: dict) -> str:
    return " ".join(
        str(j.get(k) or "")
        for k in ("title", "location", "description", "tags", "job_types", "company")
    ).lower()


def stratified_sample(jobs: list[dict], n: int, seed: int) -> list[dict]:
    """Prefer jobs that help typed queries: early-career, language, visa, cities."""
    rng = random.Random(seed)
    buckets = {
        "seniority_early": [],
        "visa_signal": [],
        "language_signal": [],
        "berlin": [],
        "remote": [],
        "other": [],
    }
    for j in jobs:
        b = _blob(j)
        placed = False
        if re.search(r"werkstudent|working.?student|intern|praktikum|junior|entry.?level", b):
            buckets["seniority_early"].append(j)
            placed = True
        if re.search(r"visa|sponsorship|blue card|eu citizen", b):
            buckets["visa_signal"].append(j)
            placed = True
        if re.search(r"english|deutsch|german", b):
            buckets["language_signal"].append(j)
            placed = True
        if "berlin" in b:
            buckets["berlin"].append(j)
            placed = True
        if j.get("is_remote") in (True, "true", "True", 1, "1") or "remote" in str(j.get("location") or "").lower():
            buckets["remote"].append(j)
            placed = True
        if not placed:
            buckets["other"].append(j)

    # target mix
    quotas = {
        "seniority_early": 30,
        "visa_signal": 25,
        "language_signal": 20,
        "berlin": 15,
        "remote": 15,
        "other": 15,
    }
    picked: list[dict] = []
    seen: set[str] = set()

    def take(name: str, k: int) -> None:
        pool = [x for x in buckets[name] if str(x.get("job_id")) not in seen]
        rng.shuffle(pool)
        for j in pool[:k]:
            seen.add(str(j["job_id"]))
            picked.append(j)

    for name, k in quotas.items():
        take(name, k)

    # fill to n
    rest = [j for j in jobs if str(j.get("job_id")) not in seen]
    rng.shuffle(rest)
    for j in rest:
        if len(picked) >= n:
            break
        seen.add(str(j["job_id"]))
        picked.append(j)

    rng.shuffle(picked)
    return picked[:n]


def normalize(j: dict) -> dict:
    """Compact schema for ranking eval."""
    return {
        "job_id": str(j.get("job_id") or ""),
        "title": j.get("title") or "",
        "company": j.get("company") or "",
        "location": j.get("location") or "",
        "description": (j.get("description") or "")[:4000],
        "tags": j.get("tags") or "",
        "source": j.get("source") or "",
        "is_remote": j.get("is_remote"),
        "job_url": j.get("job_url") or "",
        "job_types": j.get("job_types") or "",
    }


def main() -> int:
    FINAL.mkdir(parents=True, exist_ok=True)
    print(f"Exporting from live API: {API}")
    all_jobs, kpis = fetch_all_active()
    print(f"Live unique jobs: {len(all_jobs)} kpis={kpis}")

    full_path = FINAL / "live_all_jobs_raw.json"
    # store compact raw for audit (may be large)
    slim = [normalize(j) for j in all_jobs]
    full_path.write_text(json.dumps(slim, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Wrote full live dump: {full_path} ({len(slim)} jobs)")

    sample = stratified_sample(all_jobs, TARGET_N, SEED)
    snapshot = [normalize(j) for j in sample]
    # drop empty ids
    snapshot = [j for j in snapshot if j["job_id"]]

    out = FINAL / "jobs_snapshot.json"
    out.write_text(json.dumps(snapshot, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    loc = Counter(j["location"] or "?" for j in snapshot)
    meta = {
        "frozen_at": datetime.now(tz=timezone.utc).isoformat(),
        "source": "live_jobs_api",
        "api": API,
        "live_total_unique": len(all_jobs),
        "kpis": kpis,
        "n_jobs_snapshot": len(snapshot),
        "sample_seed": SEED,
        "sample_method": "stratified_early_visa_lang_berlin_remote",
        "top_locations": loc.most_common(15),
        "note": "NEW live data — not sample_jobs.json / not pilot fixtures",
        "full_dump": str(full_path.relative_to(ROOT)).replace("\\", "/"),
    }
    (FINAL / "jobs_snapshot_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps(meta, indent=2))
    print(f"Wrote snapshot {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
