"""v3 step 1: build a 500-job snapshot with COMPLETE advert text (no 300/4000 caps).

Run on your own machine (needs internet):
    python -m evals.v3.v3_build_snapshot            # fetch live + build
    python -m evals.v3.v3_build_snapshot --cached   # reuse the saved live dump

Writes evals/data/v3/jobs_snapshot_v3.json and jobs_snapshot_v3_meta.json.
"""
from __future__ import annotations

import argparse
import json
import random
import re
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
V3 = ROOT / "evals" / "data" / "v3"
SEED = 20261203
CAPPED = {300, 4000, 5000}   # board-style truncation lengths (5000: himalayas/jobicy/remotive ingest)
MIN_FULL = 800                # minimum length of an accepted full advert

DATA_RE = re.compile(
    r"\b(data|analytics|analyst|machine learning|ml engineer|mlops|artificial intelligence|"
    r"deep learning|nlp|data engineer|data scientist|business intelligence|etl|spark|dbt|"
    r"python|sql|pytorch|tensorflow|tableau|power bi|software engineer|backend|platform engineer)\b",
    re.I,
)
BUCKETS = [  # (name, regex on title+location+description, quota for N=500)
    ("working_student", r"werkstudent|working.?student", 45),
    ("intern", r"\bintern(ship)?\b|praktikum", 40),
    ("junior", r"\bjunior\b|entry.?level|graduate", 45),
    ("visa", r"visa|sponsorship|blue card|relocation|work permit", 90),
    ("german", r"deutsch|german|flie(ss|ß)end", 45),
    ("english_only", r"english.{0,40}(working|company) language|no german (required|needed)", 25),
    ("berlin", r"berlin", 40),
    ("munich", r"m(ue|ü)nchen|munich", 20),
    ("hamburg", r"hamburg", 20),
    ("frankfurt", r"frankfurt", 15),
    ("cologne", r"k(oe|ö)ln|cologne", 12),
    ("london", r"london", 25),
    ("remote", r"remote", 40),
]


def normalize(j: dict) -> dict:
    return {
        "job_id": str(j.get("job_id") or ""),
        "title": j.get("title") or "",
        "company": j.get("company") or "",
        "location": j.get("location") or "",
        "description": j.get("description") or "",
        "tags": j.get("tags") or "",
        "source": j.get("source") or "",
        "is_remote": j.get("is_remote"),
        "job_url": j.get("job_url") or "",
        "job_types": j.get("job_types") or "",
    }


def blob(j: dict) -> str:
    return f"{j['title']} {j['location']} {j['description']} {j['tags']}".lower()


def needs_full_text(desc: str) -> bool:
    return len(desc) in CAPPED or len(desc) < 1200


def complete(job: dict) -> dict | None:
    """Return the job with full text, or None if no complete text can be found."""
    from evals.enrich_snapshot_descriptions import extract_full

    desc = job["description"]
    if not needs_full_text(desc):
        return {**job, "description_source": "api", "description_len": len(desc)}
    if not job["job_url"]:
        return None
    try:
        text, how = extract_full(job["job_url"])
    except Exception:
        return None
    if text and len(text) >= MIN_FULL and len(text) not in CAPPED and len(text) > len(desc):
        return {**job, "description": text, "description_source": how, "description_len": len(text)}
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=500)
    ap.add_argument("--cached", action="store_true", help="reuse data/v3/live_all_jobs_raw_v3.json")
    ap.add_argument("--workers", type=int, default=8)
    args = ap.parse_args()
    V3.mkdir(parents=True, exist_ok=True)
    raw_path = V3 / "live_all_jobs_raw_v3.json"

    if args.cached and raw_path.exists():
        raw = json.loads(raw_path.read_text(encoding="utf-8"))
    else:
        from evals.export_live_jobs_snapshot import fetch_all_active
        live, _ = fetch_all_active()
        raw = [normalize(j) for j in live]
        raw_path.write_text(json.dumps(raw, ensure_ascii=False), encoding="utf-8")
    raw = [j for j in raw if j["job_id"]]
    pool = [j for j in raw if DATA_RE.search(blob(j))]
    print(f"live={len(raw)} data/AI pool={len(pool)}")

    rng = random.Random(SEED)
    scale = args.n / 500
    accepted: dict[str, dict] = {}
    tried: set[str] = set()
    stats = Counter()

    def fill(cands: list[dict], need: int, label: str) -> None:
        rng.shuffle(cands)
        got = 0
        i = 0
        while got < need and i < len(cands):
            batch = [c for c in cands[i : i + args.workers * 2] if c["job_id"] not in tried]
            i += args.workers * 2
            for c in batch:
                tried.add(c["job_id"])
            with ThreadPoolExecutor(args.workers) as ex:
                for res in ex.map(complete, batch):
                    if res is None:
                        stats["rejected_no_full_text"] += 1
                        continue
                    if got >= need or len(accepted) >= args.n:
                        continue
                    accepted[res["job_id"]] = {**res, "bucket": label}
                    got += 1
        stats[f"bucket_{label}"] = got
        print(f"  {label}: {got}/{need}  (total {len(accepted)})")

    for name, pattern, quota in BUCKETS:
        rx = re.compile(pattern, re.I)
        cands = [j for j in pool if j["job_id"] not in accepted and rx.search(blob(j))]
        fill(cands, max(1, round(quota * scale)), name)
    rest = [j for j in pool if j["job_id"] not in accepted]
    fill(rest, args.n - len(accepted), "other")

    snap = list(accepted.values())
    rng.shuffle(snap)
    lens = sorted(j["description_len"] for j in snap)
    meta = {
        "frozen_at": datetime.now(tz=timezone.utc).isoformat(),
        "seed": SEED,
        "n_jobs": len(snap),
        "live_total": len(raw),
        "data_ai_pool": len(pool),
        "description_len_min_median_max": [lens[0], lens[len(lens) // 2], lens[-1]] if lens else None,
        "n_capped_lengths_left": sum(1 for x in lens if x in CAPPED),
        "most_common_lengths": Counter(lens).most_common(5),  # a repeated length means a hidden cap
        "description_sources": Counter(j["description_source"] for j in snap),
        "sources": Counter(j["source"] for j in snap),
        "stats": stats,
    }
    (V3 / "jobs_snapshot_v3.json").write_text(json.dumps(snap, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    (V3 / "jobs_snapshot_v3_meta.json").write_text(json.dumps(meta, indent=2, default=dict), encoding="utf-8")
    print(json.dumps(meta, indent=2, default=dict))
    return 0 if len(snap) == args.n else 1


if __name__ == "__main__":
    raise SystemExit(main())
