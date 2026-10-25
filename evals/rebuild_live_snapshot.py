"""Rebuild final jobs_snapshot from live dump: data/AI-heavy + constraint signals."""

from __future__ import annotations

import json
import random
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

FINAL = Path(__file__).resolve().parents[1] / "evals" / "data" / "final"
SEED = 20261024
N = 120

DATA_RE = re.compile(
    r"\b(data|analytics|analyst|machine learning|ml engineer|ml ops|mlops|"
    r"artificial intelligence|deep learning|nlp|computer vision|data engineer|"
    r"data scientist|bi engineer|business intelligence|etl|spark|kafka|dbt|"
    r"python|sql|pytorch|tensorflow|tableau|power bi|werkstudent.*(it|data|software|entwick)|"
    r"software engineer|backend|full[\s-]?stack|sre|platform engineer)\b",
    re.I,
)


def blob(j: dict) -> str:
    return " ".join(
        str(j.get(k) or "")
        for k in ("title", "location", "description", "tags", "job_types", "company")
    )


def main() -> None:
    raw = json.loads((FINAL / "live_all_jobs_raw.json").read_text(encoding="utf-8"))
    pool = [j for j in raw if len(j.get("description") or "") >= 40 and DATA_RE.search(blob(j))]
    print(f"raw={len(raw)} dataish_with_desc={len(pool)}")
    rng = random.Random(SEED)

    buckets = {
        "early": [],
        "visa": [],
        "german": [],
        "english": [],
        "berlin": [],
        "london": [],
        "remote": [],
        "other": [],
    }
    for j in pool:
        b = blob(j).lower()
        if re.search(r"werkstudent|working.?student|intern|praktikum|junior|entry.?level|graduate", b):
            buckets["early"].append(j)
        if re.search(r"visa|sponsorship|blue card|eu citizen|relocation", b):
            buckets["visa"].append(j)
        if re.search(r"deutsch|german|englisch c1|flie(?:ss|ß)end", b):
            buckets["german"].append(j)
        if re.search(r"\benglish\b|englisch", b):
            buckets["english"].append(j)
        if "berlin" in b:
            buckets["berlin"].append(j)
        if "london" in b:
            buckets["london"].append(j)
        if j.get("is_remote") in (True, "true", "True", 1, "1") or "remote" in str(j.get("location") or "").lower():
            buckets["remote"].append(j)
        buckets["other"].append(j)

    for k, v in buckets.items():
        print(f"  {k}: {len(v)}")

    quotas = {
        "early": 28,
        "visa": min(20, len(buckets["visa"])),
        "german": 18,
        "english": min(15, len(buckets["english"])),
        "berlin": 15,
        "london": min(10, len(buckets["london"])),
        "remote": 14,
        "other": 20,
    }
    picked: list[dict] = []
    seen: set[str] = set()

    def take(name: str, k: int) -> None:
        pool_b = [x for x in buckets[name] if str(x.get("job_id")) not in seen]
        rng.shuffle(pool_b)
        for j in pool_b[:k]:
            seen.add(str(j["job_id"]))
            picked.append(j)

    for name, k in quotas.items():
        take(name, k)

    rest = [j for j in pool if str(j.get("job_id")) not in seen]
    rng.shuffle(rest)
    for j in rest:
        if len(picked) >= N:
            break
        seen.add(str(j["job_id"]))
        picked.append(j)
    rng.shuffle(picked)
    snap = picked[:N]

    (FINAL / "jobs_snapshot.json").write_text(
        json.dumps(snap, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    meta = {
        "frozen_at": datetime.now(tz=timezone.utc).isoformat(),
        "source": "live_jobs_api_rebuild",
        "live_total_unique": len(raw),
        "dataish_pool": len(pool),
        "n_jobs_snapshot": len(snap),
        "sample_seed": SEED,
        "top_locations": Counter(j.get("location") or "?" for j in snap).most_common(12),
        "note": "NEW live stratified data/AI snapshot — not pilot fixtures",
    }
    (FINAL / "jobs_snapshot_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
