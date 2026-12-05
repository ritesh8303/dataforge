"""v3 human validation sample: 350 pairs for you, 150 of them for the second rater.

    python -m evals.v3.v3_build_sample

Draws pairs at random from the frozen pool (70 per query category), so every
method's top-10 is represented in proportion. Writes grading_author_sample.html
and grading_second_sample.html (same blind tool, method never shown).
Grade the sample BEFORE looking at any LLM grades.
"""
from __future__ import annotations

import csv
import json
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from evals.v3.v3_build_pool import TEMPLATE  # noqa: E402

V3 = ROOT / "evals" / "data" / "v3"
SEED = 20261207
PER_CAT_AUTHOR, PER_CAT_SECOND = 70, 30


def write_tool(rater: str, pairs: list[dict], queries: dict, jobs: dict) -> None:
    used = {p["job_id"] for p in pairs}
    payload = {
        "rater": rater,
        "file_id": f"dfv3_{rater}_sample_{len(pairs)}",
        "queries": {p["query_id"]: queries[p["query_id"]] for p in pairs},
        "jobs": {j: {k: jobs[j].get(k, "") for k in ("title", "company", "location", "description", "job_types")} for j in used},
        "pairs": pairs,
        "rubric": (V3 / "RUBRIC_v3.md").read_text(encoding="utf-8"),
    }
    html = TEMPLATE.replace("__DATA__", json.dumps(payload, ensure_ascii=False).replace("</", "<\\/"))
    (V3 / f"grading_{rater}_sample.html").write_text(html, encoding="utf-8")
    with (V3 / f"pairs_{rater}_sample.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["pair_id", "query_id", "job_id", "skill_fit", "constraint_status", "seconds", "rater"])
        for p in pairs:
            w.writerow([p["pair_id"], p["query_id"], p["job_id"], "", "", "", rater])


def main() -> int:
    queries = {q["query_id"]: q for q in json.loads((V3 / "queries_v3.json").read_text(encoding="utf-8"))}
    jobs = {j["job_id"]: j for j in json.loads((V3 / "jobs_snapshot_v3.json").read_text(encoding="utf-8"))}
    pool = list(csv.DictReader((V3 / "pairs_author.csv").open(encoding="utf-8")))
    rng = random.Random(SEED)
    author, second = [], []
    for cat in ("skills", "seniority", "language", "location", "visa"):
        cp = [p for p in pool if queries[p["query_id"]]["category"] == cat]
        s = rng.sample(cp, PER_CAT_AUTHOR)
        author += s
        second += rng.sample(s, PER_CAT_SECOND)
    for lst in (author, second):
        rng.shuffle(lst)
        lst.sort(key=lambda p: p["query_id"])  # group by query: read each query once
    clean = lambda L: [{"pair_id": p["pair_id"], "query_id": p["query_id"], "job_id": p["job_id"]} for p in L]  # noqa: E731
    write_tool("author", clean(author), queries, jobs)
    write_tool("second", clean(second), queries, jobs)
    print(f"author sample: {len(author)} pairs; second-rater sample: {len(second)} pairs (subset of the author sample)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
