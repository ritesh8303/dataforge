"""v3 step 4: import an exported grades CSV into a label file.

    python -m evals.v3.v3_import_grades evals/data/v3/grades_author.csv --rater author

Writes evals/data/v3/labels_<rater>_v3.json with skill fit, constraint status,
final grade (protocol v2.2) and sensitivity grade (not stated -> min(skill,1)).
"""
from __future__ import annotations

import argparse
import csv
import json
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
V3 = ROOT / "evals" / "data" / "v3"


def final_grades(skill: int, con: str | None, category: str) -> tuple[int, int]:
    if category == "skills":
        return skill, skill
    if con == "met":
        return skill, skill
    if con == "not_stated":
        return 0, min(skill, 1)
    return 0, 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("csv")
    ap.add_argument("--rater", required=True)
    ap.add_argument("--allow-incomplete", action="store_true")
    args = ap.parse_args()
    cats = {q["query_id"]: q["category"] for q in json.loads((V3 / "queries_v3.json").read_text(encoding="utf-8"))}
    labels: dict[str, dict] = {}
    missing, secs = 0, []
    with open(args.csv, encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            cat = cats[r["query_id"]]
            if r["skill_fit"] == "" or (cat != "skills" and r["constraint_status"] == ""):
                missing += 1
                continue
            skill = int(float(r["skill_fit"]))
            con = r["constraint_status"] or None
            final, sens = final_grades(skill, con, cat)
            labels.setdefault(r["query_id"], {})[r["job_id"]] = {
                "skill": skill, "constraint": con, "grade": final, "grade_sensitivity": sens,
            }
            if r.get("seconds"):
                secs.append(float(r["seconds"]))
    if missing and not args.allow_incomplete:
        raise SystemExit(f"{missing} pairs are not fully graded. Finish them or use --allow-incomplete.")
    out = V3 / f"labels_{args.rater}_v3.json"
    out.write_text(json.dumps({"rater": args.rater, "labels": labels}, indent=2), encoding="utf-8")
    n = sum(len(v) for v in labels.values())
    print(f"{n} graded pairs, {missing} missing, median {statistics.median(secs) if secs else 0:.0f}s per pair -> {out.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
