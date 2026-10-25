"""Build a friend-friendly second-rater labeling pack (~10 queries)."""

from __future__ import annotations

import csv
import json
import random
from pathlib import Path

FINAL = Path(__file__).resolve().parent
SEED = 20261024
JOBS_PER_QUERY = 12


def main() -> None:
    labels = json.loads((FINAL / "labels_author.json").read_text(encoding="utf-8"))
    jobs = {str(j["job_id"]): j for j in json.loads((FINAL / "jobs_snapshot.json").read_text(encoding="utf-8"))}
    by: dict[str, list] = {}
    for r in labels:
        by.setdefault(r["category"], []).append(r)

    picked = []
    for cat in ("skills", "seniority", "language", "location", "visa"):
        picked.extend(by[cat][:2])

    rng = random.Random(SEED)
    rows = []
    query_meta = []

    for q in picked:
        grades = q.get("relevance_grades") or {}
        pos_ids = list(grades.keys())
        neg_ids = [jid for jid in jobs if jid not in grades]
        rng.shuffle(pos_ids)
        rng.shuffle(neg_ids)
        chosen = pos_ids[: JOBS_PER_QUERY // 2] + neg_ids[: JOBS_PER_QUERY - min(len(pos_ids), JOBS_PER_QUERY // 2)]
        chosen = chosen[:JOBS_PER_QUERY]
        rng.shuffle(chosen)

        query_meta.append(
            {
                "query_id": q["query_id"],
                "category": q["category"],
                "constraint": q.get("constraint"),
                "dream_role": q.get("dream_role"),
                "resume_excerpt": q.get("resume_excerpt"),
                "location": q.get("location"),
                "n_jobs_to_grade": len(chosen),
            }
        )

        for i, jid in enumerate(chosen, start=1):
            j = jobs[jid]
            desc = (j.get("description") or "").replace("\n", " ").strip()
            if len(desc) > 280:
                desc = desc[:277] + "..."
            rows.append(
                {
                    "query_id": q["query_id"],
                    "category": q["category"],
                    "seeker_profile": q.get("dream_role") or "",
                    "seeker_notes": q.get("resume_excerpt") or "",
                    "extra_rule": q.get("constraint") or "(skills only — no extra rule)",
                    "job_number": i,
                    "job_id": jid,
                    "job_title": j.get("title") or "",
                    "job_company": j.get("company") or "",
                    "job_location": j.get("location") or "",
                    "job_text_short": desc,
                    "your_grade_0_to_3": "",
                    "unclear_constraint_yes_no": "",
                    "optional_comment": "",
                }
            )

    # CSV for Google Sheets / Excel
    csv_path = FINAL / "second_rater_sheet.csv"
    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)

    (FINAL / "second_rater_queries.json").write_text(
        json.dumps(query_meta, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )

    # Human-readable instructions + query list
    instr = FINAL / "SECOND_RATER_PACK.md"
    lines = [
        "# Second-rater labeling pack (DataForge thesis)",
        "",
        "Thank you for helping. This takes about **45–90 minutes**.",
        "",
        "## What to do",
        "",
        "1. Open **`second_rater_sheet.csv`** in Excel or Google Sheets.",
        "2. Read the short rules below once.",
        "3. For each row, grade the job for **that seeker profile**.",
        "4. Do **not** ask the author for their grades while you work.",
        "5. Send the filled sheet back (same file is fine).",
        "",
        "## Grade scale",
        "",
        "| Grade | Meaning |",
        "|------:|---------|",
        "| **0** | Not relevant |",
        "| **1** | Weak / stretch |",
        "| **2** | Good fit |",
        "| **3** | Excellent fit |",
        "",
        "If the ad does **not** clearly say the extra rule (city / language / visa / seniority), put **yes** in `unclear_constraint_yes_no` and keep the grade low or 0 for that rule.",
        "",
        "## Rules (same for every query)",
        "",
        "A job can be a good match only if:",
        "",
        "1. **Skills/role** fit an early-career data / AI / analytics / software-style profile, **and**",
        "2. The **extra rule** for that query holds **when the ad states it**.",
        "",
        "### Extra rules by category",
        "",
        "- **skills** — no extra rule; grade on skills/role only.",
        "- **seniority** — must match the asked level (e.g. Werkstudent / intern / junior). Mid/senior-only ads → **0**.",
        "- **language** — must match English or German as asked. Clear mismatch → **0**.",
        "- **location** — must match city or remote as asked. Clear mismatch → **0**.",
        "- **visa** — seeker needs sponsorship/visa help. “EU citizens only / no sponsorship” → **0**. If visa not mentioned → mark unclear.",
        "",
        "## Queries in this pack (10)",
        "",
    ]
    for q in query_meta:
        lines.append(
            f"- `{q['query_id']}` (**{q['category']}**) — {q['dream_role']} "
            f"| rule: {q['constraint'] or 'none'} | jobs to grade: {q['n_jobs_to_grade']}"
        )
    lines += [
        "",
        "## Columns in the sheet",
        "",
        "- `your_grade_0_to_3` — **fill this** (0, 1, 2, or 3)",
        "- `unclear_constraint_yes_no` — write `yes` or `no`",
        "- `optional_comment` — only if something is confusing",
        "",
        "## Please do not",
        "",
        "- Look up the author’s answers",
        "- Use ChatGPT to invent grades without reading the job text",
        "- Change the seeker profile text",
        "",
        "Thank you!",
    ]
    instr.write_text("\n".join(lines) + "\n", encoding="utf-8")

    # Short email the student can copy
    email = FINAL / "SECOND_RATER_EMAIL.txt"
    email.write_text(
        "\n".join(
            [
                "Subject: Quick favor — grade 10 job-search profiles for my thesis",
                "",
                "Hi,",
                "",
                "Can you help me with a short labeling task for my M.Sc. thesis on DataForge?",
                "",
                "What I need:",
                "- Open the CSV in Google Sheets / Excel",
                "- Read SECOND_RATER_PACK.md (short rules)",
                "- Grade each job 0–3 for that seeker (about 10 profiles × 12 jobs)",
                "- Takes roughly 45–90 minutes",
                "",
                "Please do not ask me for my own grades until you finish.",
                "",
                "Files attached / shared:",
                "- SECOND_RATER_PACK.md",
                "- second_rater_sheet.csv",
                "",
                "Thank you so much!",
                "Ritesh",
                "",
            ]
        ),
        encoding="utf-8",
    )

    print(
        json.dumps(
            {
                "queries": len(picked),
                "rows": len(rows),
                "wrote": [str(csv_path.name), str(instr.name), str(email.name)],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
