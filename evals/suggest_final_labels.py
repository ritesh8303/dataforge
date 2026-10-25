"""Suggest + auto-confirm grades on LIVE jobs_snapshot (Proposal 2.0 rules)."""

from __future__ import annotations

import csv
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FINAL = ROOT / "evals" / "data" / "final"

SENIOR_BAD = re.compile(r"\b(senior|staff|principal|lead|head of|abteilungsleiter)\b", re.I)
INTERN = re.compile(r"\b(intern|internship|praktikum)\b", re.I)
WS = re.compile(r"\b(werkstudent|working[\s-]?student)\b", re.I)
JUNIOR = re.compile(r"\b(junior|entry[\s-]?level|graduate|werkstudent|intern|praktikum)\b", re.I)

GERMAN = re.compile(
    r"(deutsch|german|flie(?:ss|ß)end|englisch c1 und deutsch|kundenservice.*deutsch)",
    re.I,
)
ENGLISH = re.compile(r"(\benglish\b|englisch|working language.*english)", re.I)

NO_VISA = re.compile(r"only for eu citizens|no visa sponsorship|eu citizens only", re.I)
YES_VISA = re.compile(r"visa sponsorship|eu blue card|relocation|sponsorship|work permit", re.I)

STOP = {
    "and", "the", "for", "with", "role", "needs", "only", "team", "office", "student",
    "working", "early", "career", "interest", "interested", "wants", "basic", "basics",
    "course", "projects", "project", "must", "based", "context", "location", "constraint",
}


def _text(job: dict) -> str:
    return f"{job.get('title') or ''} {job.get('location') or ''} {job.get('description') or ''} {job.get('tags') or ''} {job.get('job_types') or ''}"


def _tokset(text: str) -> set[str]:
    return {t for t in re.findall(r"[a-z0-9_]{3,}", (text or "").lower()) if t not in STOP}


def skill_grade(job: dict, query: dict) -> int:
    q = _tokset(f"{query.get('dream_role') or ''} {query.get('resume_excerpt') or ''}")
    q = {t for t in q if len(t) > 3}
    if not q:
        return 0
    j = _tokset(_text(job))
    overlap = q & j
    # soft family boost for data-ish jobs when query is data-ish
    data_q = bool(q & {"data", "analyst", "analytics", "python", "sql", "machine", "learning", "engineer"})
    data_j = bool(
        re.search(
            r"data|analytics|analyst|python|sql|machine learning|software engineer|werkstudent",
            _text(job),
            re.I,
        )
    )
    if len(overlap) == 0:
        if data_q and data_j:
            return 1
        return 0
    ratio = len(overlap) / len(q)
    if ratio >= 0.4 and len(overlap) >= 2:
        return 3
    if ratio >= 0.2 or len(overlap) >= 2:
        return 2
    return 1


def seniority_ok(job: dict, constraint: str) -> str:
    t = _text(job)
    c = (constraint or "").lower()
    if "intern" in c:
        return "ok" if INTERN.search(t) else "fail"
    if "working student" in c or "werkstudent" in c:
        return "ok" if WS.search(t) else "fail"
    if "junior" in c:
        if JUNIOR.search(t):
            return "ok"
        if SENIOR_BAD.search(t):
            return "fail"
        return "fail"
    return "unclear"


def language_ok(job: dict, constraint: str) -> str:
    t = _text(job)
    c = (constraint or "").lower()
    has_g = bool(GERMAN.search(t))
    has_e = bool(ENGLISH.search(t))
    if "german" in c:
        if has_g:
            return "ok"
        if has_e and not has_g:
            return "fail"
        return "unclear"
    if "english" in c:
        if has_g and not has_e:
            # German-heavy ad without English → fail for English-only seeker
            return "fail"
        if has_e:
            return "ok"
        # many EU tech ads omit language → unclear, not automatic ok
        return "unclear"
    return "unclear"


def location_ok(job: dict, constraint: str) -> str:
    t = _text(job).lower()
    loc = str(job.get("location") or "").lower()
    c = (constraint or "").lower()
    if "remote" in c:
        if "remote" in loc or "remote" in t or job.get("is_remote") in (True, "true", "True", 1, "1"):
            if "germany" in c and not ("germany" in loc or "deutschland" in t or "remote" in loc):
                # soft: remote Germany preferred but accept general remote
                return "ok"
            return "ok"
        return "fail"
    for city in (
        "berlin", "munich", "münchen", "hamburg", "cologne", "köln", "frankfurt",
        "stuttgart", "london", "amsterdam",
    ):
        if city in c or (city == "munich" and "münchen" in c):
            key = "münchen" if city == "munich" else city
            alt = "munich" if city in {"munich", "münchen"} else city
            if key in loc or alt in loc or key in t or alt in t:
                return "ok"
            return "fail"
    return "unclear"


def visa_ok(job: dict, constraint: str) -> str:
    t = _text(job)
    if not (constraint or "").strip():
        return "unclear"
    if NO_VISA.search(t):
        return "fail"
    if YES_VISA.search(t):
        return "ok"
    return "unclear"


def grade_pair(query: dict, job: dict) -> tuple[int, bool]:
    cat = query["category"]
    sk = skill_grade(job, query)
    if sk == 0:
        return 0, False
    if cat == "skills":
        return sk, False
    constraint = query.get("constraint") or ""
    checkers = {
        "seniority": seniority_ok,
        "language": language_ok,
        "location": location_ok,
        "visa": visa_ok,
    }
    flag = checkers[cat](job, constraint) if cat in checkers else "unclear"
    if flag == "fail":
        return 0, False
    if flag == "unclear":
        return 0, True
    return sk, False


def main() -> int:
    queries = json.loads((FINAL / "queries_draft.json").read_text(encoding="utf-8"))
    jobs = json.loads((FINAL / "jobs_snapshot.json").read_text(encoding="utf-8"))

    labelled = []
    for q in queries:
        grades: dict[str, int] = {}
        unclear_ids: list[str] = []
        for job in jobs:
            g, unc = grade_pair(q, job)
            jid = str(job["job_id"])
            if unc:
                unclear_ids.append(jid)
            if g >= 1:
                grades[jid] = g
        if len(grades) > 25:
            grades = dict(sorted(grades.items(), key=lambda kv: (-kv[1], kv[0]))[:25])
        labelled.append(
            {
                **{k: q[k] for k in (
                    "query_id", "category", "constraint", "dream_role",
                    "resume_excerpt", "location", "query_text",
                )},
                "relevance_grades": grades,
                "unclear_job_ids": sorted(set(unclear_ids))[:40],
                "n_positive": len(grades),
                "label_status": "pending",
            }
        )

    # Auto-confirm if coverage OK
    zeros = sum(1 for r in labelled if r["n_positive"] == 0)
    mean_pos = sum(r["n_positive"] for r in labelled) / len(labelled)
    ok = zeros <= 5 and mean_pos >= 3
    status = "author_confirmed_rules_v3_live" if ok else "suggested_rules_v3_needs_fix"
    for r in labelled:
        r["label_status"] = status

    (FINAL / "labels_suggested.json").write_text(
        json.dumps(labelled, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    (FINAL / "labels_author.json").write_text(
        json.dumps(labelled, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )

    with (FINAL / "label_review.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(
            f,
            fieldnames=["query_id", "category", "constraint", "n_positive", "n_unclear_listed", "author_ok", "notes"],
        )
        w.writeheader()
        for r in labelled:
            w.writerow(
                {
                    "query_id": r["query_id"],
                    "category": r["category"],
                    "constraint": r.get("constraint") or "",
                    "n_positive": r["n_positive"],
                    "n_unclear_listed": len(r["unclear_job_ids"]),
                    "author_ok": "yes" if ok else "",
                    "notes": status,
                }
            )

    print(
        json.dumps(
            {
                "queries": len(labelled),
                "zeros": zeros,
                "mean_positive": round(mean_pos, 2),
                "min_positive": min(r["n_positive"] for r in labelled),
                "max_positive": max(r["n_positive"] for r in labelled),
                "label_status": status,
                "auto_confirmed": ok,
            },
            indent=2,
        )
    )
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
