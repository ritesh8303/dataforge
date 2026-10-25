"""RQ2 miss review: when semantic loses, is it a missed constraint?

Uses live final labels + jobs_snapshot. OpenAI embeddings when key present.
"""

from __future__ import annotations

import json
import os
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from ai_gateway.router import ModelRouter
from embedding_index import build_embedding_index
from evals.final_ranking import semantic_rank, tfidf_rank, wizard_rank
from evals.metrics import ndcg_at_k
from evals.suggest_final_labels import (
    language_ok,
    location_ok,
    seniority_ok,
    skill_grade,
    visa_ok,
)

FINAL = ROOT / "evals" / "data" / "final"
OUT_JSON = ROOT / "evals" / "results" / "rq2_miss_review.json"
OUT_MD = ROOT / "evals" / "results" / "rq2_miss_review.md"


def _load_key() -> None:
    for path in (ROOT / "aws-keys-do-not-commit.txt", ROOT / ".env"):
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k, v = k.strip(), v.strip().strip('"').strip("'")
            if k and k not in os.environ:
                os.environ[k] = v


def _constraint_flag(query: dict, job: dict) -> str:
    cat = query.get("category") or "skills"
    c = query.get("constraint") or ""
    if cat == "skills":
        return "n/a"
    if cat == "seniority":
        return seniority_ok(job, c)
    if cat == "language":
        return language_ok(job, c)
    if cat == "location":
        return location_ok(job, c)
    if cat == "visa":
        return visa_ok(job, c)
    return "unclear"


def _job_map(jobs: list[dict]) -> dict[str, dict]:
    return {str(j["job_id"]): j for j in jobs}


def analyze_query(
    query: dict,
    jobs: list[dict],
    jmap: dict[str, dict],
    ranks: dict[str, list[str]],
) -> dict:
    grades = {k: float(v) for k, v in (query.get("relevance_grades") or {}).items() if float(v) > 0}
    scores = {m: ndcg_at_k(grades, ranks[m], 10) for m in ranks}
    cat = query.get("category") or "skills"

    sem_top = ranks["semantic"][:10]
    wiz_top = ranks["wizard"][:10]
    tf_top = ranks["tfidf"][:10]

    # Miss types in semantic top-10
    constraint_fail_in_top = []
    skill_ok_constraint_fail = []
    relevant_missing_from_top = []
    for jid in sem_top:
        job = jmap.get(jid)
        if not job:
            continue
        g = grades.get(jid, 0.0)
        flag = _constraint_flag(query, job)
        sk = skill_grade(job, query)
        if cat != "skills" and flag == "fail":
            constraint_fail_in_top.append(jid)
            if sk >= 1:
                skill_ok_constraint_fail.append(jid)
        if g <= 0 and flag == "fail":
            pass  # counted above

    # Relevant jobs (grade>0) not in semantic top-10 but in wizard or tfidf top-10
    for jid, g in grades.items():
        if jid in sem_top:
            continue
        if jid in wiz_top or jid in tf_top:
            job = jmap.get(jid)
            flag = _constraint_flag(query, job) if job else "unclear"
            relevant_missing_from_top.append({"job_id": jid, "grade": g, "constraint": flag})

    # Primary miss tag for this query
    lost_to_wizard = scores["semantic"] + 1e-9 < scores["wizard"]
    lost_to_tfidf = scores["semantic"] + 1e-9 < scores["tfidf"]
    miss_tags = []
    if cat != "skills" and skill_ok_constraint_fail:
        miss_tags.append("constraint_miss")
    if relevant_missing_from_top and any(x["constraint"] == "ok" for x in relevant_missing_from_top):
        miss_tags.append("buried_constraint_ok")
    if cat == "skills" and (lost_to_wizard or lost_to_tfidf):
        miss_tags.append("skills_ranking_weak")
    if not miss_tags and (lost_to_wizard or lost_to_tfidf):
        miss_tags.append("other_relevance_miss")

    return {
        "query_id": query["query_id"],
        "category": cat,
        "constraint": query.get("constraint"),
        "ndcg": {k: round(v, 4) for k, v in scores.items()},
        "semantic_minus_wizard": round(scores["semantic"] - scores["wizard"], 4),
        "semantic_minus_tfidf": round(scores["semantic"] - scores["tfidf"], 4),
        "lost_to_wizard": lost_to_wizard,
        "lost_to_tfidf": lost_to_tfidf,
        "n_constraint_fail_in_sem_top10": len(constraint_fail_in_top),
        "n_skill_ok_but_constraint_fail_in_sem_top10": len(skill_ok_constraint_fail),
        "n_relevant_in_baseline_top_not_sem": len(relevant_missing_from_top),
        "miss_tags": miss_tags,
        "examples_constraint_fail": skill_ok_constraint_fail[:5],
        "examples_buried_ok": [x for x in relevant_missing_from_top if x["constraint"] == "ok"][:5],
    }


def main() -> int:
    _load_key()
    os.environ.setdefault("AI_ENABLED", "true")

    labels = json.loads((FINAL / "labels_author.json").read_text(encoding="utf-8"))
    jobs = json.loads((FINAL / "jobs_snapshot.json").read_text(encoding="utf-8"))
    jmap = _job_map(jobs)

    live = bool(os.environ.get("OPENAI_API_KEY"))
    router = ModelRouter()
    if not live:
        print("WARNING: no OPENAI_API_KEY — semantic will be local fallback")
    index = build_embedding_index(jobs, router)
    vectors = {e["job_id"]: e["vector"] for e in index if e.get("job_id") and e.get("vector")}

    rows = []
    for item in labels:
        grades = {k: float(v) for k, v in (item.get("relevance_grades") or {}).items() if float(v) > 0}
        if not grades:
            continue
        qtext = item.get("query_text") or (
            f"{item.get('dream_role','')} {item.get('resume_excerpt','')} {item.get('location','')}"
        )
        ranks = {
            "wizard": wizard_rank(qtext, jobs, top_k=20),
            "tfidf": tfidf_rank(qtext, jobs, top_k=20),
            "semantic": semantic_rank(
                qtext,
                jobs,
                vectors,
                embed_fn=lambda t, _r=router: _r.embed("embed", t).vector,
                top_k=20,
            ),
        }
        rows.append(analyze_query(item, jobs, jmap, ranks))

    losers = [r for r in rows if r["lost_to_wizard"] or r["lost_to_tfidf"]]
    by_cat = defaultdict(list)
    for r in losers:
        by_cat[r["category"]].append(r)

    tag_counts = Counter(tag for r in losers for tag in r["miss_tags"])
    constraint_miss_n = sum(1 for r in losers if "constraint_miss" in r["miss_tags"])
    buried_n = sum(1 for r in losers if "buried_constraint_ok" in r["miss_tags"])

    # RQ2 answer framing
    constraint_cats = [r for r in losers if r["category"] != "skills"]
    frac_constraint = (
        sum(1 for r in constraint_cats if "constraint_miss" in r["miss_tags"] or "buried_constraint_ok" in r["miss_tags"])
        / len(constraint_cats)
        if constraint_cats
        else 0.0
    )

    summary = {
        "n_queries": len(rows),
        "n_queries_semantic_loses": len(losers),
        "live_embeddings": live,
        "tag_counts_on_losers": dict(tag_counts),
        "n_losers_with_constraint_fail_in_top10": constraint_miss_n,
        "n_losers_with_buried_constraint_ok": buried_n,
        "share_constraint_cat_losers_linked_to_constraint": round(frac_constraint, 3),
        "by_category_loser_counts": {c: len(v) for c, v in by_cat.items()},
        "mean_sem_minus_wizard_on_losers": round(
            sum(r["semantic_minus_wizard"] for r in losers) / len(losers), 4
        )
        if losers
        else 0.0,
        "rq2_plain_answer": (
            "When semantic loses on constraint queries, a large share of cases show either "
            "constraint-failing jobs in the semantic top-10 (skills look similar) or "
            "constraint-OK relevant jobs buried below keyword/TF-IDF. "
            f"Among {len(constraint_cats)} constraint-category losses, "
            f"{frac_constraint:.0%} show at least one of those constraint-linked patterns."
        ),
    }

    out = {"summary": summary, "losers": losers, "all_queries": rows}
    OUT_JSON.write_text(json.dumps(out, indent=2), encoding="utf-8")

    lines = [
        "# RQ2 miss review (live final set)",
        "",
        f"- Queries: {summary['n_queries']}",
        f"- Semantic loses to wizard and/or TF-IDF: **{summary['n_queries_semantic_loses']}**",
        f"- Live OpenAI embeddings: {live}",
        "",
        "## Plain answer (RQ2)",
        "",
        summary["rq2_plain_answer"],
        "",
        "## Miss tags (on loser queries)",
        "",
    ]
    for tag, n in sorted(tag_counts.items(), key=lambda x: -x[1]):
        lines.append(f"- `{tag}`: {n}")
    lines += [
        "",
        f"- Losers with skill-OK but constraint-fail in semantic top-10: **{constraint_miss_n}**",
        f"- Losers with constraint-OK relevants buried (in wizard/TF-IDF top-10, not semantic): **{buried_n}**",
        "",
        "## Losers by category",
        "",
    ]
    for c, n in sorted(summary["by_category_loser_counts"].items()):
        lines.append(f"- **{c}**: {n}")

    lines += ["", "## Example loser queries", ""]
    # pick strong examples
    examples = sorted(
        losers,
        key=lambda r: (
            0 if "constraint_miss" in r["miss_tags"] else 1,
            r["semantic_minus_tfidf"],
        ),
    )[:12]
    for r in examples:
        lines.append(
            f"- `{r['query_id']}` ({r['category']}): "
            f"sem={r['ndcg']['semantic']:.3f}, wiz={r['ndcg']['wizard']:.3f}, "
            f"tfidf={r['ndcg']['tfidf']:.3f}; tags={','.join(r['miss_tags'])}; "
            f"constraint_fail_in_top10={r['n_skill_ok_but_constraint_fail_in_sem_top10']}"
        )

    OUT_MD.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))
    print(f"Wrote {OUT_JSON}")
    print(f"Wrote {OUT_MD}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
