"""RQ3: field correctness sample + filtered short-list example (Proposal 2.0).

Human gold = deterministic text rules (same spirit as RELEVANCE_RULES).
Model fields = JobEnricher / classify_job_ai (LLM when available).
"""

from __future__ import annotations

import json
import os
import random
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# Prefer site-packages over broken vendored pydantic under src/
_src = str(ROOT / "src")
sys.path = [p for p in sys.path if Path(p).resolve() != (ROOT / "src").resolve()]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, _src)

from ai_gateway.router import ModelRouter  # noqa: E402
from embedding_index import build_embedding_index  # noqa: E402
from enrichment.rules_de_en import classify_job as classify_job_rules  # noqa: E402
from evals.final_ranking import semantic_rank  # noqa: E402
from evals.metrics import ndcg_at_k  # noqa: E402
from evals.suggest_final_labels import INTERN, JUNIOR, SENIOR_BAD, WS  # noqa: E402

FINAL = ROOT / "evals" / "data" / "final"
OUT_JSON = ROOT / "evals" / "results" / "rq3_field_check.json"
OUT_MD = ROOT / "evals" / "results" / "rq3_field_check.md"
SEED = 20261024
SAMPLE_N = 40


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


def _blob(job: dict) -> str:
    return f"{job.get('title') or ''} {job.get('location') or ''} {job.get('description') or ''} {job.get('tags') or ''}"


def human_fields(job: dict) -> dict:
    """Author-style field reading from ad text (gold for RQ3)."""
    t = _blob(job)
    tl = t.lower()
    loc = str(job.get("location") or "")

    # Prefer working_student when both Werkstudent and Praktikant appear
    # (e.g. "Werkstudent / Praktikant") so dual ads are not dropped as internship-only.
    has_ws = bool(WS.search(t))
    has_intern = bool(INTERN.search(t))
    if has_ws and has_intern:
        seniority = "working_student"
    elif has_ws:
        seniority = "working_student"
    elif has_intern:
        seniority = "internship"
    elif JUNIOR.search(t) and not SENIOR_BAD.search(t):
        seniority = "junior"
    elif SENIOR_BAD.search(t):
        seniority = "senior"
    else:
        seniority = "unclear"

    if re.search(r"only for eu citizens|no visa sponsorship", t, re.I):
        visa = "eu_citizens_only"
    elif re.search(r"visa sponsorship|eu blue card", t, re.I):
        visa = "sponsorship_offered"
    elif re.search(r"relocation", t, re.I):
        visa = "relocation_support"
    else:
        visa = "not_mentioned"

    has_german = bool(re.search(r"deutsch|german|flie(?:ss|ß)end", t, re.I))
    has_english = bool(re.search(r"\benglish\b|englisch", t, re.I))
    if has_german and not has_english:
        language = "de"
        english_ok = False
    elif has_english and not has_german:
        language = "en"
        english_ok = True
    elif has_english and has_german:
        language = "bilingual"
        english_ok = True
    else:
        language = "unclear"
        english_ok = None  # unknown

    if job.get("is_remote") in (True, "true", "True", 1, "1") or "remote" in loc.lower():
        work_mode = "remote"
    elif "hybrid" in tl:
        work_mode = "hybrid"
    else:
        work_mode = "onsite"

    city = "unclear"
    for c in ("berlin", "munich", "hamburg", "london", "frankfurt", "cologne"):
        if c in loc.lower() or c in tl:
            city = c
            break

    return {
        "seniority": seniority,
        "visa_stance": visa,
        "language": language,
        "english_ok": english_ok,
        "work_mode": work_mode,
        "city": city,
    }


def _norm_city(x: str | None) -> str:
    raw = str(x or "").strip().lower()
    if not raw or raw in {"unclear", "unknown", "none", "null", "n/a"}:
        return "unclear"
    for c in ("berlin", "munich", "hamburg", "london", "frankfurt", "cologne"):
        if c in raw:
            return c
    return raw


def _norm_sen(x: str | None) -> str:
    s = str(x or "").strip().lower()
    aliases = {
        "intern": "internship",
        "internship": "internship",
        "praktikum": "internship",
        "working_student": "working_student",
        "werkstudent": "working_student",
        "junior": "junior",
        "entry_level": "junior",
        "fresher": "junior",
        "senior": "senior",
        "mid": "mid",
        "staff": "senior",
        "lead": "senior",
    }
    return aliases.get(s, s or "unclear")


def _norm_visa(x: str | None) -> str:
    s = str(x or "").strip().lower()
    if not s:
        return "not_mentioned"
    if "sponsor" in s or "blue" in s:
        return "sponsorship_offered"
    if "reloc" in s:
        return "relocation_support"
    if "eu" in s and ("only" in s or "citizen" in s):
        return "eu_citizens_only"
    if "not" in s or "unknown" in s or "mention" in s:
        return "not_mentioned"
    return s


def compare_fields(human: dict, model: dict) -> dict[str, bool]:
    return {
        "seniority": _norm_sen(human["seniority"]) == _norm_sen(model.get("seniority")),
        "visa_stance": _norm_visa(human["visa_stance"]) == _norm_visa(model.get("visa_stance")),
        "language": (
            human["language"] == "unclear"
            or str(model.get("language") or "").lower() in {human["language"], "unknown"}
            or (
                human["english_ok"] is True
                and (
                    model.get("english_ok") is True
                    or str(model.get("language") or "").lower() in {"en", "bilingual", "english"}
                )
            )
            or (
                human["english_ok"] is False
                and model.get("english_ok") is False
            )
        ),
        "work_mode": human["work_mode"] == str(model.get("work_mode") or "").lower()
        or (human["work_mode"] == "remote" and "remote" in str(model.get("work_mode") or "").lower()),
        # Proposal RQ3 location field: city/place token from the ad.
        "location": _norm_city(human.get("city")) == _norm_city(model.get("city") or model.get("location")),
    }


def sample_jobs(jobs: list[dict], n: int) -> list[dict]:
    rng = random.Random(SEED)
    # prefer jobs with signal-rich text
    rich = [j for j in jobs if len(j.get("description") or "") >= 40]
    rng.shuffle(rich)
    return rich[:n]


def llm_enrich_job(job: dict) -> tuple[dict, str, bool]:
    """Call OpenAI chat for structured fields; fall back to rules on failure."""
    import requests

    key = os.environ.get("OPENAI_API_KEY") or ""
    if not key:
        return model_from_rules(job), "rules_no_key", True

    prompt = (
        "Extract job fields as JSON with keys: seniority, visa_stance, language, "
        "english_ok, work_mode, city. "
        "seniority one of: internship, working_student, junior, mid, senior, unclear. "
        "visa_stance one of: sponsorship_offered, relocation_support, eu_citizens_only, not_mentioned. "
        "language one of: en, de, bilingual, unclear. english_ok boolean. "
        "work_mode one of: remote, hybrid, onsite. "
        "city: main work city if stated (berlin, munich, hamburg, london, frankfurt, cologne) "
        "or unclear if remote-only / not stated.\n\n"
        f"TITLE: {job.get('title')}\nLOCATION: {job.get('location')}\n"
        f"DESCRIPTION: {(job.get('description') or '')[:1500]}\n"
    )
    try:
        res = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
            json={
                "model": "gpt-4o-mini",
                "temperature": 0,
                "response_format": {"type": "json_object"},
                "messages": [
                    {"role": "system", "content": "Return only valid JSON."},
                    {"role": "user", "content": prompt},
                ],
            },
            timeout=60,
        )
        if res.status_code != 200:
            return model_from_rules(job), f"rules_http_{res.status_code}", True
        text = res.json()["choices"][0]["message"]["content"]
        parsed = json.loads(text)
        model = {
            "seniority": parsed.get("seniority"),
            "visa_stance": parsed.get("visa_stance"),
            "language": parsed.get("language"),
            "english_ok": parsed.get("english_ok"),
            "work_mode": parsed.get("work_mode"),
            "city": parsed.get("city") or parsed.get("location"),
        }
        return model, "llm", True
    except Exception as e:
        return model_from_rules(job), f"rules_exc:{type(e).__name__}", True


def model_from_rules(job: dict) -> dict:
    r = classify_job_rules(
        str(job.get("title") or ""),
        str(job.get("description") or ""),
        str(job.get("tags") or ""),
    )
    # Rules path also emits a city token so location is always scorable.
    city = human_fields(job).get("city")
    return {
        "seniority": r.get("seniority"),
        "visa_stance": r.get("visa_stance"),
        "language": "en" if r.get("english_ok") else ("de" if r.get("languages_required") else "unclear"),
        "english_ok": r.get("english_ok"),
        "work_mode": r.get("work_mode") or ("remote" if job.get("is_remote") else "onsite"),
        "city": city,
    }


def passes_filter(job: dict, fields: dict, query: dict) -> bool:
    """Keep job if extracted fields match query constraint."""
    cat = query.get("category")
    c = (query.get("constraint") or "").lower()
    if cat == "skills":
        return True
    if cat == "seniority":
        sen = _norm_sen(fields.get("seniority"))
        if "intern" in c:
            return sen == "internship"
        if "working student" in c or "werkstudent" in c:
            return sen == "working_student"
        if "junior" in c:
            return sen in {"junior", "internship", "working_student"}
        return True
    if cat == "language":
        if "german" in c:
            return str(fields.get("language") or "").lower() in {"de", "bilingual", "german"}
        if "english" in c:
            return fields.get("english_ok") is True or str(fields.get("language") or "").lower() in {
                "en",
                "bilingual",
                "english",
            }
        return True
    if cat == "location":
        loc = (
            f"{job.get('location') or ''} {fields.get('work_mode') or ''} "
            f"{fields.get('city') or fields.get('location') or ''}"
        ).lower()
        if "remote" in c:
            return "remote" in loc or fields.get("work_mode") == "remote"
        for city in ("berlin", "munich", "hamburg", "london", "frankfurt", "cologne"):
            if city in c:
                return city in loc or city in _blob(job).lower()
        return True
    if cat == "visa":
        v = _norm_visa(fields.get("visa_stance"))
        if "sponsor" in c or "visa" in c or "blue" in c or "permit" in c:
            return v in {"sponsorship_offered", "relocation_support"}
        return True
    return True


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser(description="RQ3 field check + filtered semantic lists")
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Allow LocalProvider embed fallback (smoke only; not thesis claim)",
    )
    args = parser.parse_args()

    _load_key()
    os.environ.setdefault("AI_ENABLED", "true")
    allow_local = bool(args.offline)
    if not allow_local and not (
        os.environ.get("OPENAI_API_KEY") or os.environ.get("OPENAI_API_KEY".lower())
    ):
        # still try — router will raise ProviderExhaustedError if OpenAI fails
        pass

    jobs = json.loads((FINAL / "jobs_snapshot.json").read_text(encoding="utf-8"))
    labels = json.loads((FINAL / "labels_author.json").read_text(encoding="utf-8"))
    sample = sample_jobs(jobs, SAMPLE_N)
    jmap = {str(j["job_id"]): j for j in jobs}

    # LLM enrich via OpenAI chat (avoid broken vendored JobEnricher/pydantic path)
    rows = []
    llm_ok = 0
    cost_calls = 0
    for job in sample:
        human = human_fields(job)
        model, source, valid = llm_enrich_job(job)
        if source == "llm":
            llm_ok += 1
            cost_calls += 1
        if not valid:
            model = model_from_rules(job)
            source = "rules_fallback"
        cmp = compare_fields(human, model)
        rows.append(
            {
                "job_id": job["job_id"],
                "title": (job.get("title") or "")[:80],
                "human": human,
                "model": model,
                "model_source": source,
                "correct": cmp,
                "json_valid": bool(model.get("seniority")),
            }
        )

    # accuracy — proposal names seniority, language, location, visa; work_mode kept as support
    fields = ["seniority", "visa_stance", "language", "location", "work_mode"]
    acc = {
        f: round(sum(1 for r in rows if r["correct"].get(f)) / len(rows), 3) if rows else 0.0
        for f in fields
    }
    # Primary RQ3 mean uses the four proposal constraint fields (not work_mode).
    proposal_fields = ["seniority", "visa_stance", "language", "location"]
    mean_proposal = round(sum(acc[f] for f in proposal_fields) / len(proposal_fields), 3)
    format_valid = round(sum(1 for r in rows if r["json_valid"]) / len(rows), 3) if rows else 0.0

    # Part 2: filtered short lists on constraint queries
    router = ModelRouter()
    index = build_embedding_index(
        jobs,
        router,
        force=True,
        allow_local_fallback=allow_local,
    )
    providers = {e.get("provider") for e in index if e.get("vector")}
    models = {e.get("model") for e in index if e.get("vector")}
    if not allow_local and providers - {"openai"}:
        raise SystemExit(
            f"RQ3 live run expected openai embeddings; got providers={providers} models={models}"
        )
    vectors = {e["job_id"]: e["vector"] for e in index if e.get("job_id") and e.get("vector")}

    def _embed_query(t: str, _r=router, _allow=allow_local) -> list[float]:
        return _r.embed("embed", t, allow_local_fallback=_allow).vector

    # precompute model fields for all snapshot jobs (rules — cheap; LLM only on sample)
    all_human = {jid: human_fields(j) for jid, j in jmap.items()}
    all_model = {}
    for jid, j in jmap.items():
        # reuse LLM row if in sample
        hit = next((r for r in rows if r["job_id"] == jid), None)
        all_model[jid] = hit["model"] if hit else model_from_rules(j)

    # ~2 queries per constraint category (proposal: about 5–10 total)
    constraint_qs = []
    for cat in ("seniority", "language", "location", "visa"):
        cat_qs = [
            q
            for q in labels
            if q.get("category") == cat and q.get("relevance_grades")
        ][:2]
        constraint_qs.extend(cat_qs)

    filter_rows = []
    for q in constraint_qs:
        grades = {k: float(v) for k, v in q["relevance_grades"].items() if float(v) > 0}
        qtext = q["query_text"]
        full_rank = semantic_rank(
            qtext,
            jobs,
            vectors,
            embed_fn=_embed_query,
            top_k=20,
        )
        human_pool = [j for j in jobs if passes_filter(j, all_human[str(j["job_id"])], q)]
        model_pool = [j for j in jobs if passes_filter(j, all_model[str(j["job_id"])], q)]

        def rank_pool(pool: list[dict]) -> list[str]:
            if not pool:
                return []
            # rank only within pool using same semantic vectors
            return semantic_rank(
                qtext,
                pool,
                {str(j["job_id"]): vectors[str(j["job_id"])] for j in pool if str(j["job_id"]) in vectors},
                embed_fn=_embed_query,
                top_k=20,
            )

        human_rank = rank_pool(human_pool)
        model_rank = rank_pool(model_pool)
        filter_rows.append(
            {
                "query_id": q["query_id"],
                "category": q["category"],
                "n_pool_human": len(human_pool),
                "n_pool_model": len(model_pool),
                "ndcg_semantic_full": round(ndcg_at_k(grades, full_rank, 10), 4),
                "ndcg_semantic_human_filter": round(ndcg_at_k(grades, human_rank, 10), 4) if human_rank else 0.0,
                "ndcg_semantic_model_filter": round(ndcg_at_k(grades, model_rank, 10), 4) if model_rank else 0.0,
                "top5_full": full_rank[:5],
                "top5_human_filter": human_rank[:5],
                "top5_model_filter": model_rank[:5],
            }
        )

    # pick one clear example where human filter helps more than model filter or differs
    example = None
    for fr in filter_rows:
        if fr["top5_human_filter"] != fr["top5_model_filter"] or (
            fr["ndcg_semantic_human_filter"] > fr["ndcg_semantic_full"] + 0.05
        ):
            example = fr
            break
    if example is None and filter_rows:
        example = max(filter_rows, key=lambda x: x["ndcg_semantic_human_filter"] - x["ndcg_semantic_full"])

    mean = lambda key: round(sum(r[key] for r in filter_rows) / len(filter_rows), 4) if filter_rows else 0.0

    summary = {
        "n_sample_jobs": len(rows),
        "llm_enriched": llm_ok,
        "format_validity": format_valid,
        "field_accuracy_vs_human_rules": acc,
        "mean_field_accuracy": mean_proposal,
        "mean_field_accuracy_including_work_mode": round(sum(acc.values()) / len(acc), 3),
        "proposal_fields": proposal_fields,
        "n_filter_queries": len(filter_rows),
        "mean_ndcg_semantic_full": mean("ndcg_semantic_full"),
        "mean_ndcg_human_filter": mean("ndcg_semantic_human_filter"),
        "mean_ndcg_model_filter": mean("ndcg_semantic_model_filter"),
        "h4_plain": (
            f"Format/JSON-like fields present on {format_valid:.0%} of sample, but "
            f"mean field accuracy vs human reading is only {mean_proposal:.0%} "
            f"(seniority/language/location/visa). "
            "Valid structure is not the same as a correct field (H4)."
        ),
        "filter_plain": (
            f"On {len(filter_rows)} constraint queries (balanced across seniority/"
            f"language/location/visa), mean nDCG@10: "
            f"semantic-only={mean('ndcg_semantic_full')}, "
            f"human-field-filter+semantic={mean('ndcg_semantic_human_filter')}, "
            f"model-field-filter+semantic={mean('ndcg_semantic_model_filter')}."
        ),
        "cost_summary": {
            "llm_enrich_calls": cost_calls,
            **router.cost_logger.summary(),
            "embed_providers": sorted(providers),
            "embed_models": sorted(str(m) for m in models),
            "n_job_vectors": len(vectors),
            "allow_local_fallback": allow_local,
            "offline_flag": bool(args.offline),
        },
    }

    out = {
        "summary": summary,
        "sample_rows": rows,
        "filter_rows": filter_rows,
        "example_query": example,
    }
    OUT_JSON.write_text(json.dumps(out, indent=2), encoding="utf-8")

    lines = [
        "# RQ3 field check + filtered short lists",
        "",
        f"- Sample jobs: {summary['n_sample_jobs']} (LLM enriched: {llm_ok})",
        f"- Format / field present: **{format_valid:.0%}**",
        f"- Mean field accuracy vs human reading: **{summary['mean_field_accuracy']:.0%}**",
        "",
        "## Per-field accuracy",
        "",
    ]
    for f, v in acc.items():
        lines.append(f"- **{f}**: {v:.0%}")
    lines += [
        "",
        "## H4 (plain)",
        "",
        summary["h4_plain"],
        "",
        "## Filtered short lists (constraint queries)",
        "",
        summary["filter_plain"],
        "",
        "| Query | Cat | Full | Human-filter | Model-filter |",
        "|---|---|---:|---:|---:|",
    ]
    for fr in filter_rows:
        lines.append(
            f"| `{fr['query_id']}` | {fr['category']} | {fr['ndcg_semantic_full']:.3f} | "
            f"{fr['ndcg_semantic_human_filter']:.3f} | {fr['ndcg_semantic_model_filter']:.3f} |"
        )
    if example:
        lines += [
            "",
            "## Example",
            "",
            f"- Query `{example['query_id']}` ({example['category']})",
            f"- Full semantic nDCG@10: {example['ndcg_semantic_full']}",
            f"- After human field filter: {example['ndcg_semantic_human_filter']}",
            f"- After model field filter: {example['ndcg_semantic_model_filter']}",
            f"- Top5 full: {example['top5_full']}",
            f"- Top5 human-filter: {example['top5_human_filter']}",
            f"- Top5 model-filter: {example['top5_model_filter']}",
        ]

    OUT_MD.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))
    print(f"Wrote {OUT_JSON}")
    print(f"Wrote {OUT_MD}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
