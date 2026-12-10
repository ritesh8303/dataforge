"""Final matching eval — Proposal 2.0: wizard vs TF-IDF vs semantic embeddings.

Default uses labels_author.json + jobs_snapshot.json.
Semantic: --live-embeddings for OpenAI; else local-tfidf vectors (smoke only).
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from ai_gateway.router import ModelRouter
from embedding_index import build_embedding_index
from evals.final_ranking import semantic_rank, tfidf_rank, wizard_rank
from evals.metrics import ndcg_at_k, precision_at_k, recall_at_k

FINAL = ROOT / "evals" / "data" / "final"


def _metrics(grades: dict[str, float], ranked: list[str]) -> dict[str, float]:
    binary = {k for k, v in grades.items() if v > 0}
    return {
        "ndcg@10": round(ndcg_at_k(grades, ranked, 10), 4),
        "p@5": round(precision_at_k(binary, ranked, 5), 4),
        "recall@20": round(recall_at_k(binary, ranked, 20), 4),
    }


def _bootstrap_ci(diffs: list[float], n_boot: int = 2000, seed: int = 42) -> tuple[float, float]:
    rng = random.Random(seed)
    if not diffs:
        return 0.0, 0.0
    means = []
    n = len(diffs)
    for _ in range(n_boot):
        sample = [diffs[rng.randrange(n)] for _ in range(n)]
        means.append(sum(sample) / n)
    means.sort()
    lo = means[int(0.025 * n_boot)]
    hi = means[min(int(0.975 * n_boot), n_boot - 1)]
    return round(lo, 4), round(hi, 4)


def _wilcoxon_p(diffs: list[float]) -> dict:
    """Approximation without scipy: Wilcoxon signed-rank via normal approx."""
    nonzero = [d for d in diffs if d != 0]
    n = len(nonzero)
    if n < 5:
        return {"n_nonzero": n, "p_approx": None, "note": "too few non-zero pairs"}
    abs_ranked = sorted(range(n), key=lambda i: abs(nonzero[i]))
    ranks = [0.0] * n
    for r, i in enumerate(abs_ranked, start=1):
        ranks[i] = float(r)
    w_plus = sum(ranks[i] for i in range(n) if nonzero[i] > 0)
    w_minus = sum(ranks[i] for i in range(n) if nonzero[i] < 0)
    w = min(w_plus, w_minus)
    mean = n * (n + 1) / 4.0
    var = n * (n + 1) * (2 * n + 1) / 24.0
    z = (w - mean) / (var**0.5) if var > 0 else 0.0
    # two-sided from |z| using erfc-ish rough map
    import math

    p = 2 * (1 - 0.5 * (1 + math.erf(abs(z) / math.sqrt(2))))
    return {
        "n_nonzero": n,
        "W_plus": w_plus,
        "W_minus": w_minus,
        "z": round(z, 3),
        "p_approx": round(p, 4),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--labels",
        default=str(FINAL / "labels_author.json"),
        help="Label JSON (author confirmed preferred)",
    )
    parser.add_argument("--jobs", default=str(FINAL / "jobs_snapshot.json"))
    parser.add_argument(
        "--live-embeddings",
        action="store_true",
        help="Use live OpenAI embeddings for semantic method",
    )
    parser.add_argument(
        "--out",
        default=str(ROOT / "evals" / "results" / "final_matching_eval.json"),
    )
    args = parser.parse_args()

    labels = json.loads(Path(args.labels).read_text(encoding="utf-8"))
    jobs = json.loads(Path(args.jobs).read_text(encoding="utf-8"))
    if len(labels) < 40 or len(jobs) < 50:
        raise SystemExit(f"Too small: {len(labels)} queries / {len(jobs)} jobs")

    # Warn if unconfirmed
    statuses = {str(x.get("label_status") or "") for x in labels}
    unconfirmed = any("UNCONFIRMED" in s or "suggested" in s for s in statuses)

    router = ModelRouter()
    embedder = "openai:text-embedding-3-small"
    allow_local = True
    if not args.live_embeddings:
        _offline = type("Offline", (), {"name": "offline", "available": lambda self: False})()
        for name in ("openai", "anthropic", "bedrock", "azure", "mistral"):
            router._providers[name] = _offline
        embedder = "local-tfidf (smoke; not main semantic claim)"
    else:
        # Live thesis run: never silently poison ranks with LocalProvider hashes.
        allow_local = False

    index = build_embedding_index(
        jobs,
        router,
        force=True,
        allow_local_fallback=allow_local,
    )
    providers = {e.get("provider") for e in index if e.get("vector")}
    models = {e.get("model") for e in index if e.get("vector")}
    if args.live_embeddings and providers - {"openai"}:
        raise SystemExit(
            f"Live run expected openai embeddings only; got providers={providers} models={models}"
        )
    vectors = {e["job_id"]: e["vector"] for e in index if e.get("job_id") and e.get("vector")}

    methods = {"wizard": [], "tfidf": [], "semantic": []}
    by_cat: dict[str, dict[str, list]] = {}

    def _embed_query(t: str, _r=router, _allow=allow_local) -> list[float]:
        return _r.embed("embed", t, allow_local_fallback=_allow).vector

    for item in labels:
        grades = {k: float(v) for k, v in (item.get("relevance_grades") or {}).items() if float(v) > 0}
        if not grades:
            continue
        query = item.get("query_text") or (
            f"{item.get('dream_role', '')} {item.get('resume_excerpt', '')} {item.get('location', '')}"
        )
        cat = item.get("category") or "unknown"
        wiz = wizard_rank(query, jobs, top_k=20)
        tf = tfidf_rank(query, jobs, top_k=20)
        sem = semantic_rank(
            query,
            jobs,
            vectors,
            embed_fn=_embed_query,
            top_k=20,
        )
        for name, ranked in (("wizard", wiz), ("tfidf", tf), ("semantic", sem)):
            row = {"query_id": item["query_id"], "category": cat, **_metrics(grades, ranked)}
            methods[name].append(row)
            by_cat.setdefault(cat, {}).setdefault(name, []).append(row["ndcg@10"])

    def avg(rows: list[dict], key: str = "ndcg@10") -> float:
        return round(sum(r[key] for r in rows) / len(rows), 4) if rows else 0.0

    summary_av = {
        name: {
            "ndcg@10": avg(rows, "ndcg@10"),
            "p@5": avg(rows, "p@5"),
            "recall@20": avg(rows, "recall@20"),
            "n": len(rows),
        }
        for name, rows in methods.items()
    }

    # Paired diffs on shared query ids
    def paired(a: str, b: str) -> dict:
        map_a = {r["query_id"]: r["ndcg@10"] for r in methods[a]}
        map_b = {r["query_id"]: r["ndcg@10"] for r in methods[b]}
        ids = sorted(set(map_a) & set(map_b))
        diffs = [map_a[i] - map_b[i] for i in ids]
        mean_diff = round(sum(diffs) / len(diffs), 4) if diffs else 0.0
        lo, hi = _bootstrap_ci(diffs)
        return {
            "mean_diff_ndcg10": mean_diff,
            "bootstrap_95_ci": [lo, hi],
            "wilcoxon_signed_rank": _wilcoxon_p(diffs),
            "n_pairs": len(ids),
        }

    comparisons = {
        "semantic_minus_wizard": paired("semantic", "wizard"),
        "semantic_minus_tfidf": paired("semantic", "tfidf"),
        "wizard_minus_tfidf": paired("wizard", "tfidf"),
    }

    category_avg = {
        cat: {m: round(sum(vals) / len(vals), 4) if vals else 0.0 for m, vals in ms.items()}
        for cat, ms in by_cat.items()
    }

    out = {
        "proposal": "Revised 2.0",
        "n_queries_scored": summary_av["wizard"]["n"],
        "n_jobs": len(jobs),
        "embedder_semantic": embedder,
        "live_embeddings": bool(args.live_embeddings),
        "labels_path": args.labels,
        "labels_unconfirmed": unconfirmed,
        "warning": (
            "Labels still UNCONFIRMED — confirm before thesis Results chapter."
            if unconfirmed
            else ""
        ),
        "averages": summary_av,
        "category_ndcg@10": category_avg,
        "comparisons": comparisons,
        "details": methods,
        "cost_summary": {
            **router.cost_logger.summary(),
            "embed_providers": sorted(providers),
            "embed_models": sorted(str(m) for m in models),
            "n_job_vectors": len(vectors),
            "allow_local_fallback": allow_local,
        },
    }

    out_path = Path(args.out)
    if not out_path.is_absolute():
        out_path = ROOT / out_path
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, indent=2), encoding="utf-8")

    md = out_path.with_suffix(".md")
    lines = [
        "# Final matching eval (Proposal 2.0)",
        "",
        f"- Queries scored: {out['n_queries_scored']}",
        f"- Jobs: {out['n_jobs']}",
        f"- Semantic embedder: {embedder}",
        f"- Labels unconfirmed: {unconfirmed}",
        "",
        "| Method | nDCG@10 | P@5 | Recall@20 |",
        "|---|---:|---:|---:|",
    ]
    for name, av in summary_av.items():
        lines.append(
            f"| {name} | {av['ndcg@10']:.4f} | {av['p@5']:.4f} | {av['recall@20']:.4f} |"
        )
    lines += ["", "## Overall paired tests", ""]
    for k, v in comparisons.items():
        lines.append(
            f"- **{k}**: mean={v['mean_diff_ndcg10']}, CI={v['bootstrap_95_ci']}, "
            f"Wilcoxon p≈{v['wilcoxon_signed_rank'].get('p_approx')}"
        )
    lines += ["", "## Category nDCG@10 (descriptive)", ""]
    for cat, ms in sorted(category_avg.items()):
        lines.append(f"- **{cat}**: " + ", ".join(f"{m}={v:.4f}" for m, v in ms.items()))
    md.write_text("\n".join(lines) + "\n", encoding="utf-8")

    print(json.dumps({"averages": summary_av, "comparisons": comparisons, "warning": out["warning"]}, indent=2))
    print(f"Wrote {out_path}")
    print(f"Wrote {md}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
