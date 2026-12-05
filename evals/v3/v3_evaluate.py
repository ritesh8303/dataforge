"""v3 step 5: score all methods against the HUMAN labels and run the statistics.

    python -m evals.v3.v3_evaluate            # uses labels_author_v3.json (+ labels_second_v3.json if present)

Definitions (stated in the thesis):
- nDCG@10 with gain 2^g - 1, IDCG from all judged jobs of the query; unjudged jobs count as 0.
- P@5 and R@20 treat grade >= 2 as relevant.
- Queries with no job graded >= 1 are excluded from means and tests (count reported).
- Primary test: paired randomization test (100,000 sign flips; Smucker et al. 2007);
  Wilcoxon signed-rank is reported as a secondary check only.
- Primary comparisons: semantic-wizard, semantic-TF-IDF, wizard-TF-IDF (Bonferroni x3).
  BM25 comparisons are supplementary. Per-category tests are exploratory (Holm over 5).
Writes evals/results/v3_eval.json and v3_eval.md.
"""
from __future__ import annotations

import json
import math
import random
import sys
from pathlib import Path

import numpy as np
from scipy.stats import wilcoxon

ROOT = Path(__file__).resolve().parents[2]
V3 = ROOT / "evals" / "data" / "v3"
RES = ROOT / "evals" / "results"
METHODS = ["wizard", "tfidf", "bm25", "semantic"]
PRIMARY = [("semantic", "wizard"), ("semantic", "tfidf"), ("wizard", "tfidf")]
SUPPLEMENTARY = [("bm25", "tfidf"), ("semantic", "bm25")]
CATS = ["skills", "seniority", "language", "location", "visa"]


def ndcg10(grades: dict[str, int], ranked: list[str]) -> float:
    dcg = sum((2 ** grades.get(j, 0) - 1) / math.log2(i + 2) for i, j in enumerate(ranked[:10]))
    ideal = sorted(grades.values(), reverse=True)[:10]
    idcg = sum((2 ** g - 1) / math.log2(i + 2) for i, g in enumerate(ideal))
    return dcg / idcg if idcg > 0 else float("nan")


def p_at(grades, ranked, k=5):
    return sum(1 for j in ranked[:k] if grades.get(j, 0) >= 2) / k


def r_at(grades, ranked, k=20):
    rel = {j for j, g in grades.items() if g >= 2}
    return len(rel & set(ranked[:k])) / len(rel) if rel else float("nan")


def boot_ci(d: np.ndarray, B=2000, seed=42):
    rng = np.random.default_rng(seed)
    m = [d[rng.integers(0, len(d), len(d))].mean() for _ in range(B)]
    return [round(float(x), 4) for x in np.percentile(m, [2.5, 97.5])]


def randomization_p(d: np.ndarray, B: int = 100000, seed: int = 42) -> float:
    """Two-sided paired randomization (sign-flip) test on the mean difference.
    Primary test, following Smucker, Allan & Carterette (2007)."""
    rng = np.random.default_rng(seed)
    obs = abs(d.mean())
    null = np.abs((rng.choice([-1.0, 1.0], size=(B, len(d))) * d).mean(axis=1))
    return float((1 + (null >= obs - 1e-12).sum()) / (B + 1))


def paired(a: np.ndarray, b: np.ndarray) -> dict:
    d = a - b
    nz = d[d != 0]
    if len(nz) < 5:
        return {"mean_diff": round(float(d.mean()), 4), "n": len(d), "note": "too few non-zero pairs"}
    w = wilcoxon(nz)  # secondary check only (named in the proposal)
    # matched-pairs rank-biserial correlation (effect size)
    ranks = np.argsort(np.argsort(np.abs(nz))) + 1
    r_rb = (ranks[nz > 0].sum() - ranks[nz < 0].sum()) / ranks.sum()
    return {
        "mean_diff": round(float(d.mean()), 4),
        "ci95": boot_ci(d),
        "randomization_p": randomization_p(d),
        "wilcoxon_p": float(w.pvalue),
        "rank_biserial": round(float(r_rb), 3),
        "wins_losses_ties": [int((d > 0).sum()), int((d < 0).sum()), int((d == 0).sum())],
        "n": len(d),
    }


def holm(ps: list[float]) -> list[float]:
    order = sorted(range(len(ps)), key=lambda i: ps[i])
    adj, run = [0.0] * len(ps), 0.0
    for r, i in enumerate(order):
        run = max(run, min(1.0, ps[i] * (len(ps) - r)))
        adj[i] = run
    return adj


def kappa(a: list[int], b: list[int], weighted=False, k=4) -> float:
    n = len(a)
    if n == 0:
        return float("nan")
    cats = sorted(set(a) | set(b)) if not weighted else list(range(k))
    idx = {c: i for i, c in enumerate(cats)}
    m = np.zeros((len(cats), len(cats)))
    for x, y in zip(a, b):
        m[idx[x], idx[y]] += 1
    m /= n
    if weighted:
        w = 1 - np.abs(np.subtract.outer(range(k), range(k))) / (k - 1)
    else:
        w = np.eye(len(cats))
    po = (w * m).sum()
    pe = (w * np.outer(m.sum(1), m.sum(0))).sum()
    return float((po - pe) / (1 - pe)) if pe < 1 else float("nan")


def score(labels, rankings, queries, key="grade"):
    rows = []
    for q in queries:
        qid = q["query_id"]
        g = {j: v[key] for j, v in labels.get(qid, {}).items()}
        if not any(x >= 1 for x in g.values()):
            continue
        row = {"query_id": qid, "category": q["category"]}
        for m in METHODS:
            r = rankings[qid][m]
            row[m] = {"ndcg10": ndcg10(g, r), "p5": p_at(g, r), "r20": r_at(g, r)}
        rows.append(row)
    return rows


def summarise(rows):
    out = {"n_queries": len(rows), "means": {}, "primary": {}, "supplementary": {}, "categories": {}}
    for m in METHODS:
        out["means"][m] = {k: round(float(np.nanmean([r[m][k] for r in rows])), 4) for k in ("ndcg10", "p5", "r20")}
    vec = {m: np.array([r[m]["ndcg10"] for r in rows]) for m in METHODS}
    for a, b in PRIMARY:
        res = paired(vec[a], vec[b])
        if "randomization_p" in res:
            res["bonferroni_p"] = min(1.0, res["randomization_p"] * 3)
        out["primary"][f"{a}-{b}"] = res
    for a, b in SUPPLEMENTARY:
        out["supplementary"][f"{a}-{b}"] = paired(vec[a], vec[b])
    for comp in (("semantic", "tfidf"), ("semantic", "wizard")):
        tests = {}
        for c in CATS:
            sub = [r for r in rows if r["category"] == c]
            if not sub:
                continue
            a = np.array([r[comp[0]]["ndcg10"] for r in sub])
            b = np.array([r[comp[1]]["ndcg10"] for r in sub])
            tests[c] = paired(a, b)
            tests[c]["means"] = {m: round(float(np.mean([r[m]["ndcg10"] for r in sub])), 4) for m in METHODS}
        ps = [t.get("randomization_p", 1.0) for t in tests.values()]
        for (c, t), p in zip(tests.items(), holm(ps)):
            t["holm_p"] = p
        out["categories"][f"{comp[0]}-{comp[1]}"] = tests
    return out


def rq2(labels, rankings, queries, rows):
    """Constraint-violating jobs in the top-10 of each method (human constraint flags)."""
    nd = {r["query_id"]: r for r in rows}
    per_q = []
    for q in queries:
        if q["category"] == "skills" or q["query_id"] not in nd:
            continue
        lab = labels.get(q["query_id"], {})
        rec = {"query_id": q["query_id"], "category": q["category"]}
        for m in METHODS:
            top = rankings[q["query_id"]][m][:10]
            rec[f"not_met_{m}"] = sum(1 for j in top if lab.get(j, {}).get("constraint") == "not_met")
            rec[f"met_rel_{m}"] = sum(1 for j in top if lab.get(j, {}).get("grade", 0) >= 2)
        r = nd[q["query_id"]]
        rec["semantic_loses"] = r["semantic"]["ndcg10"] < max(r["tfidf"]["ndcg10"], r["wizard"]["ndcg10"])
        per_q.append(rec)
    if not per_q:
        return {}
    res = {"n_constraint_queries": len(per_q)}
    for m in METHODS:
        res[f"mean_not_met_top10_{m}"] = round(float(np.mean([x[f"not_met_{m}"] for x in per_q])), 3)
    for other in ("tfidf", "wizard", "bm25"):
        res[f"semantic_vs_{other}_not_met"] = paired(
            np.array([x["not_met_semantic"] for x in per_q], float), np.array([x[f"not_met_{other}"] for x in per_q], float)
        )
    for flag in (True, False):
        grp = [x for x in per_q if x["semantic_loses"] == flag]
        res["losers" if flag else "non_losers"] = {
            "n": len(grp),
            "share_with_not_met_in_sem_top10": round(sum(1 for x in grp if x["not_met_semantic"] > 0) / len(grp), 3) if grp else None,
            "mean_not_met_sem_top10": round(float(np.mean([x["not_met_semantic"] for x in grp])), 3) if grp else None,
        }
    res["per_query"] = per_q
    return res


def agreement(a_lab, b_lab):
    pairs = [(qid, j) for qid, d in b_lab.items() for j in d if j in a_lab.get(qid, {})]
    if not pairs:
        return {}
    ga = [a_lab[q][j]["grade"] for q, j in pairs]
    gb = [b_lab[q][j]["grade"] for q, j in pairs]
    sa = [a_lab[q][j]["skill"] for q, j in pairs]
    sb = [b_lab[q][j]["skill"] for q, j in pairs]
    ca = [a_lab[q][j]["constraint"] for q, j in pairs if a_lab[q][j]["constraint"]]
    cb = [b_lab[q][j]["constraint"] for q, j in pairs if a_lab[q][j]["constraint"]]
    return {
        "n_pairs": len(pairs),
        "final_grade": {"exact_pct": round(100 * np.mean(np.array(ga) == np.array(gb)), 1),
                        "kappa": round(kappa(ga, gb), 3), "kappa_linear_weighted": round(kappa(ga, gb, True), 3)},
        "skill_fit": {"exact_pct": round(100 * np.mean(np.array(sa) == np.array(sb)), 1),
                      "kappa_linear_weighted": round(kappa(sa, sb, True), 3)},
        "constraint_status": {"n": len(ca), "exact_pct": round(100 * np.mean(np.array(ca) == np.array(cb)), 1) if ca else None,
                              "kappa": round(kappa(ca, cb), 3) if ca else None},
        "binary_relevant_ge2_kappa": round(kappa([int(x >= 2) for x in ga], [int(x >= 2) for x in gb]), 3),
    }


def sampled_check(human, llm, rankings, queries):
    """Method ranking on the random human sample: mean grade of sampled pairs inside each
    method's top-10 (an unbiased estimate under random sampling), from human and LLM grades."""
    out = {}
    for src, lab in (("human", human), ("llm", llm)):
        out[src] = {}
        for m in METHODS:
            g = [lab[q["query_id"]][j]["grade"] for q in queries for j in rankings[q["query_id"]][m][:10]
                 if j in human.get(q["query_id"], {}) and j in lab.get(q["query_id"], {})]
            if g:
                arr = np.array(g, float)
                out[src][m] = {"n_pairs": len(g), "mean_grade": round(float(arr.mean()), 3),
                               "share_ge2": round(float((arr >= 2).mean()), 3), "ci95_mean": boot_ci(arr)}
    order = {src: sorted(out[src], key=lambda m: -out[src][m]["mean_grade"]) for src in out}
    out["method_order"] = order
    out["same_order"] = order.get("human") == order.get("llm")
    return out


def load(name):
    p = V3 / f"labels_{name}_v3.json"
    return json.loads(p.read_text(encoding="utf-8"))["labels"] if p.exists() else None


def main() -> int:
    queries = json.loads((V3 / "queries_v3.json").read_text(encoding="utf-8"))
    rk = json.loads((V3 / "rankings_v3.json").read_text(encoding="utf-8"))
    rankings = rk["rankings"]
    llm, author, second = load("llm"), load("author"), load("second")
    main_labels, main_name = (llm, "llm") if llm else (author, "author")
    if main_labels is None:
        raise SystemExit("No labels found: import grades_llm.csv (rater llm) or grades_author.csv first.")
    rows = score(main_labels, rankings, queries, "grade")
    rows_sens = score(main_labels, rankings, queries, "grade_sensitivity")
    result = {
        "main_labels": main_name,
        "rankings_meta": rk["meta"],
        "excluded_queries_no_relevant": sorted({q["query_id"] for q in queries} - {r["query_id"] for r in rows}),
        "main": summarise(rows),
        "sensitivity_not_stated_as_weak": summarise(rows_sens),
        "rq2": rq2(main_labels, rankings, queries, rows),
        "per_query": rows,
    }
    if llm and author:
        result["validation_human_vs_llm"] = agreement(author, llm)
        result["sampled_method_check"] = sampled_check(author, llm, rankings, queries)
    if author and second:
        result["agreement_author_vs_second"] = agreement(author, second)
    if llm and second:
        result["agreement_second_vs_llm"] = agreement(second, llm)
    RES.mkdir(exist_ok=True)
    (RES / "v3_eval.json").write_text(json.dumps(result, indent=2, default=float), encoding="utf-8")
    (RES / "v3_eval.md").write_text(to_md(result), encoding="utf-8")
    print(to_md(result))
    return 0


def to_md(r) -> str:
    m = r["main"]
    L = [f"# v3 evaluation (main labels: {r['main_labels']})", "",
         f"- Semantic model: {r['rankings_meta']['semantic']}",
         f"- Queries scored: {m['n_queries']} (excluded, no relevant job: {len(r['excluded_queries_no_relevant'])})", "",
         "| Method | nDCG@10 | P@5 | R@20 |", "|---|---:|---:|---:|"]
    for k, v in m["means"].items():
        L.append(f"| {k} | {v['ndcg10']:.4f} | {v['p5']:.4f} | {v['r20']:.4f} |")
    L += ["", "## Primary paired tests (nDCG@10)"]
    for k, v in {**m["primary"], **{f'{k} (suppl.)': v for k, v in m['supplementary'].items()}}.items():
        L.append(f"- {k}: mean {v['mean_diff']:+.4f}, CI {v.get('ci95')}, randomization p={v.get('randomization_p', float('nan')):.4g} (Wilcoxon p={v.get('wilcoxon_p', float('nan')):.4g})"
                 f"{', Bonferroni p=' + format(v['bonferroni_p'], '.4g') if 'bonferroni_p' in v else ''}, r_rb={v.get('rank_biserial')}, W/L/T={v.get('wins_losses_ties')}")
    for comp, tests in m["categories"].items():
        L += ["", f"## Per category {comp} (exploratory, Holm)", "| Category | wizard | tfidf | bm25 | semantic | diff | W/L/T | Holm p |", "|---|---:|---:|---:|---:|---:|---|---:|"]
        for c, t in tests.items():
            mm = t["means"]
            L.append(f"| {c} | {mm['wizard']:.3f} | {mm['tfidf']:.3f} | {mm['bm25']:.3f} | {mm['semantic']:.3f} | {t['mean_diff']:+.3f} | {t.get('wins_losses_ties')} | {t.get('holm_p', float('nan')):.3f} |")
    s = r["sensitivity_not_stated_as_weak"]["means"]
    L += ["", "## Sensitivity (not stated = weak)", ", ".join(f"{k} {v['ndcg10']:.4f}" for k, v in s.items())]
    q2 = r.get("rq2") or {}
    if q2:
        L += ["", "## RQ2: constraint-violating jobs in top-10 (human flags)",
              ", ".join(f"{k.replace('mean_not_met_top10_', '')} {v}" for k, v in q2.items() if k.startswith("mean_not_met")),
              f"- semantic vs TF-IDF: {q2['semantic_vs_tfidf_not_met']}",
              f"- losers: {q2['losers']}", f"- non-losers: {q2['non_losers']}"]
    for key, title in (("validation_human_vs_llm", "Validation: your sample vs LLM"),
                       ("agreement_author_vs_second", "Agreement: you vs second rater"),
                       ("agreement_second_vs_llm", "Agreement: second rater vs LLM"),
                       ("sampled_method_check", "Method order on the human sample (mean grade in top-10)")):
        if key in r:
            L += ["", f"## {title}", json.dumps(r[key], indent=1)]
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    raise SystemExit(main())
