"""Analysis for the 359-pair supervisor set: agreement, human reference, unblinding, method scores.

    python -m evals.v3.v3_sup_analysis --a GRADES_A.csv --b GRADES_B.csv [--llm llm_hidden/grades_llm.csv]
    python -m evals.v3.v3_sup_analysis --dummy     # pipeline test on the Cursor MODEL grades (not human!)

Inputs are grading-page exports (columns item, query_label, grader, grade, blocker, unknown_flag,
implicit_language, reason, graded_at). Partial exports work: blank or missing items are skipped,
agreement uses the items both graders have, and a query is scored only when every one of its pairs
has a label.

Fixed choices (criteria doc v1.0, "Agreement analysis"):
- Weighted Cohen's kappa, quadratic weights main, linear alongside; A vs B, A vs LLM, B vs LLM
  (plus human reference vs LLM). 95% bootstrap CIs resample whole queries (2,000 resamples, seed 42).
- 4x4 confusion matrices and percent exact agreement.
- Disagreement lists: every A-B disagreement; every A-LLM and B-LLM gap of >= 2 points, with an empty
  cause_tag column (blocker-language, blocker-visa, blocker-other, seniority, role fit, rule conflict, ad quality).
- Flagged pairs (unknown flag, implicit-language flag, German ad without a language line) reported as a separate group.
- Human reference = the lower of A and B. Both raw label sets are kept.
- Retrieval metrics on human labels and on LLM labels, reported separately, never mixed.
Choices made here (not in the doc, stated in the report):
- Ungradable: kappa uses pairs both raters graded 0-3. The reference is "ungradable" if either human
  marked it so; such pairs leave every metric (removed from the ranked list, a condensed list).
- Metrics follow v3_evaluate: nDCG@10 with gain 2^g-1, ideal from all graded pool jobs of the query;
  P@5 and P@10 with grade >= 2 relevant; mean grade of the top 10. Paired randomization test (primary),
  Wilcoxon (secondary), Bonferroni x3 over the three method pairs. 15 queries only: CIs will be wide.
- RQ2 constraint handling (added 9 Dec 2026, fixed before unblinding): for the 12 constraint queries, each
  method's top 10 is split into NOT MET (human reference grade 0 AND at least one human grader recorded a
  blocker), NOT MENTIONED (not "not met", and either human set the unknown or implicit-language flag, or the
  script flagged a German ad without a language line), and OTHER. Split again by whether semantic loses to
  TF-IDF or the wizard on nDCG@10 (human reference) for that query. Descriptive only, no tests.
- Sensitivity: method scores on grader A alone and grader B alone, next to the lower-of-two reference.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
SUP = ROOT / "evals" / "data" / "v3_supervisor"
RES = ROOT / "evals" / "results" / "v3_supervisor"
METHODS = ["wizard", "tfidf", "semantic"]
PAIRS_M = [("semantic", "wizard"), ("semantic", "tfidf"), ("wizard", "tfidf")]
B_BOOT, SEED = 2000, 42


# ------------------------------------------------------------------ loading
def read_csv(p: Path) -> list[dict]:
    with p.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def load_grades(p: Path) -> dict[str, dict]:
    """item -> {grade: int|'U', blocker, unknown, implicit, reason}. Last row per item wins."""
    out: dict[str, dict] = {}
    rows = read_csv(p)
    rows.sort(key=lambda r: r.get("graded_at") or "")
    for r in rows:
        g = (r.get("grade") or "").strip().lower()
        if g == "":
            continue
        if g in ("ungradable", "u"):
            gv: int | str = "U"
        else:
            gv = int(float(g))
            assert gv in (0, 1, 2, 3), (p, r["item"], g)
        out[r["item"].strip()] = {"grade": gv, "blocker": (r.get("blocker") or "none").strip().lower(),
                                   "unknown": (r.get("unknown_flag") or "").strip().lower() == "yes",
                                   "implicit": (r.get("implicit_language") or "").strip().lower() == "yes",
                                   "reason": (r.get("reason") or "").strip()}
    return out


# ------------------------------------------------------------------ agreement
def confusion(a: list[int], b: list[int]) -> np.ndarray:
    m = np.zeros((4, 4), dtype=int)
    for x, y in zip(a, b):
        m[x, y] += 1
    return m


def wkappa(a: list[int], b: list[int], kind: str = "quadratic") -> float:
    if len(a) == 0:
        return float("nan")
    m = confusion(a, b) / len(a)
    i, j = np.meshgrid(range(4), range(4), indexing="ij")
    w = 1 - ((i - j) ** 2) / 9 if kind == "quadratic" else 1 - np.abs(i - j) / 3
    po = (w * m).sum()
    pe = (w * np.outer(m.sum(1), m.sum(0))).sum()
    return float((po - pe) / (1 - pe)) if pe < 1 else float("nan")


def agreement(x: dict, y: dict, items: list[str], qof: dict) -> dict:
    common = [i for i in items if i in x and i in y and x[i]["grade"] != "U" and y[i]["grade"] != "U"]
    a = [x[i]["grade"] for i in common]
    b = [y[i]["grade"] for i in common]
    res = {"n": len(common), "ungradable_either": sum(1 for i in items if i in x and i in y) - len(common)}
    if not common:
        return res
    res.update({"kappa_quadratic": round(wkappa(a, b), 4), "kappa_linear": round(wkappa(a, b, "linear"), 4),
                "exact_agreement": round(float(np.mean(np.array(a) == np.array(b))), 4),
                "within_one": round(float(np.mean(np.abs(np.array(a) - np.array(b)) <= 1)), 4),
                "binary_agree_rel_ge2": round(float(np.mean((np.array(a) >= 2) == (np.array(b) >= 2))), 4),
                "confusion_rows_first_cols_second": confusion(a, b).tolist()})
    byq = defaultdict(list)
    for i in common:
        byq[qof[i]].append(i)
    qs = sorted(byq)
    if len(qs) >= 2:
        rng = np.random.default_rng(SEED)
        kq, kl = [], []
        for _ in range(B_BOOT):
            pick = [i for q in rng.choice(qs, len(qs)) for i in byq[q]]
            aa, bb = [x[i]["grade"] for i in pick], [y[i]["grade"] for i in pick]
            kq.append(wkappa(aa, bb))
            kl.append(wkappa(aa, bb, "linear"))
        res["kappa_quadratic_ci95"] = [round(float(v), 4) for v in np.nanpercentile(kq, [2.5, 97.5])]
        res["kappa_linear_ci95"] = [round(float(v), 4) for v in np.nanpercentile(kl, [2.5, 97.5])]
        res["n_queries"] = len(qs)
    return res


# ------------------------------------------------------------------ metrics
def ndcg10(grades: dict[str, int], ranked: list[str]) -> float:
    dcg = sum((2 ** grades.get(j, 0) - 1) / math.log2(i + 2) for i, j in enumerate(ranked[:10]))
    ideal = sorted(grades.values(), reverse=True)[:10]
    idcg = sum((2 ** g - 1) / math.log2(i + 2) for i, g in enumerate(ideal))
    return dcg / idcg if idcg > 0 else float("nan")


def p_at(grades, ranked, k):
    top = ranked[:k]
    return sum(1 for j in top if grades.get(j, 0) >= 2) / k


def randomization_p(d: np.ndarray, B: int = 100000, seed: int = SEED) -> float:
    rng = np.random.default_rng(seed)
    obs = abs(d.mean())
    null = np.abs((rng.choice([-1.0, 1.0], size=(B, len(d))) * d).mean(axis=1))
    return float((1 + (null >= obs - 1e-12).sum()) / (B + 1))


def boot_mean_ci(v: np.ndarray) -> list[float]:
    rng = np.random.default_rng(SEED)
    m = [v[rng.integers(0, len(v), len(v))].mean() for _ in range(B_BOOT)]
    return [round(float(x), 4) for x in np.percentile(m, [2.5, 97.5])]


def score_methods(labels: dict[str, int | str], key: list[dict]) -> dict:
    """labels: item -> grade or 'U'. Scores only queries where every pool item has a label."""
    byq = defaultdict(list)
    for k in key:
        byq[k["query_id"]].append(k)
    per_q, skipped = {}, []
    for qid, ks in sorted(byq.items()):
        if any(k["item"] not in labels for k in ks):
            skipped.append(qid)
            continue
        g = {k["item"]: labels[k["item"]] for k in ks if labels[k["item"]] != "U"}
        if not any(v >= 1 for v in g.values()):
            per_q[qid] = None  # nothing relevant: excluded from means, as in v3_evaluate
            continue
        row = {"category": ks[0]["category"], "ungradable": sum(1 for k in ks if labels[k["item"]] == "U")}
        for m in METHODS:
            ranked = [k["item"] for k in sorted((k for k in ks if k[f"{m}_rank"]), key=lambda k: int(k[f"{m}_rank"]))]
            ranked = [i for i in ranked if i in g]  # condensed list: ungradable removed
            row[m] = {"ndcg10": ndcg10(g, ranked), "p5": p_at(g, ranked, 5), "p10": p_at(g, ranked, 10),
                      "mean_grade10": float(np.mean([g[i] for i in ranked[:10]])) if ranked else float("nan")}
        per_q[qid] = row
    scored = {q: r for q, r in per_q.items() if r}
    out = {"queries_scored": len(scored), "queries_skipped_incomplete": skipped,
           "queries_excluded_nothing_relevant": [q for q, r in per_q.items() if r is None], "means": {}, "tests": {},
           "per_query": scored}
    if not scored:
        return out
    qs = sorted(scored)
    for metric in ("ndcg10", "p5", "p10", "mean_grade10"):
        out["means"][metric] = {}
        for m in METHODS:
            v = np.array([scored[q][m][metric] for q in qs])
            out["means"][metric][m] = {"mean": round(float(v.mean()), 4), "ci95": boot_mean_ci(v)}
        out["tests"][metric] = {}
        for a_, b_ in PAIRS_M:
            d = np.array([scored[q][a_][metric] - scored[q][b_][metric] for q in qs])
            t = {"mean_diff": round(float(d.mean()), 4), "ci95": boot_mean_ci(d), "n": len(d),
                 "wins_losses_ties": [int((d > 0).sum()), int((d < 0).sum()), int((d == 0).sum())]}
            if np.any(d != 0):
                p = randomization_p(d)
                t["randomization_p"] = round(p, 5)
                t["randomization_p_bonferroni3"] = round(min(1.0, 3 * p), 5)
                nz = d[d != 0]
                if len(nz) >= 5:
                    from scipy.stats import wilcoxon

                    t["wilcoxon_p_secondary"] = round(float(wilcoxon(nz).pvalue), 5)
            out["tests"][metric][f"{a_}-{b_}"] = t
    return out


def constraint_handling(A: dict, B: dict, ref: dict, key: list[dict], kof: dict, ref_scores: dict) -> dict:
    """RQ2: not met vs not mentioned in each method's top 10, constraint queries only (human labels)."""
    def not_met(i):
        return ref.get(i) == 0 and any(i in H and H[i]["blocker"] not in ("", "none") for H in (A, B))

    def not_mentioned(i):
        return (not not_met(i)) and (any(i in H and (H[i]["unknown"] or H[i]["implicit"]) for H in (A, B))
                                     or kof[i]["german_no_language_line"] == "yes")

    byq = defaultdict(list)
    for k in key:
        if k["category"] != "skills":
            byq[k["query_id"]].append(k)
    per_q = {}
    for qid, ks in sorted(byq.items()):
        if any(k["item"] not in ref for k in ks):
            continue  # incomplete query
        row = {"category": ks[0]["category"]}
        sq = ref_scores.get("per_query", {})
        sq = sq.get(qid) if isinstance(sq, dict) else None
        if sq:
            row["semantic_loses"] = bool(sq["semantic"]["ndcg10"] < max(sq["tfidf"]["ndcg10"], sq["wizard"]["ndcg10"]))
        else:
            row["semantic_loses"] = None  # nothing relevant or not scored
        for m in METHODS:
            top = [k["item"] for k in ks if k[f"{m}_rank"] and int(k[f"{m}_rank"]) <= 10]
            top = [i for i in top if ref.get(i) != "U"]
            nm = sum(1 for i in top if not_met(i))
            nmen = sum(1 for i in top if not_mentioned(i))
            row[m] = {"top10_graded": len(top), "not_met": nm, "not_mentioned": nmen, "other": len(top) - nm - nmen}
        per_q[qid] = row
    totals = {}
    for group, sel in (("all", lambda r: True), ("semantic_loses", lambda r: r["semantic_loses"] is True),
                       ("semantic_does_not_lose", lambda r: r["semantic_loses"] is False)):
        rows = [r for r in per_q.values() if sel(r)]
        totals[group] = {"queries": len(rows)}
        for m in METHODS:
            totals[group][m] = {c: sum(r[m][c] for r in rows) for c in ("top10_graded", "not_met", "not_mentioned", "other")}
    return {"rule": "not_met = reference grade 0 and >=1 human blocker; not_mentioned = otherwise unknown/implicit flag "
                    "by either human or script flag german_no_language_line",
            "queries_counted": len(per_q), "totals": totals, "per_query": per_q}


# ------------------------------------------------------------------ writing
def write_rows(p: Path, rows: list[dict]) -> None:
    if not rows:
        p.write_text("", encoding="utf-8")
        return
    with p.open("w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def fmt_agree(name: str, r: dict) -> list[str]:
    if not r.get("kappa_quadratic") and r.get("kappa_quadratic") != 0:
        return [f"| {name} | {r['n']} | n/a | | | |"]
    ci = r.get("kappa_quadratic_ci95", ["", ""])
    return [f"| {name} | {r['n']} | {r['kappa_quadratic']:.3f} [{ci[0]}, {ci[1]}] | {r['kappa_linear']:.3f} | "
            f"{r['exact_agreement']:.1%} | {r['within_one']:.1%} |"]


def md_scores(title: str, s: dict) -> list[str]:
    L = [f"### {title}", "", f"Queries scored: {s['queries_scored']}; incomplete (skipped): {len(s['queries_skipped_incomplete'])}; "
         f"nothing relevant (excluded): {len(s['queries_excluded_nothing_relevant'])}", ""]
    if not s["means"]:
        return L + ["No complete query yet.", ""]
    if any(isinstance(v, str) for v in s["means"].values()):
        return L + ["Per-method numbers hidden in a dummy run (computed, not shown).", ""]
    L += ["| Metric | " + " | ".join(METHODS) + " |", "|---|" + "---|" * len(METHODS)]
    for metric, d in s["means"].items():
        L.append(f"| {metric} | " + " | ".join(f"{d[m]['mean']:.3f} [{d[m]['ci95'][0]:.2f}, {d[m]['ci95'][1]:.2f}]" for m in METHODS) + " |")
    L += ["", "| Metric | Comparison | Mean diff [95% CI] | Randomization p (Bonferroni x3) | Wilcoxon p | W/L/T |", "|---|---|---|---|---|---|"]
    for metric, d in s["tests"].items():
        for c, t in d.items():
            L.append(f"| {metric} | {c} | {t['mean_diff']:+.3f} [{t['ci95'][0]:+.2f}, {t['ci95'][1]:+.2f}] | "
                     f"{t.get('randomization_p', '')} ({t.get('randomization_p_bonferroni3', '')}) | {t.get('wilcoxon_p_secondary', '')} | "
                     f"{'/'.join(map(str, t['wins_losses_ties']))} |")
    return L + [""]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--a", type=Path, help="grader A export (Ritesh)")
    ap.add_argument("--b", type=Path, help="grader B export (second grader)")
    ap.add_argument("--llm", type=Path, help="LLM judge grades (llm_hidden/grades_llm.csv)")
    ap.add_argument("--dummy", action="store_true", help="test run on the Cursor MODEL grades; output marked DUMMY")
    ap.add_argument("--out", type=Path)
    a = ap.parse_args()

    if a.dummy:
        a.a = SUP / "model_grades_cursor_run1_2026-12-07.csv"
        a.b = SUP / "model_grades_cursor_run2_2026-12-07.csv"
        out = a.out or RES / "DUMMY_cursor_model_grades"
        banner = ("**DUMMY PIPELINE TEST.** 'A' and 'B' below are the two Cursor MODEL runs, not human grades. "
                  "Nothing in this folder may be reported as human agreement or human results.")
    else:
        if not (a.a and a.b):
            ap.error("--a and --b are required (or use --dummy)")
        out = a.out or RES
        banner = ""
    out.mkdir(parents=True, exist_ok=True)

    key = read_csv(SUP / "KEY_do_not_share.csv")
    sheet = {r["item"]: r for r in read_csv(SUP / "grading_sheet_blind.csv")}
    items = [k["item"] for k in key]
    qof = {k["item"]: k["query_id"] for k in key}
    kof = {k["item"]: k for k in key}

    A, B = load_grades(a.a), load_grades(a.b)
    L = load_grades(a.llm) if a.llm else {}
    for name, g in (("A", A), ("B", B), ("LLM", L)):
        extra = set(g) - set(items)
        if extra:
            raise SystemExit(f"{name}: items not in the key: {sorted(extra)[:5]}")

    # human reference = lower of A and B (both must have graded the item)
    ref = {}
    for i in items:
        if i in A and i in B:
            ga, gb = A[i]["grade"], B[i]["grade"]
            ref[i] = "U" if "U" in (ga, gb) else min(ga, gb)
    ref_g = {i: {"grade": g} for i, g in ref.items()}

    agree = {"A_vs_B": agreement(A, B, items, qof)}
    if L:
        agree["A_vs_LLM"] = agreement(A, L, items, qof)
        agree["B_vs_LLM"] = agreement(B, L, items, qof)
        agree["REF_vs_LLM"] = agreement(ref_g, L, items, qof)

    # flagged group vs rest (A vs B, and REF vs LLM)
    def flagged(i):
        return ((i in A and (A[i]["unknown"] or A[i]["implicit"])) or (i in B and (B[i]["unknown"] or B[i]["implicit"]))
                or kof[i]["german_no_language_line"] == "yes")
    groups = {}
    for gname, sel in (("flagged", [i for i in items if flagged(i)]), ("not_flagged", [i for i in items if not flagged(i)])):
        groups[gname] = {"A_vs_B": agreement(A, B, sel, qof)}
        if L:
            groups[gname]["REF_vs_LLM"] = agreement(ref_g, L, sel, qof)
    by_cat = {}
    for cat in sorted({k["category"] for k in key}):
        sel = [i for i in items if kof[i]["category"] == cat]
        by_cat[cat] = {"A_vs_B": agreement(A, B, sel, qof)}
        if L:
            by_cat[cat]["REF_vs_LLM"] = agreement(ref_g, L, sel, qof)

    # disagreement lists
    def base(i):
        s = sheet[i]
        return {"item": i, "query_id": qof[i], "category": kof[i]["category"], "query_text": s["query_text"],
                "job_title": s["job_title"], "company": s["company"], "ad_language": kof[i]["ad_language"],
                "german_no_language_line": kof[i]["german_no_language_line"]}

    ab_rows = []
    for i in items:
        if i in A and i in B and A[i]["grade"] != B[i]["grade"]:
            ga, gb = A[i]["grade"], B[i]["grade"]
            gap = "" if "U" in (ga, gb) else abs(ga - gb)
            ab_rows.append({**base(i), "grade_A": ga, "grade_B": gb, "gap": gap, "blocker_A": A[i]["blocker"],
                            "blocker_B": B[i]["blocker"], "reason_A": A[i]["reason"], "reason_B": B[i]["reason"]})
    write_rows(out / "disagreements_A_vs_B.csv", ab_rows)
    if L:
        for hname, H in (("A", A), ("B", B)):
            rows = []
            for i in items:
                if i in H and i in L and "U" not in (H[i]["grade"], L[i]["grade"]) and abs(H[i]["grade"] - L[i]["grade"]) >= 2:
                    rows.append({**base(i), f"grade_{hname}": H[i]["grade"], "grade_LLM": L[i]["grade"],
                                 "gap": abs(H[i]["grade"] - L[i]["grade"]), f"blocker_{hname}": H[i]["blocker"],
                                 "blocker_LLM": L[i]["blocker"], f"reason_{hname}": H[i]["reason"], "reason_LLM": L[i]["reason"],
                                 "cause_tag": ""})
            write_rows(out / f"disagreements_{hname}_vs_LLM_gap2plus.csv", rows)

    # unblinded labels file
    lab_rows = []
    for k in key:
        i = k["item"]
        lab_rows.append({"item": i, "query_id": k["query_id"], "category": k["category"], "job_id": k["job_id"],
                         "wizard_rank": k["wizard_rank"], "tfidf_rank": k["tfidf_rank"], "semantic_rank": k["semantic_rank"],
                         "grade_A": A.get(i, {}).get("grade", ""), "grade_B": B.get(i, {}).get("grade", ""),
                         "grade_ref_lower": ref.get(i, ""), "grade_LLM": L.get(i, {}).get("grade", "")})
    if not a.dummy:  # a dummy run must not show method ranks next to grades while human grading is open
        write_rows(out / "labels_unblinded.csv", lab_rows)

    scores = {"human_reference": score_methods(ref, key)}
    if L:
        scores["llm"] = score_methods({i: v["grade"] for i, v in L.items()}, key)
    scores["A_only"] = score_methods({i: v["grade"] for i, v in A.items()}, key)
    scores["B_only"] = score_methods({i: v["grade"] for i, v in B.items()}, key)
    rq2 = constraint_handling(A, B, ref, key, kof, scores["human_reference"])
    if a.dummy:
        rq2 = {"rule": rq2["rule"], "queries_counted": rq2["queries_counted"], "totals": "hidden in dummy run",
               "per_query": "hidden in dummy run"}
        # The code paths run, but no per-method numbers are written: seeing method scores (even from model
        # grades) before the human grading is finished could bias the graders.
        for s in scores.values():
            s["means"] = {m: "hidden in dummy run" for m in s["means"]}
            s["tests"] = {m: "hidden in dummy run" for m in s["tests"]}
            s["per_query"] = "hidden in dummy run"

    summary = {"run_at": datetime.now(timezone.utc).isoformat(), "dummy": a.dummy,
               "inputs": {"A": str(a.a), "B": str(a.b), "LLM": str(a.llm) if a.llm else None},
               "graded_counts": {"A": len(A), "B": len(B), "LLM": len(L), "reference": len(ref), "of": len(items)},
               "agreement": agree, "agreement_flagged_groups": groups, "agreement_by_category_exploratory": by_cat,
               "disagreements": {"A_vs_B": len(ab_rows)}, "scores": scores,
               "rq2_constraint_handling": rq2}
    (out / "supervisor_analysis.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    md = ["# Supervisor set (359 pairs): agreement and method scores", ""]
    if banner:
        md += [banner, ""]
    md += [f"Run {summary['run_at'][:19]} UTC. Graded: A {len(A)}, B {len(B)}, LLM {len(L)}, reference {len(ref)} of {len(items)}.", "",
           "## Agreement (pairs graded 0-3 by both; query-bootstrap 95% CI)", "",
           "| Pair | n | Quadratic kappa [CI] | Linear kappa | Exact | Within 1 |", "|---|---|---|---|---|---|"]
    for k, v in agree.items():
        md += fmt_agree(k, v)
    md += ["", "Flagged pairs (unknown or implicit-language flag by either human, or German ad without a language line):", "",
           "| Group / pair | n | Quadratic kappa [CI] | Linear kappa | Exact | Within 1 |", "|---|---|---|---|---|---|"]
    for gname, d in groups.items():
        for k, v in d.items():
            md += fmt_agree(f"{gname}: {k}", v)
    md += ["", "Confusion matrices (rows = first rater, columns = second, grades 0-3) are in supervisor_analysis.json.", "",
           f"A-B disagreements: {len(ab_rows)} (disagreements_A_vs_B.csv).", "",
           "## Method scores (unblinded; human and LLM labels kept apart)", ""]
    md += md_scores("Human reference (lower of A and B)", scores["human_reference"])
    if "llm" in scores:
        md += md_scores("LLM judge labels", scores["llm"])
    md += md_scores("Sensitivity: grader A alone", scores["A_only"])
    md += md_scores("Sensitivity: grader B alone", scores["B_only"])
    md += ["## RQ2: not met vs not mentioned in each method's top 10 (human labels, constraint queries)", "",
           f"Rule: {rq2['rule']}. Queries counted: {rq2['queries_counted']}.", ""]
    if isinstance(rq2["totals"], dict):
        md += ["| Queries | n | Method | graded | not met | not mentioned | other |", "|---|---|---|---|---|---|---|"]
        for g, d in rq2["totals"].items():
            for m in METHODS:
                c = d[m]
                md.append(f"| {g} | {d['queries']} | {m} | {c['top10_graded']} | {c['not_met']} | {c['not_mentioned']} | {c['other']} |")
        md.append("")
    else:
        md += ["Counts hidden in a dummy run.", ""]
    md += ["Choices: ungradable pairs are removed from rankings (condensed lists); the reference is ungradable if either "
           "human said so; only complete queries are scored. 15 queries, so intervals are wide."]
    (out / "supervisor_analysis.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print(f"Wrote {out}")
    for k, v in agree.items():
        print(f"  {k}: n={v['n']} qwk={v.get('kappa_quadratic')} CI={v.get('kappa_quadratic_ci95')}")
    for k, s in scores.items():
        print(f"  scores[{k}]: {s['queries_scored']} queries scored")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
