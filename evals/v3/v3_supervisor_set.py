"""Supervisor evaluation set (Prof. Ahmed, 6 Dec 2026): about 350 pairs from whole queries.

    python -m evals.v3.v3_supervisor_set            # writes evals/data/v3_supervisor/
    python -m evals.v3.v3_supervisor_set --force    # overwrite an existing set

Rules (grading criteria v1.0, frozen 6 Dec 2026):
- Sample unit: whole queries. For each chosen query, every job that any of the three
  retrieval methods (wizard, TF-IDF, semantic) returns in its top 10 is one pair.
- Balance: the same number of queries in every category (3 x 5 = 15 queries). Within a
  category, the query triple is drawn at random (fixed seed) from the triples whose
  pair count is closest to 350 / 5 = 70. Selection looks only at pool sizes, never at
  job content or method scores.
- Blind sheet: no method names, ranks, scores, job ids or query ids; order shuffled
  across queries. The mapping lives only in the key file.
- No API calls. Reads the frozen v3 snapshot, queries and rankings (top-20 lists already
  computed on 3 Dec 2026) and never writes to evals/data/v3/.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import itertools
import json
import random
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
V3 = ROOT / "evals" / "data" / "v3"
OUT = ROOT / "evals" / "data" / "v3_supervisor"
METHODS = ("wizard", "tfidf", "semantic")   # the three compared methods; BM25 is a supplementary control
DEPTH = 10
TARGET = 350
CATEGORIES = ("skills", "seniority", "language", "location", "visa")
Q_PER_CAT = 3
SEED = 20261206
GRADER_COLS = ["grade", "blocker", "unknown_flag", "implicit_language", "reason"]

# ---------------------------------------------------------------- German ads without a language line
DE_WORDS = set("""und der die das mit für wir sie ist zu von bei den auf ein eine im ihr ihre
unsere unser als oder sowie werden wird nicht auch zur zum dich du deine deinen dein über
aus sind haben kenntnisse erfahrung aufgaben profil bieten""".split())
EN_WORDS = set("""and the with for we you is to of in a an our your are as or will be not also
at on this that experience skills team work role about have""".split())
LANG_LINE = re.compile(
    r"(deutschkenntnisse|englischkenntnisse|sprachkenntnisse|fremdsprache|sprachniveau"
    r"|\bdeutsch(?!land)\w*|\benglisch\w*|\bgerman\b|\benglish\b|\bfranz[öo]sisch\w*|\bfrench\b"
    r"|\bspanish\b|\bspanisch\w*|\bmuttersprach\w*|\bnative speaker"
    r"|\b[abc][12][- ]?(level|niveau)\b|\b(level|niveau|mind\.?|min\.?|ab)\s*[abc][12]\b|verhandlungssicher)",
    re.IGNORECASE,
)
# Text that mentions a language word without stating a language requirement.
NOT_A_LANGUAGE_LINE = re.compile(
    r"(\bdeutsche[nr]?\s+(bahn|telekom|bank|börse|boerse|post|bundesbank|rentenversicherung|kreditbank|pfandbriefbank)\b"
    r"|find more english speaking jobs in germany on arbeitnow"
    r"|large[- ]language[- ]model\w*)",
    re.IGNORECASE,
)


def ad_language(text: str) -> str:
    toks = re.findall(r"[a-zäöüß]+", text.lower())
    de = sum(t in DE_WORDS for t in toks)
    en = sum(t in EN_WORDS for t in toks)
    if de + en < 20:
        return "unclear"
    return "de" if de > en else "en"


def language_lines(text: str) -> list[str]:
    clean = NOT_A_LANGUAGE_LINE.sub(" ", text)
    hits = []
    for m in LANG_LINE.finditer(clean):
        s = clean[max(0, m.start() - 60): m.end() + 60].replace("\n", " ")
        hits.append(s.strip())
    return hits


# ---------------------------------------------------------------- helpers
def sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def union_pool(by_method: dict) -> list[str]:
    ids: list[str] = []
    for m in METHODS:
        for jid in by_method[m][:DEPTH]:
            if jid not in ids:
                ids.append(jid)
    return ids


def pick_queries(queries: list[dict], pool: dict, rng: random.Random) -> tuple[list[dict], dict]:
    per_cat_target = TARGET / len(CATEGORIES)
    chosen, audit = [], {}
    for cat in CATEGORIES:
        cq = sorted((q for q in queries if q["category"] == cat), key=lambda q: q["query_id"])
        combos = list(itertools.combinations(cq, Q_PER_CAT))
        size = lambda c: sum(len(pool[q["query_id"]]) for q in c)  # noqa: E731
        best = min(abs(size(c) - per_cat_target) for c in combos)
        tied = [c for c in combos if abs(size(c) - per_cat_target) == best]
        pick = rng.choice(tied)
        chosen += list(pick)
        audit[cat] = {
            "pool_sizes": {q["query_id"]: len(pool[q["query_id"]]) for q in cq},
            "triples_at_best_distance": len(tied),
            "chosen": [q["query_id"] for q in pick],
            "pairs": size(pick),
        }
    return chosen, audit


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()
    if OUT.exists() and any(OUT.iterdir()) and not args.force:
        raise SystemExit(f"{OUT} already has files; rerun with --force to overwrite")
    OUT.mkdir(parents=True, exist_ok=True)

    jobs = {j["job_id"]: j for j in json.loads((V3 / "jobs_snapshot_v3.json").read_text(encoding="utf-8"))}
    queries = json.loads((V3 / "queries_v3.json").read_text(encoding="utf-8"))
    rankings = json.loads((V3 / "rankings_v3.json").read_text(encoding="utf-8"))["rankings"]
    pool = {qid: union_pool(bm) for qid, bm in rankings.items()}

    rng = random.Random(SEED)
    chosen, audit = pick_queries(queries, pool, rng)

    pairs = []
    for q in chosen:
        bm = rankings[q["query_id"]]
        for jid in pool[q["query_id"]]:
            j = jobs[jid]
            text = j.get("description") or ""
            lang = ad_language(text)
            lines = language_lines(text)
            pairs.append({
                "query": q, "job_id": jid,
                "ranks": {m: (bm[m].index(jid) + 1 if jid in bm[m][:DEPTH] else "") for m in METHODS},
                "bm25_rank_top20": bm["bm25"].index(jid) + 1 if jid in bm.get("bm25", []) else "",
                "ad_language": lang,
                "german_no_language_line": lang == "de" and not lines,
                "language_line_hits": " | ".join(lines[:3]),
            })
    rng.shuffle(pairs)

    # neutral query labels in order of first appearance, so the label carries no category
    qlabel: dict[str, str] = {}
    for p in pairs:
        qlabel.setdefault(p["query"]["query_id"], f"Q{len(qlabel) + 1:02d}")
    for i, p in enumerate(pairs, 1):
        p["item"] = f"P{i:03d}"

    # ---- blind sheet (CSV with BOM for Excel, plus XLSX)
    sheet_cols = ["item", "query_label", "query_text", "job_title", "company", "location", "job_ad_text"] + GRADER_COLS
    rows = []
    for p in pairs:
        j = jobs[p["job_id"]]
        rows.append({
            "item": p["item"], "query_label": qlabel[p["query"]["query_id"]],
            "query_text": p["query"]["query_text"], "job_title": j.get("title", ""),
            "company": j.get("company", ""), "location": j.get("location", ""),
            "job_ad_text": j.get("description", ""), **{c: "" for c in GRADER_COLS},
        })
    with (OUT / "grading_sheet_blind.csv").open("w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=sheet_cols)
        w.writeheader()
        w.writerows(rows)
    write_xlsx(OUT / "grading_sheet_blind.xlsx", sheet_cols, rows)

    # ---- key file (never give to graders)
    key_cols = ["item", "query_label", "query_id", "category", "job_id",
                "wizard_rank", "tfidf_rank", "semantic_rank", "n_methods_found", "bm25_rank_top20",
                "ad_language", "german_no_language_line", "language_line_hits"]
    with (OUT / "KEY_do_not_share.csv").open("w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=key_cols)
        w.writeheader()
        for p in pairs:
            w.writerow({
                "item": p["item"], "query_label": qlabel[p["query"]["query_id"]],
                "query_id": p["query"]["query_id"], "category": p["query"]["category"], "job_id": p["job_id"],
                "wizard_rank": p["ranks"]["wizard"], "tfidf_rank": p["ranks"]["tfidf"],
                "semantic_rank": p["ranks"]["semantic"],
                "n_methods_found": sum(1 for m in METHODS if p["ranks"][m] != ""),
                "bm25_rank_top20": p["bm25_rank_top20"], "ad_language": p["ad_language"],
                "german_no_language_line": "yes" if p["german_no_language_line"] else "no",
                "language_line_hits": p["language_line_hits"],
            })

    # ---- German ads without a language line (job level, for manual check)
    flagged = {}
    for p in pairs:
        if p["german_no_language_line"]:
            fj = flagged.setdefault(p["job_id"], {"items": [], "queries": set()})
            fj["items"].append(p["item"])
            fj["queries"].add(p["query"]["query_id"])
    with (OUT / "flag_german_no_language_line.csv").open("w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["job_id", "job_title", "company", "items", "query_ids", "language_queries_affected"])
        for jid, fj in sorted(flagged.items()):
            j = jobs[jid]
            lq = sorted(q for q in fj["queries"] if "language" in q)
            w.writerow([jid, j.get("title", ""), j.get("company", ""), " ".join(fj["items"]),
                        " ".join(sorted(fj["queries"])), " ".join(lq)])

    # ---- manifest
    by_cat = {c: sum(1 for p in pairs if p["query"]["category"] == c) for c in CATEGORIES}
    manifest = {
        "built_at": datetime.now(timezone.utc).isoformat(),
        "script": "evals/v3/v3_supervisor_set.py",
        "seed": SEED, "methods": list(METHODS), "depth": DEPTH, "target_pairs": TARGET,
        "queries_per_category": Q_PER_CAT, "n_queries": len(chosen), "n_pairs": len(pairs),
        "n_unique_jobs": len({p["job_id"] for p in pairs}),
        "pairs_by_category": by_cat,
        "pairs_found_by_all_three": sum(1 for p in pairs if all(p["ranks"][m] != "" for m in METHODS)),
        "german_ads": sum(1 for p in pairs if p["ad_language"] == "de"),
        "german_no_language_line_pairs": sum(1 for p in pairs if p["german_no_language_line"]),
        "german_no_language_line_jobs": len(flagged),
        "query_selection": audit,
        "inputs_sha256": {n: sha(V3 / n) for n in ("jobs_snapshot_v3.json", "queries_v3.json", "rankings_v3.json")},
        "outputs_sha256": {},
        "api_calls": 0,
    }
    for n in ("grading_sheet_blind.csv", "KEY_do_not_share.csv"):
        manifest["outputs_sha256"][n] = sha(OUT / n)
    (OUT / "manifest.json").write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    print(json.dumps({k: manifest[k] for k in ("n_queries", "n_pairs", "n_unique_jobs", "pairs_by_category",
                                               "pairs_found_by_all_three", "german_ads",
                                               "german_no_language_line_pairs", "german_no_language_line_jobs")}, indent=1))
    return 0


def write_xlsx(path: Path, cols: list[str], rows: list[dict]) -> None:
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Alignment, Font
        from openpyxl.worksheet.datavalidation import DataValidation
    except ImportError:
        print("openpyxl missing: XLSX skipped (CSV written)")
        return
    wb = Workbook()
    ws = wb.active
    ws.title = "grading"
    ws.append(cols)
    for c in ws[1]:
        c.font = Font(bold=True)
    for r in rows:
        ws.append([str(r[c])[:32000] for c in cols])
    widths = {"item": 7, "query_label": 7, "query_text": 40, "job_title": 30, "company": 20, "location": 18,
              "job_ad_text": 90, "grade": 10, "blocker": 11, "unknown_flag": 9, "implicit_language": 9, "reason": 40}
    for i, c in enumerate(cols, 1):
        ws.column_dimensions[ws.cell(1, i).column_letter].width = widths.get(c, 12)
    wrap = Alignment(wrap_text=True, vertical="top")
    for row in ws.iter_rows(min_row=2):
        for c in row:
            c.alignment = wrap
    n = len(rows) + 1
    idx = {c: ws.cell(1, cols.index(c) + 1).column_letter for c in GRADER_COLS}
    for col, opts in (("grade", '"0,1,2,3,ungradable"'), ("blocker", '"none,language,visa,licence,location"'),
                      ("unknown_flag", '"yes,no"'), ("implicit_language", '"yes,no"')):
        dv = DataValidation(type="list", formula1=opts, allow_blank=True)
        ws.add_data_validation(dv)
        dv.add(f"{idx[col]}2:{idx[col]}{n}")
    ws.freeze_panes = "C2"
    wb.save(path)


if __name__ == "__main__":
    sys.exit(main())
