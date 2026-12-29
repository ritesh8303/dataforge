"""RQ3 against both readings of the 40 adverts by the same reader (9 Dec and 29 Dec 2026).
Reads fields_human.csv, fields_reread_R1_2026-12-29.csv and fields_v3.json; changes none of them.
Same comparison rules as v3_rq3.py, v3_review_supplement.py and v3_forensic_check.py ("other" and "unclear" city merged).
Usage (from the repo root): python -m evals.v3.v3_rq3_reread   -> evals/results/v3_rq3_reread.json"""
import csv, json, math, sys
from collections import Counter
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
V3 = ROOT / "evals" / "data" / "v3"
sys.path.insert(0, str(ROOT))
from evals.v3.v3_rq3 import FIELDS, PROPOSAL_FIELDS, norm

def load(name):
    with open(V3 / name, encoding="utf-8-sig") as f:
        return {r["job_id"]: {k: norm(k, r[k]) for k in FIELDS} for r in csv.DictReader(f)}

def canon(k, v): return "other_or_unclear" if k == "city" and v in ("other", "unclear") else v

def wilson(x, n, z=1.959964):
    p = x / n; d = 1 + z*z/n; c = (p + z*z/(2*n)) / d; h = z*math.sqrt(p*(1-p)/n + z*z/(4*n*n)) / d
    return [round(100*(c-h), 1), round(100*(c+h), 1)]

def kappa(a, b):
    n = len(a); po = sum(x == y for x, y in zip(a, b)) / n; ca, cb = Counter(a), Counter(b)
    pe = sum(ca[c]*cb[c] for c in ca) / n / n
    return (po - pe) / (1 - pe)

def metrics(h, p):
    labels = sorted(set(h) | set(p)); cm = {a: {b: sum(x == a and y == b for x, y in zip(h, p)) for b in labels} for a in labels}
    per = {}
    for c in sorted(set(h)):
        tp, pred, sup = cm[c][c], sum(cm[a][c] for a in labels), sum(cm[c].values())
        pr = tp/pred if pred else 0; rc = tp/sup
        per[c] = {"support": sup, "precision": pr, "recall": rc, "f1": 2*pr*rc/(pr+rc) if pr+rc else 0}
    ok = sum(x == y for x, y in zip(h, p))
    return {"match": ok, "accuracy_pct": 100*ok/len(h), "wilson95": wilson(ok, len(h)), "kappa": kappa(h, p),
            "macro_f1": sum(v["f1"] for v in per.values())/len(per), "balanced_accuracy": sum(v["recall"] for v in per.values())/len(per),
            "per_class": per, "confusion": cm}

def main():
    F = json.loads((V3 / "fields_v3.json").read_text(encoding="utf-8"))["fields"]
    R = {"first": load("fields_human.csv"), "second": load("fields_reread_R1_2026-12-29.csv")}
    ids = list(R["first"]); assert set(ids) == set(R["second"]) and len(ids) == 40
    out = {"n": 40, "readings": {}, "first_vs_second": {}}
    for name, H in R.items():
        o = out["readings"][name] = {}
        for k in FIELDS:
            h = [canon(k, H[j][k]) for j in ids]; c, m = Counter(h).most_common(1)[0]
            o[k] = {"distribution": dict(Counter(h)), "majority": c, "majority_pct": 100*m/40,
                    **{s: metrics(h, [canon(k, F[j][s][k]) for j in ids]) for s in ("model", "rules")}}
        o["mean_proposal"] = {s: sum(o[k][s]["accuracy_pct"] for k in PROPOSAL_FIELDS)/4 for s in ("model", "rules")}
        o["mean_proposal"]["majority"] = sum(o[k]["majority_pct"] for k in PROPOSAL_FIELDS)/4
    for k in FIELDS:
        a, b = ([canon(k, R[x][j][k]) for j in ids] for x in ("first", "second"))
        out["first_vs_second"][k] = {"same": sum(x == y for x, y in zip(a, b)), "kappa": kappa(a, b),
            "same_city_unmerged": sum(R["first"][j][k] == R["second"][j][k] for j in ids),
            "changes": dict(Counter(f"{x} -> {y}" for x, y in zip(a, b) if x != y))}
        ch = [j for j in ids if canon(k, R["first"][j][k]) != canon(k, R["second"][j][k])]
        out["first_vs_second"][k]["changed_towards_model"] = sum(canon(k, R["second"][j][k]) == canon(k, F[j]["model"][k]) for j in ch)
        out["first_vs_second"][k]["changed_away_from_model"] = sum(canon(k, R["first"][j][k]) == canon(k, F[j]["model"][k]) for j in ch)
    out["adverts_with_any_difference"] = sum(any(canon(k, R["first"][j][k]) != canon(k, R["second"][j][k]) for k in FIELDS) for j in ids)
    (ROOT / "evals" / "results" / "v3_rq3_reread.json").write_text(json.dumps(out, indent=1), encoding="utf-8")
    print(json.dumps(out))
if __name__ == "__main__": main()
