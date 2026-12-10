import json
from pathlib import Path

d = json.loads(Path("evals/results/final_matching_eval_live.json").read_text(encoding="utf-8"))
print("embedder", d.get("embedder_semantic"))
print("live", d.get("live_embeddings"))
print("n_q", d.get("n_queries_scored"), "n_jobs", d.get("n_jobs"))
for k, v in d["averages"].items():
    print(f"{k}: nDCG@10={v['ndcg@10']} P@5={v['p@5']} R@20={v['recall@20']}")
cs = d.get("cost_summary") or {}
print("cost_usd", cs.get("total_cost_usd"), "calls", cs.get("total_calls"))
print("by_provider", json.dumps(cs.get("by_provider"), indent=2))
