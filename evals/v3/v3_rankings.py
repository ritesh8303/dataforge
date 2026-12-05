"""v3 step 2: rank the v3 snapshot with four methods and save the top-20 lists.

Methods: wizard (product rule), TF-IDF, BM25 (supplementary control), semantic
(OpenAI text-embedding-3-small on the same fields the sparse methods read).

    python -m evals.v3.v3_rankings                 # needs OPENAI_API_KEY (.env is read)
    python -m evals.v3.v3_rankings --mock-semantic # offline dry run only, never for the thesis

Writes evals/data/v3/rankings_v3.json (+ embeddings cache).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
V3 = ROOT / "evals" / "data" / "v3"
from evals.final_ranking import _tokens, tfidf_rank, wizard_rank  # noqa: E402

MODEL = "text-embedding-3-small"
PRICE_PER_1M = 0.02          # USD, OpenAI list price for text-embedding-3-small
EMBED_CHAR_CAP = 24000       # stays below the 8,191-token input limit; reported in the thesis
TOP_K = 20


def job_text(j: dict) -> str:
    """Identical fields for every method: title, company, location, tags, description."""
    return " ".join(str(j.get(k) or "") for k in ("title", "company", "location", "tags", "description")).strip()


# ---------------------------------------------------------------- BM25
def bm25_rank(query: str, jobs: list[dict], top_k: int = TOP_K, k1: float = 1.2, b: float = 0.75) -> list[str]:
    docs = {j["job_id"]: _tokens(job_text(j)) for j in jobs}
    n = len(docs)
    avgdl = sum(len(t) for t in docs.values()) / max(n, 1)
    df = Counter()
    for toks in docs.values():
        df.update(set(toks))
    q = _tokens(query)
    scored = []
    for jid, toks in docs.items():
        tf = Counter(toks)
        dl = len(toks)
        s = 0.0
        for t in q:
            if t not in tf:
                continue
            idf = math.log(1 + (n - df[t] + 0.5) / (df[t] + 0.5))
            s += idf * tf[t] * (k1 + 1) / (tf[t] + k1 * (1 - b + b * dl / avgdl))
        scored.append((jid, s))
    scored.sort(key=lambda x: (-x[1], x[0]))
    return [jid for jid, _ in scored[:top_k]]


# ---------------------------------------------------------------- semantic
def _load_dotenv() -> None:
    for p in (ROOT / ".env",):
        if p.exists():
            for line in p.read_text(encoding="utf-8", errors="ignore").splitlines():
                if "=" in line and not line.strip().startswith("#"):
                    k, v = line.split("=", 1)
                    os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def openai_embed(texts: list[str]) -> tuple[list[list[float]], int]:
    import requests

    key = os.environ.get("OPENAI_API_KEY", "")
    if not key:
        raise SystemExit("OPENAI_API_KEY missing (put it in .env at the repo root)")
    for attempt in range(5):
        r = requests.post(
            "https://api.openai.com/v1/embeddings",
            headers={"Authorization": f"Bearer {key}"},
            json={"model": MODEL, "input": texts},
            timeout=60,
        )
        if r.status_code == 200:
            d = r.json()
            return [x["embedding"] for x in d["data"]], int(d.get("usage", {}).get("prompt_tokens", 0))
        time.sleep(2 * (attempt + 1))
    raise SystemExit(f"OpenAI error {r.status_code}: {r.text[:300]}")


VOYAGE_MODEL = os.environ.get("VOYAGE_MODEL", "voyage-4")


def voyage_embed(texts: list[str], input_type: str = "document") -> tuple[list[list[float]], int]:
    """Voyage AI embeddings (the provider Anthropic's docs point to; Anthropic has no embedding model)."""
    import requests

    key = os.environ.get("VOYAGE_API_KEY", "")
    if not key:
        raise SystemExit("VOYAGE_API_KEY missing (put it in .env at the repo root)")
    for attempt in range(5):
        r = requests.post(
            "https://api.voyageai.com/v1/embeddings",
            headers={"Authorization": f"Bearer {key}"},
            json={"model": VOYAGE_MODEL, "input": texts, "input_type": input_type},
            timeout=90,
        )
        if r.status_code == 200:
            d = r.json()
            data = sorted(d["data"], key=lambda x: x["index"])
            return [x["embedding"] for x in data], int(d.get("usage", {}).get("total_tokens", 0))
        time.sleep(2 * (attempt + 1))
    raise SystemExit(f"Voyage error {r.status_code}: {r.text[:300]}")


def mock_embed(texts: list[str]) -> tuple[list[list[float]], int]:
    """Hashing vectors for OFFLINE DRY RUNS ONLY (never reported)."""
    out = []
    for t in texts:
        v = [0.0] * 256
        for tok in _tokens(t):
            v[int(hashlib.md5(tok.encode()).hexdigest(), 16) % 256] += 1.0
        out.append(v)
    return out, 0


def cos(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a)) or 1.0
    nb = math.sqrt(sum(y * y for y in b)) or 1.0
    return dot / (na * nb)


def embed_all(items: dict[str, str], cache_path: Path, embed_fn, batch: int = 50) -> tuple[dict, dict]:
    cache = json.loads(cache_path.read_text()) if cache_path.exists() else {}
    stats = {"calls": 0, "tokens": 0, "capped": 0, "cached": 0}
    todo = []
    for key, text in items.items():
        if len(text) > EMBED_CHAR_CAP:
            stats["capped"] += 1
            text = text[:EMBED_CHAR_CAP]
        h = hashlib.sha256(text.encode()).hexdigest()[:16]
        if key in cache and cache[key]["hash"] == h:
            stats["cached"] += 1
        else:
            todo.append((key, text, h))
    for i in range(0, len(todo), batch):
        chunk = todo[i : i + batch]
        vecs, tok = embed_fn([t for _, t, _ in chunk])
        stats["calls"] += 1
        stats["tokens"] += tok
        for (key, _, h), v in zip(chunk, vecs):
            cache[key] = {"hash": h, "vector": v}
    cache_path.write_text(json.dumps(cache))
    return {k: cache[k]["vector"] for k in items}, stats


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mock-semantic", action="store_true")
    ap.add_argument("--embedder", choices=["openai", "voyage"], default="openai",
                    help="openai = locked thesis method (default); voyage = declared fallback")
    ap.add_argument("--jobs", default=str(V3 / "jobs_snapshot_v3.json"))
    ap.add_argument("--queries", default=str(V3 / "queries_v3.json"))
    ap.add_argument("--out", default=str(V3 / "rankings_v3.json"))
    args = ap.parse_args()
    _load_dotenv()
    jobs = json.loads(Path(args.jobs).read_text(encoding="utf-8"))
    queries = json.loads(Path(args.queries).read_text(encoding="utf-8"))

    if args.mock_semantic:
        doc_fn = qry_fn = mock_embed
        name, cache = "MOCK (dry run, not for thesis)", V3 / "embeddings_mock.json"
    elif args.embedder == "voyage":
        doc_fn = lambda t: voyage_embed(t, "document")  # noqa: E731
        qry_fn = lambda t: voyage_embed(t, "query")  # noqa: E731
        name, cache = f"voyage:{VOYAGE_MODEL}", V3 / f"embeddings_{VOYAGE_MODEL}.json"
    else:
        doc_fn = qry_fn = openai_embed
        name, cache = f"openai:{MODEL}", V3 / "embeddings_v3.json"
    jvec, js = embed_all({j["job_id"]: job_text(j) for j in jobs}, cache, doc_fn, batch=20 if args.embedder == "voyage" else 50)
    qvec, qs = embed_all({q["query_id"]: q["query_text"] for q in queries}, cache.with_name(cache.stem + "_queries.json"), qry_fn)

    fields_path = V3 / "fields_v3.json"
    fields = json.loads(fields_path.read_text(encoding="utf-8"))["fields"] if fields_path.exists() else None
    if fields:
        from evals.v3.v3_rq3 import passes

    rankings = {}
    for q in queries:
        text = q["query_text"]
        sem = sorted(jobs, key=lambda j: (-cos(qvec[q["query_id"]], jvec[j["job_id"]]), j["job_id"]))
        rankings[q["query_id"]] = {
            "wizard": wizard_rank(text, jobs, top_k=TOP_K),
            "tfidf": tfidf_rank(text, jobs, top_k=TOP_K),
            "bm25": bm25_rank(text, jobs, top_k=TOP_K),
            "semantic": [j["job_id"] for j in sem[:TOP_K]],
        }
        if fields and q["category"] != "skills":  # RQ3 filter-then-rank variants
            for src in ("rules", "model"):
                keep = [j["job_id"] for j in sem if passes(fields[j["job_id"]][src], q)]
                rankings[q["query_id"]][f"semantic_{src[:-1] if src == 'rules' else src}filter"] = keep[:TOP_K]
    tokens = js["tokens"] + qs["tokens"]
    meta = {
        "semantic": name,
        "embed_char_cap": EMBED_CHAR_CAP,
        "jobs_over_cap": js["capped"],
        "api_calls": js["calls"] + qs["calls"],
        "prompt_tokens": tokens,
        "cost_usd": round(tokens / 1e6 * PRICE_PER_1M, 5) if args.embedder == "openai" and not args.mock_semantic else None,
        "n_jobs": len(jobs),
        "n_queries": len(queries),
        "top_k": TOP_K,
        "filter_variants": bool(fields),
    }
    Path(args.out).write_text(json.dumps({"meta": meta, "rankings": rankings}, indent=2), encoding="utf-8")
    print(json.dumps(meta, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
