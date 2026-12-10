"""Locked ranking methods for Proposal 2.0 final eval (wizard / TF-IDF / semantic)."""

from __future__ import annotations

import re
from collections import Counter
from typing import Callable

# Keep 2-char tokens (AI, ML, BI, IT, C1, DE, EN) and German letters after fold.
_TOKEN = re.compile(r"[a-z0-9_]{2,}", re.UNICODE)


def _fold_de(text: str) -> str:
    t = (text or "").lower()
    for src, dst in (
        ("ä", "ae"),
        ("ö", "oe"),
        ("ü", "ue"),
        ("ß", "ss"),
    ):
        t = t.replace(src, dst)
    return t


def _tokens(text: str) -> list[str]:
    return _TOKEN.findall(_fold_de(text))


def _overlap(query_toks: list[str], doc_toks: list[str]) -> float:
    if not query_toks:
        return 0.0
    q = set(query_toks)
    d = set(doc_toks)
    return len(q & d) / len(q)


def wizard_rank(query: str, jobs: list[dict], top_k: int = 20) -> list[str]:
    """Keyword Career Matching Wizard: skills 60%% / title 20%% / location 20%%."""
    q_toks = _tokens(query)
    # Location-ish tokens often appear at end of our query_text ("Location context: Berlin").
    loc_hint = []
    low = query.lower()
    for city in (
        "berlin",
        "munich",
        "hamburg",
        "cologne",
        "frankfurt",
        "london",
        "amsterdam",
        "vienna",
        "remote",
        "germany",
        "netherlands",
        "eu",
        "uk",
        "united kingdom",
    ):
        if city in low:
            loc_hint.append(city)

    scored: list[tuple[str, float]] = []
    for job in jobs:
        jid = str(job.get("job_id") or "")
        if not jid:
            continue
        title_t = _tokens(str(job.get("title") or ""))
        loc_t = _tokens(str(job.get("location") or ""))
        skill_t = _tokens(
            f"{job.get('description') or ''} {job.get('tags') or ''} {job.get('title') or ''}"
        )
        skills_score = _overlap(q_toks, skill_t)
        title_score = _overlap(q_toks, title_t)
        if loc_hint:
            loc_score = _overlap(loc_hint, loc_t + _tokens(str(job.get("description") or "")))
        else:
            loc_score = _overlap(q_toks, loc_t)
        score = 0.6 * skills_score + 0.2 * title_score + 0.2 * loc_score
        scored.append((jid, score))
    scored.sort(key=lambda x: x[1], reverse=True)
    return [jid for jid, _ in scored[:top_k]]


def tfidf_fit_transform(jobs: list[dict]) -> tuple[dict[str, Counter], Counter, int]:
    """Very small TF-IDF: per-job term counts + document frequencies."""
    docs: dict[str, Counter] = {}
    df: Counter = Counter()
    for job in jobs:
        jid = str(job.get("job_id") or "")
        toks = _tokens(
            f"{job.get('title') or ''} {job.get('location') or ''} "
            f"{job.get('description') or ''} {job.get('tags') or ''}"
        )
        tf = Counter(toks)
        docs[jid] = tf
        for t in tf:
            df[t] += 1
    return docs, df, len(jobs)


def _tfidf_vec(tf: Counter, df: Counter, n_docs: int) -> dict[str, float]:
    import math

    vec = {}
    for t, c in tf.items():
        idf = math.log((1 + n_docs) / (1 + df.get(t, 0))) + 1.0
        vec[t] = (c / max(sum(tf.values()), 1)) * idf
    return vec


def _cos(a: dict[str, float], b: dict[str, float]) -> float:
    if not a or not b:
        return 0.0
    keys = set(a) | set(b)
    dot = sum(a.get(k, 0.0) * b.get(k, 0.0) for k in keys)
    na = sum(v * v for v in a.values()) ** 0.5
    nb = sum(v * v for v in b.values()) ** 0.5
    if na == 0 or nb == 0:
        return 0.0
    return dot / (na * nb)


def tfidf_rank(query: str, jobs: list[dict], top_k: int = 20) -> list[str]:
    """Local TF-IDF word-overlap ranker (keyword method, not semantic)."""
    docs, df, n_docs = tfidf_fit_transform(jobs)
    q_vec = _tfidf_vec(Counter(_tokens(query)), df, n_docs)
    scored = []
    for jid, tf in docs.items():
        scored.append((jid, _cos(q_vec, _tfidf_vec(tf, df, n_docs))))
    scored.sort(key=lambda x: x[1], reverse=True)
    return [jid for jid, _ in scored[:top_k]]


def semantic_rank(
    query: str,
    jobs: list[dict],
    vectors_by_id: dict[str, list[float]],
    embed_fn: Callable[[str], list[float]],
    top_k: int = 20,
) -> list[str]:
    """Dense cosine rank using a fixed embedding model."""
    from retrieval import rank_dense

    ranked = rank_dense(
        query,
        jobs,
        vectors_by_id,
        embed_fn=embed_fn,
        top_k=top_k,
    )
    return [j["job_id"] for j in ranked if j.get("job_id")]
