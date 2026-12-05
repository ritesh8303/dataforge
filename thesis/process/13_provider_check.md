# Provider and key check (5 Dec 2026)

**Why:** the OpenAI key stored in AWS SSM for the live platform was found invalid (401) during infrastructure work. While it was invalid, the production Lambdas fell back to the local `local-tfidf` model (hashed bag-of-words, i.e. keyword matching) for embeddings, re-ranking and enrichment. When the key stopped working is not known. So every thesis number that depends on OpenAI was checked to rule out a silent fallback.

## Results
| Check | File | Evidence | Verdict |
|---|---|---|---|
| v3 RQ3 fields (frozen 3 Dec) | `evals/data/v3/fields_v3.json` | meta: openai / gpt-4o-mini, 500/500 JSON valid, 634,617 input tokens, US$0.1089. Per advert: 0 with `error`, 0 with `json_valid: false`, 0 without token usage, 0 where every model field is `unclear` | **Clean.** No re-extraction needed |
| v3 rankings (frozen 3 Dec) | `evals/data/v3/rankings_v3.json` | meta: `openai:text-embedding-3-small`, 11 API calls, 599,065 tokens, US$0.01198; `v3_rankings.py` stops (`SystemExit`) on any non-200 answer | **Clean** |
| v2 semantic numbers in the thesis (0.4028 nDCG@10 etc.) | `evals/results/final_matching_eval_live.json` (30 Nov 2026 19:19) | `embedder_semantic: openai:text-embedding-3-small`, `live_embeddings: true`; cost log: 170 calls, all `openai`, 0 failures, US$0.00145, mean latency 691 ms; `allow_local_fallback: false`. The script (`run_final_matching_eval.py` l. 116–131) disables the local fallback in live mode and stops if any vector comes from another provider | **Real OpenAI.** Numbers stay |
| Source of the "local smoke" note | `evals/results/final_matching_eval.json` (30 Nov 19:16) | `embedder_semantic: local-tfidf (smoke; not main semantic claim)`, provider `local`, cost 0, semantic nDCG@10 0.1741. `data/final/DECISIONS.md` l. 28 refers to this file | Smoke file only; **never cited in the thesis** |
| CI matching eval | `evals/results/matching_eval.json` | Uses `local-tfidf` on purpose so that CI is repeatable | Must never be cited as semantic (rule added to `CLAUDE.md`) |

## Remaining risk, and the fix (applied 5 Dec after approval)
`v3_rq3.py` (`llm_fields`) and `v3_llm_judge.py` (`judge`) retry and then write `unclear` / `None` when the API answers 401 or 403. The frozen fields were not affected (see above), but the coming LLM-judge run could be. The proposed fix adds two lines before the success check in each function:

```python
if r.status_code in (401, 403):
    raise SystemExit(f"OpenAI auth error {r.status_code}: check OPENAI_API_KEY in .env (stopping; nothing written)")
```
It changes no result: it only stops a run that could not produce results. It is recorded in the v3 deviations table (Section 4.14 of `main_v3.tex`) as a robustness fix.

## Thesis text added (5 Dec)
- Section 4.3 (Case system): secrets in SSM, fail-closed Match API, Terraform for configuration vs a deployment script, error logging and alerts, paged API responses; stale definition and breakdown; weekly link health.
- Section 4.10 (Model choice): all semantic scores are OpenAI; `local-tfidf` is a keyword method; the CI numbers are not semantic.
- Section 6.6 (Threats): "Silent fallback in the product".
- Section 7.1 (Implications): a fallback must be logged and alerted.

The production figures (737 = 710 + 27 stale; dead links 3 → 32) come from the live platform metrics on 5 Dec 2026, as reported by the author. The local copy of `docs/metrics.json` is older (October), so the author should save a copy of the live file to this folder as evidence.
