# v3 evaluation design

Runbook: `evals/v3/RUN_V3.md`.

## Data (3 Dec 2026)
- Live export: 10,875 jobs; data/AI pool: 4,904.
- Snapshot: **500 jobs**, seed 20261203, 14 quota groups:
  - working student 45, intern 40, junior 45, visa 90, German 45, English-only 25
  - Berlin 40, Munich 20, Hamburg 20, Frankfurt 15, Cologne 12, London 25, remote 40, other 38
- Full text recovered from the advert URL where the API text was cut (300 / 4,000 / 5,000 characters); 25 candidates rejected and replaced. HTML cleaned in 330 adverts. Length after cleaning: min 861 / median 5,296 / max 19,097 characters; **0 truncated**.
- Coverage check: every constraint query has ≥ 15 jobs mentioning its constraint.
- Files: `evals/data/v3/jobs_snapshot_v3.json` (+ `_meta.json`, backups `_before_fix`, `_before_clean`).

## Queries and rubric
- `queries_v3.json`: 50 natural queries (2 in German). `RUBRIC_v3.md`: skill fit 0–3, plus constraint met / not met / not stated. Final grade = skill if met, else 0 (protocol v2.2 kept). Sensitivity variant: not stated → min(skill, 1).

## Methods (`v3_rankings.py`)
- Wizard (product rule), TF-IDF, BM25 (supplementary), semantic (OpenAI text-embedding-3-small, cap 24,000 characters, 0 jobs over cap).
- RQ3 filter variants: semantic ranking after a rule-field or a model-field filter.
- Cost: 599,065 tokens, US$0.012.

## RQ3 fields (`v3_rq3.py extract`)
- gpt-4o-mini on the **full** advert (cap 20,000 characters) + deterministic DE/EN rules; 500/500 valid JSON; US$0.109.

## Pool and freeze
- Top 10 of every method → **1,633 pairs** (390 distinct jobs).
- `freeze_manifest.json`: SHA-256 of snapshot, queries, rankings, fields and rubric; frozen 3 Dec 2026 16:52 UTC. The pool builder refuses changed inputs.

## Labelling (D7)
- `v3_llm_judge.py`: gpt-4o, temperature 0, blind, all 1,633 pairs (est. US$8–11). Output in `llm_hidden/`, not to be opened before the human grades are exported.
- `grading_author_sample.html`: 350 pairs; `grading_second_sample.html`: 150 pairs (subset); `field_check_human.html`: 40 adverts. Offline blind grading tools; the method is never shown.

## Evaluation (`v3_evaluate.py`)
- nDCG@10 (gain 2^g − 1), P@5 and R@20 (grade ≥ 2 relevant); unjudged = 0.
- Paired randomization test (primary), bootstrap CI, Wilcoxon (secondary), Bonferroni ×3, per-category Holm, rank-biserial effect size.
- RQ2: constraint-violating jobs in each method's top 10 (from human flags), with a non-loser control.
- Agreement: you–LLM, you–second rater, second rater–LLM; method order on the human sample.
- The pipeline was tested end-to-end offline with simulated grades before use.
