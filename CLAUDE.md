# DataForge repo: notes for Claude Code

This repo is the case system for an M.Sc. thesis. The full thesis context, rules and open items are in
`D:\DataForge_Thesis_for_Claude\CLAUDE.md`. Read that first for thesis work.

## Thesis evaluation code
- `evals/v3/`: current pipeline. Run everything from the repo root as `python -m evals.v3.<script>`. Steps are in `evals/v3/RUN_V3.md`.
- `evals/data/v3/`: FROZEN on 3 Dec 2026 (`freeze_manifest.json`). Do not change the snapshot, queries, rankings or fields; `v3_build_pool.py` refuses changed inputs.
- `evals/data/v3/llm_hidden/`: LLM-judge grades. Do not open or show them until the author's human grades are exported.
- `evals/final_ranking.py` and the v2 result files are the locked v2 evaluation. Do not modify them.
- The primary significance test is the paired randomization test (`randomization_p`); Wilcoxon is secondary.

## Secrets
`.env` holds `OPENAI_API_KEY`. Never print it, copy it or commit it. `*.env` is git-ignored.
