# Supervisor set (359 pairs): judge and analysis runbook

Run from the repo root (`D:\dataforge`). Criteria: v1.0, frozen 6 Dec 2026; the three rule sections are
copied word for word into `evals/data/v3_supervisor/criteria_v1.0_rules.md`, which is the judge's system prompt.

## 1. LLM judge (online, paid)

```powershell
pip install anthropic                                   # once
python -m evals.v3.v3_sup_judge --test                  # one tiny call: key and model work
python -m evals.v3.v3_sup_judge --estimate              # token count + cost range, no grading
python -m evals.v3.v3_sup_judge --limit 5               # pilot on 5 pairs (measured cost in llm_judge_meta.json)
python -m evals.v3.v3_sup_judge                         # all 359; resumable, rerun retries failures
```

- Default: Claude (`--provider anthropic`, model `claude-opus-5-5`, key `ANTHROPIC_API_KEY` in `.env`).
  `--provider openai` uses `gpt-4o-2024-08-06` with `OPENAI_API_KEY`. The criteria doc names an OpenAI judge,
  so a Claude judge is a deviation to record in the freeze log (version 1.0 rules unchanged, provider changed).
- Output: `evals/data/v3_supervisor/llm_hidden/` (`grades_llm.csv`, `llm_raw.jsonl`, `llm_judge_meta.json`).
  Do not open `grades_llm.csv` before both human exports exist.

## 2. Analysis (offline, seconds)

This step needs the grade files of both graders. The single grades of grader B are available on request (see `evals/data/v3_supervisor/human/README.md`).

```powershell
python -m evals.v3.v3_sup_analysis --a <grader A export.csv> --b <grader B export.csv> --llm evals\data\v3_supervisor\llm_hidden\grades_llm.csv
```

Writes `evals/results/v3_supervisor/`: `supervisor_analysis.md/.json` (kappa quadratic + linear with
query-bootstrap CIs, confusion matrices, flagged-group agreement, method scores on the human reference and on
LLM labels separately), `disagreements_A_vs_B.csv`, `disagreements_{A,B}_vs_LLM_gap2plus.csv` (fill the
`cause_tag` column by hand), `labels_unblinded.csv`. Partial exports work; only complete queries are scored.

`python -m evals.v3.v3_sup_analysis --dummy` runs the whole pipeline on the two Cursor MODEL runs as a test.
Its output is marked DUMMY and hides all per-method numbers, so nothing leaks while hand grading is open.
