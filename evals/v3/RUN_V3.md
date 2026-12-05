# DataForge thesis: v3 evaluation runbook

Run these commands from the repo root (`D:\dataforge`) in PowerShell with your venv active.
Steps marked **online** need internet. Steps marked **you** are manual work.

```powershell
cd D:\dataforge
pip install numpy scipy requests          # once
# Keys go in D:\dataforge\.env: OPENAI_API_KEY (embeddings, locked method)
# optional: VOYAGE_API_KEY (embedding fallback only if OpenAI is unavailable)
```

| # | Command | Time / cost |
|---|---|---|
| 1 | `python -m evals.v3.v3_build_snapshot` (**online**). Builds 500 jobs with complete advert text. If it stops, rerun with `--cached`. | 30–60 min |
| 2 | `python -m evals.v3.v3_rq3 extract` (**online**). gpt-4o-mini fields (as in the proposal) + rule fields for all 500 jobs. | ~5 min, ~$0.20 |
| 3 | `python -m evals.v3.v3_rankings` (**online**). Wizard, TF-IDF, BM25, semantic (OpenAI text-embedding-3-small, the locked method), and the two filter variants. Only if you have no OpenAI access: add `--embedder voyage`, and the thesis must declare it as a deviation. | ~2 min, ~$0.03 |
| 4 | `python -m evals.v3.v3_build_pool --rater author`<br>`python -m evals.v3.v3_build_pool --rater second --second`<br>`python -m evals.v3.v3_rq3 sheet` | seconds; **freezes the data** |
| 5 | **You**: open `evals\data\v3\grading_author_sample.html` and grade **350 pairs** (keys 0–3, then M/N/S). Export the CSV as `evals\data\v3\grades_author.csv`. | **3–4 h** |
| 6 | **You**: open `field_check_human.html`, fill in 40 adverts, export `fields_human.csv` to `evals\data\v3\`. | 2–3 h |
| 7 | **Second rater** (a new, independent person): send them `grading_second_sample.html` (150 pairs, a subset of yours) and `RUBRIC_v3.md`. They return `grades_second.csv`. | about 1.5 h for them |
| 8 | First `python -m evals.v3.v3_llm_judge --test` (one tiny call; proves the key works). Then `python -m evals.v3.v3_llm_judge` (**online**). The script stops at once if the key is rejected (401/403). gpt-4o grades all 1,633 pairs blind. The output goes to `llm_hidden\`. **Do not open it** until steps 5 and 7 are exported. If anything fails, run it again (it resumes). | ~15 min, ~$8–11 |
| 9 | `python -m evals.v3.v3_import_grades evals\data\v3\llm_hidden\grades_llm.csv --rater llm`<br>`python -m evals.v3.v3_import_grades evals\data\v3\grades_author.csv --rater author`<br>`python -m evals.v3.v3_import_grades evals\data\v3\grades_second.csv --rater second` | seconds |
| 10 | `python -m evals.v3.v3_evaluate`<br>`python -m evals.v3.v3_rq3 score` | seconds |
| 11 | Tell Claude "v3 results are ready". | |

## Labelling design (decided 3 Dec 2026)
- **Main labels:** gpt-4o as a blind LLM judge over all 1,633 pooled pairs, using the same frozen rubric.
- **Human validation:** you grade a random sample of 350 pairs (70 per category), drawn from the pool, before seeing any LLM grade. The second rater grades 150 of those.
- **Reported:**
  - κ between you and the LLM
  - κ between you and the second rater
  - κ between the second rater and the LLM
  - the method order on the human sample (mean grade in each method's top-10) compared with the order under the LLM labels
- If you–LLM agreement is poor (κ < 0.6), the thesis says so and leads with the human-sample results.
- This is a change from the proposal's "author labels" plan. Ask Prof. Ahmed first, and declare gpt-4o as a relevance judge in the AI declaration.
- The full-size grading files are in `not_used\` (kept for the record).

## Rules that keep it valid
- Run steps 1–4 once, then **do not change** the snapshot, queries, rankings or fields. `freeze_manifest.json` blocks rebuilding the pool on changed data.
- Grade your sample before looking at any results or LLM grades. The grading file never shows which method found a job.
- Do not use ChatGPT or Claude to fill in YOUR grades. The human sample must be human, or it cannot validate the LLM.
- The second rater must not see your grades.
- Note the date of each step for the thesis (all within the processing period).

## Provider choices (decided 3 Dec 2026)
- **Semantic ranking:** OpenAI `text-embedding-3-small`, as locked in the proposal.
- **RQ3 field extraction:** OpenAI `gpt-4o-mini`, as named in the proposal. Do not use `--provider claude`.
- Both are OpenAI, so there is no provider change to declare. The AI declaration lists the OpenAI API once.
