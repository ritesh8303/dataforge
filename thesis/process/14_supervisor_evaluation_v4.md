# Supervisor evaluation and thesis v4 (6–10 Dec 2026)

How every v4 result was produced: data, grading, LLM judge, field check, analysis, drafts. Grader B is an independent M.Sc. student; the name is kept confidential and appears in no thesis or public file.

## 1. Plan (Prof. Ahmed, 6 Dec 2026)
359 query–job pairs from 15 queries (3 per category), two blind human graders (A = author, B), quadratic weighted kappa, human reference = lower of A and B, gpt-4o-2024-08-06 judge reported separately, "not mentioned" kept apart from "not met", query-level bootstrap CIs.

## 2. Data and grading sheet
- Pairs: top-10 pools of semantic, TF-IDF and wizard rankings on the frozen v3 snapshot (500 complete adverts). Sheet: `evals/data/v3_supervisor/grading_sheet_blind.csv/.xlsx` (P001–P359, sha256 93b4c116…); method/rank key in `KEY_do_not_share.csv` (not published).
- Criteria v1.0 frozen 6 Dec 2026: `evals/data/v3_supervisor/criteria_v1.0_rules.md` (sha256 ee2a3ec4…) and the frozen criteria artifact. Changes would need a new version; none were made.
- Grading page: `grading_page.html` (offline, blind, per-grader autosave, CSV export).

## 3. Human grading
- Grader A: 359/359, 7–9 Dec 2026, median 8 s between saves. `human/grades_A_ritesh_2026-12-09.csv` (sha256 9e8772b6…).
- Grader B: 359/359 on 9 Dec 2026, 22:01–22:30 UTC. `human/grades_B_2026-12-09.csv` (sha256 300ccb3d…). Consent by e-mail before grading; B had no other role in DataForge.
- Accepted unchanged, decided before any method score was computed: `human/DECISION_grader_B_accepted.md` (22:33 UTC).
- Grader A's documented interpretations (confirmed by the author 10 Dec): 10 cross-domain analyst adverts graded 3; 4 deliberate 0s on adverts silent on visa/language (deviation from "silence = met"). Grades not changed.
- Excluded: two Cursor model runs of 7 Dec are NOT human labels (`MODEL_GRADES_README.md`); used only as a dummy test with scores hidden.

## 4. LLM judge
- Script `evals/v3/v3_sup_judge.py`; commands in `evals/v3/RUN_SUPERVISOR.md`.
- OpenAI gpt-4o-2024-08-06, temperature 0, strict JSON schema, reason before grade, one pair per call.
- Run 9 Dec 2026 22:35–22:39 UTC: 359 graded, 0 failed, 1,056,701 input / 16,893 output tokens, about US$2.61. Meta: `llm_hidden/llm_judge_meta.json` (prompt sha256 b3b09c26…). The only paid call in this phase, after the human files were in.

## 5. Analysis
- `python -m evals.v3.v3_sup_analysis --a <A> --b <B> --llm llm_hidden/grades_llm.csv`
- Output: `evals/results/v3_supervisor/supervisor_analysis.{md,json}`, disagreement CSVs, `labels_unblinded.csv`. Bootstrap 2,000 query resamples, seed 42, percentile 2.5/97.5; randomization test 100k sign flips, seed 42, Bonferroni ×3.
- RQ2 rule (`constraint_handling()`): not met = reference 0 and ≥1 human blocker; not mentioned = unknown/implicit flag or german_no_language_line.
- Cause tags for judge gaps ≥2 are suggestions (`*_SUGGESTED_TAGS.csv`); originals unchanged.

## 6. Field check (RQ3)
- Author's own reading of 40 adverts on 9 Dec 2026 (23:24 UTC) with `evals/data/v3/field_check_simple.html` → `evals/data/v3/fields_human.csv`. An earlier model-made file was renamed `_model_fields_NOT_HUMAN_2026-12-09_2251.csv` and not used.
- Score: `python -m evals.v3.v3_rq3 score evals/data/v3/fields_human.csv` → `evals/results/v3_rq3.json` (gpt-4o-mini fields, no new API call).

## 7. Re-run check (10 Dec 2026)
- `v3_sup_analysis` re-run from the stored inputs in a clean copy: output identical to `supervisor_analysis.json` except run time and path separators.
- `v3_rq3 score` re-run: `v3_rq3.json` identical.
- Every decimal in the abstract, Ch 4–7, Appendices A–B and the colloquium deck was matched against these result files (258 checked; the only non-matches were LaTeX layout values and an arXiv id).

## 8. Thesis files
v4 drafts in `thesis/manuscript/*_v4_DRAFT.tex`, assembled in `main_v4_DRAFT.tex/.pdf` (82 pages, compiles clean). `main_v3.tex` untouched. Change log: `thesis/manuscript/v4_DRAFT_CHANGES.md`.
