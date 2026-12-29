# Human grades: what is shared and what is available on request

- Grader A is the author. The single grades of grader A are in `labels_unblinded.csv`.
- The single grades of graders B, C and D are not in this repository. They are available on request.

Available on request:

- `grades_B_2026-12-09.csv`
- `disagreements_A_vs_B.csv`, `disagreements_B_vs_LLM_gap2plus.csv` and its version with suggested tags
- the columns `grade_B` and `grade_ref_lower` (the lower grade of A and B) in `evals/results/v3_supervisor/labels_unblinded.csv`
- the grades, the grading pages and the analysis files of the second round and the re-review (graders C and D)

## What can be recomputed from the public files

- The rankings, the scores on grader A's grades and on the language-model grades, and the agreement between grader A and the language model.
- Not possible without the files on request: every result that uses graders B, C or D, such as the agreement between two graders and the scores on the lower-of-two reference. `supervisor_analysis.md` and `supervisor_analysis.json` hold the first-round totals only.

`evals/v3/v3_sup_analysis.py` needs both first-round grade files, so it does not run in full on the public files alone.
