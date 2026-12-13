# Human grade files (shared copies)

These are the two human grade exports used in the thesis, with the `grader` column set to the codes `A` and `B`.
Grader B's identity is confidential, so no file name, column or path in this repository carries a grader's name.

Only the `grader` column was changed; every other cell is identical to the local exports that
`DECISION_grader_B_accepted.md` records. Because of that change, the SHA-256 checksums below differ
from the ones in the decision record, which belong to the local, unrenamed exports.

| File | SHA-256 of this shared copy |
|---|---|
| `grades_A_2026-12-09.csv` | `211b6bb90a9efd0a5e3eab5ad7446b4c6b906accc93b2de91b70c790af0ab247` |
| `grades_B_2026-12-09.csv` | `20dd494e20e1a13c5d29a2ef48c053e8403ea0000e0498c101093dc21f1557e1` |

Run the analysis with `python evals/v3/v3_sup_analysis.py --a evals/data/v3_supervisor/human/grades_A_2026-12-09.csv --b evals/data/v3_supervisor/human/grades_B_2026-12-09.csv --llm evals/data/v3_supervisor/llm_hidden/grades_llm.csv`.
