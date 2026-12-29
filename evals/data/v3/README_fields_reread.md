# Second reading of the 40 RQ3 adverts (29 December 2026)

- `fields_human.csv`: first reading, 9 December 2026. Unchanged. It stays the main reference for RQ3.
- `fields_reread_R1_2026-12-29.csv`: second reading of the same 40 adverts by the same reader (R1 = the author), saved as exported. No entry was corrected.
- `evals/v3/v3_rq3_reread.py` compares the language model and the rules with both readings and writes `evals/results/v3_rq3_reread.json`. Run it from the repository root: `python -m evals.v3.v3_rq3_reread`.

**The second reading was not blind.** The column `seen_earlier_answers` says "no" in every row, and the file is kept as exported.
However, earlier that day, before this reading, the reader had seen a list of 17 doubtful first readings together with the language model's values.
The page itself showed neither the first reading nor any model or rule value.
The value definitions were written on the same day, after the first results were known.
