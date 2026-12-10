# Decisions log

Each entry: date · decision · options considered · reason · consequence.

**D1 (2 Dec): Redo the evaluation with real relevance judgments (Option A).**
- Options: (A) re-grade by hand and re-run; (B) keep the rule labels and reframe the thesis as "agreement with a lexical rule".
- Reason: B is honest but much weaker. A fits the timeline (hand-in 28 Feb).
- Consequence: the v3 pipeline in `evals/v3/`.

**D2 (2 Dec): Enlarge the snapshot to 500 jobs with complete advert text.**
- Reason: 98 of 120 adverts were truncated (F4), and 7 of 10 visa queries had nothing to find. Labelling effort depends on the pool, not on corpus size.
- Consequence: `v3_build_snapshot.py` with quotas per constraint (90 visa-related).

**D3 (2 Dec): New natural-language queries (50, 10 per category).**
- Reason: the old template ("Constraint: X …") and repeated tokens favoured exact-match methods.
- Consequence: `evals/data/v3/queries_v3.json`.

**D4 (2 Dec): Add BM25 as a supplementary sparse control.**
- Reason: an examiner would expect it; BEIR shows BM25 is a strong zero-shot baseline.
- Consequence: `bm25_rank` in `v3_rankings.py`. Reported as supplementary, not as a fourth main method.

**D5 (2–3 Dec): Use OpenAI only. Claude/Voyage options were built but not used.**
- Options: Claude for RQ3 field extraction; Voyage embeddings.
- Reason: Anthropic offers no embedding model (Claude docs), and the proposal names OpenAI text-embedding-3-small and gpt-4o-mini. Staying with them means no provider deviation.

**D6 (3 Dec): Grade the full pool of 1,633 pairs** (top 10 of all methods plus both RQ3 filter lists).
- Options: 1,480 pairs (filter lists to rank 5); 1,417 pairs (no filter lists).
- Reason: every reported score is fully judged.

**D7 (3 Dec): Main labels from a blind LLM judge (gpt-4o), validated by human samples.**
- Design: the author grades 350 random pooled pairs (70 per category); a new second rater grades 150 of them. Agreement (κ) and the method order on the human sample are reported. If you–LLM κ < 0.6, the thesis leads with the human-sample results.
- Reason: cuts the author's grading from about 21 h to 6–7 h. Supported by Upadhyay et al. 2024; the risks are noted by Faggioli et al. 2023 and Clarke & Dietz 2024.
- Consequence: `v3_llm_judge.py`, `v3_build_sample.py`. This needs Prof. Ahmed's approval (a change from the proposal's "author labels").

**D8 (4 Dec): Primary significance test = paired randomization test; Wilcoxon kept as a secondary check.**
- Reason: Smucker et al. (2007), the paper cited for the testing approach, recommend against Wilcoxon for IR.
- Consequence: all conclusions unchanged ([06](06_statistics.md)); recorded in the thesis deviations table.

**D9 (5 Dec): Prof. Ahmed's template governs all formatting conflicts** with the Handreichung and Lecture 02 (margins, font, captions, link colour, page order, declaration, bibliography style).
- Reason: author's decision; supervisor discretion is explicitly allowed by the Handreichung.

**D10 (5 Dec): Length (A1) is left until the Phase 3 rewrite; the author's own rewrite (A11) happens at the end.**

**D11 (5 Dec): Two manuscript files.** `main.tex` stays the consistent v2 draft; `main_v3.tex` is the working file for the final thesis (new Chapter 4 in `ch4_methodology_v3.tex`, Chapters 1–3 cut). Reason: Chapters 5–7 can only be rewritten once the v3 grades exist; mixing v3 methods with v2 results in one file would be inconsistent.

**D12 (5 Dec): Scripts stop on HTTP 401/403.** Applied to `v3_rq3.py` and `v3_llm_judge.py`; `v3_llm_judge.py --test` makes one tiny call to check the key without grading any pair. Reason: a rejected key would otherwise write "unclear" fields or empty grades. Tested offline with a fake key (both stop after the first call). Recorded in the v3 deviations table; no result changes ([13](13_provider_check.md)).

**D13 (5 Dec): Length cut in Chapter 2.** 36,591 → 28,329 characters by removing repetition (method details repeated from Chapter 4, duplicated Garcin/Elsafty/Qin passages, the "why this method fits" subsection already covered in 4.3). No source dropped (checked: same citation keys before and after).

**D14 (6 Dec): Supervisor plan adopted** (Section 1 of [14](14_supervisor_evaluation_v4.md)); criteria v1.0 frozen.
**D15 (9 Dec, delegated by the author): grader B's identity confidential; no practice round; RQ2 "not met" = reference 0 and ≥1 human blocker; RQ3 narrowed to the 40-advert field check; filter-then-rank and BM25 grading moved to future work.**
**D16 (9 Dec 22:33 UTC): grader B's file accepted unchanged**, before any method score existed.
**D17 (10 Dec): grader A's 10 cross-domain 3s and 4 silence-based 0s are reported as deliberate interpretations, not corrected** (author's confirmation).
**D18 (10 Dec): Efron & Tibshirani cited by ISBN (Routledge) instead of an unverified Springer DOI.**
