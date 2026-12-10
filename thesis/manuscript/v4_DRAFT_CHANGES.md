# v4 method and limitations draft (9 Dec 2026)

Drafted with Claude for the supervisor evaluation plan (Prof. Ahmed, 6 Dec 2026). **Nothing existing was changed or deleted.** `main_v3.tex` and `ch4_methodology_v3.tex` are as they were.

Plain text on purpose: rewrite every sentence in your own words before it goes to anyone.

## Files

| File | What it is | How to try it |
|---|---|---|
| `ch4_methodology_v4_DRAFT.tex` | Full Chapter 4 for the 359-pair design | In a copy of `main_v3.tex`, change `\input{ch4_methodology_v3}` to `\input{ch4_methodology_v4_DRAFT}` |
| `ch6_limitations_v4_DRAFT.tex` | New section 6.x "Threats to validity and limitations" | In a copy of `main_v3.tex`, replace that section (lines 918–952) with `\input{ch6_limitations_v4_DRAFT}` |
| `ref_additions_v4_DRAFT.bib` | Cohen 1968 (weighted kappa), Efron & Tibshirani 1993 (bootstrap) | Read them, then copy into `ref.bib` |

Not compiled (no LaTeX here). Braces, environments and cross-references were checked by script; every `\ref` points at a label that exists.

## Markers

- `\PH{...}` red **[NUMBER: ...]**: fill in after grading and the judge run. Nothing numeric about results is in the text.
- `\authorcheck{...}` red **[AUTHOR TO CONFIRM: ...]**: a fact or decision only you or Prof. Ahmed can give.
- `% KEPT FROM v3` / `% CHANGED` / `% NEW` comments above each section.

## Chapter 4: kept, changed, removed

**Kept word for word:** Case system: DataForge; Job snapshot paragraph; the first paragraphs of "Choice of method" (A/B test, literature-only, new model); RQ3 field-check paragraph; silent-fallback paragraph (in Ch 6).

**Changed:** Research design; Earlier evaluations (now also explains the 3 Dec LLM-first plan and the 5 supervisor changes); Queries; Ranking methods (BM25 and filter lists marked as not graded); Metrics and tests (Recall@20 dropped, P@10 and mean grade added as in `v3_sup_analysis.py`; per-category Holm tests removed because 3 queries/category, now descriptive); RQ2; Model cost; Run order; Deviations table.

**New:** Evaluation set (selection by pool size, seed 20261206, 359 pairs / 215 adverts / 12 found by all three, blinding, manifest); Grading criteria v1.0 (scale, not mentioned vs not met, four hard requirements, CEFR mapping, steps, ungradable); Human grading (A/B, grading page, lock rule, lower-of-two reference, disclosure that the Cursor model test grades are not labels); Language-model judge (gpt-4o-2024-08-06, temp 0, structured JSON, reason first, one pair per call); Agreement analysis (quadratic weighted kappa + equation, linear, confusion matrices, query-level bootstrap, disagreement cause tags, flagged group).

**Removed from Chapter 4 (still in v3 file):** example-query table (replaced by the 15 graded queries), rubric DF-SR-2026-12 (silence = 0), 1,633-pair LLM labelling and the 350/150 validation sample, kappa < 0.6 decision rule, Recall@20, per-category Holm tests, pipeline figure (needs redrawing; it still shows BM25 and 1,633 pairs).

## Chapter 6 limitations

The old section described the rule-made labels of the first run. Those results are dropped, so it is replaced, not edited. New paragraphs: few queries per category (main limit), which queries were drawn (all 3 language queries ask for German, none English-only), pooling, human graders, lower-of-two reference, "not mentioned" treated as met, frozen criteria, LLM judge, snapshot/model, offline, earlier evaluations, silent fallback (kept).

## Decisions taken (9 Dec 2026, Ritesh: "do what you think is best"; grader B stays confidential)

1. **RQ3 rescoped:** answered by the 40-advert human field check only. The filter-then-rank comparison and BM25 move to future work (Ch 7), because they could only be scored with model grades of pairs no person graded. Recorded in the deviations table and in a new limitation. The v3 field-check page exists (`evals/data/v3/field_check_human.html`) but no human reading has been saved yet; it is free (no API calls), about 2–3 hours.
2. **RQ2 rule fixed before unblinding:** *not met* = human reference grade 0 and at least one grader recorded a blocker; *not mentioned* = otherwise either grader set the unknown or implicit-language flag, or the script flagged a German ad without a language line. Human labels only. Now in `evals/v3/v3_sup_analysis.py` (see below).
3. **Grader B confidential:** "an independent grader who was not involved in building DataForge". No name, no gender. **The grading CSV exports and the old model-grade file names contain the name, so keep them out of any appendix or shared replication pack; rename to A/B first.**
4. **Practice pairs:** text says none were used (no calibration round), added as a deviation and a limitation. Change it if you do run practice pairs.
5. **No kappa threshold:** stated as fact (the frozen criteria fix none). Kappa bands are descriptive only.
6. **3 Dec LLM-first plan:** checked that no grade was collected (`pairs_author*.csv` and `pairs_second_sample.csv` have empty grade columns; no judge output exists). Marker removed.
7. **Sensitivity:** scores on grader A alone and grader B alone are now reported next to the lower-of-two reference.

## Still open (red markers left in the text)

- Grader B: confirm "not involved in building DataForge"; add "M.Sc. student" only if true; confirm consent.
- RQ3 field-check date; all `\PH{}` numbers after grading and the judge run.
- Cohen 1968 and Efron & Tibshirani 1993: read, then copy from `ref_additions_v4_DRAFT.bib` into `ref.bib`.
- Redraw the pipeline figure.

## Analysis script change (`evals/v3/v3_sup_analysis.py`, 9 Dec 2026)

- New `constraint_handling()`: per constraint query and method, top-10 counts of not met / not mentioned / other, split by whether semantic loses to TF-IDF or the wizard on nDCG@10 (human reference). Written to `supervisor_analysis.json` (`rq2_constraint_handling`) and a table in `supervisor_analysis.md`.
- Scores on A alone and B alone added.
- Dummy run hides all per-method numbers, as before. Tested on the Cursor model grades in a copy (12 constraint queries counted, numbers hidden). No API calls.
- Backup of the previous version: `evals/data/v3_supervisor/_backup_v3_sup_analysis_2026-12-09_before_rq2.py`.
- On your machine's Linux VM, scipy was missing; on Windows it should already be installed (`pip install scipy` if not).

## Also needs updating later (not done here)

Chapter 3: RQ3 wording and H3 (filter) to match the rescope, "ten queries each" text; Chapter 7 future work: add BM25 and filter-then-rank, Chapter 5 and 7, abstract, Appendix C (labelling rules section should point to criteria v1.0), the pipeline figure, and `RUN_SUPERVISOR.md` (still says the default provider is Claude; the script default is OpenAI).

## RQ3 field check done (9 Dec 2026, 23:24 UTC)

- `evals/data/v3/fields_human.csv` = Ritesh's hand reading (40 adverts, exported from field_check_simple.html; no batch files behind it; differs from the earlier model file on 69 of 200 values).
- The earlier model-made file is kept as `evals/data/v3/_model_fields_NOT_HUMAN_2026-12-09_2251.csv` (with `_fields_a.json`, `_fields_b.json`). Never report it as a human reading.
- Results: `evals/results/v3_rq3.json`. Draft section: `ch5_rq3_results_v4_DRAFT.tex`. Model accuracy: seniority 57.5%, language 55%, city 85%, visa 85%, work mode 57.5% (mean of 4 proposal fields 70.6%; rules 57.5%).

## Results filled in (9 Dec 2026, after both human sets, the judge run and the analysis)

- New: `ch5_results_v4_DRAFT.tex` (full Chapter 5: grade distributions, A–B agreement, RQ1 on human reference with tests, sensitivity on A alone / B alone, per-category description, RQ2 counts, LLM judge section kept separate, then `\input{ch5_rq3_results_v4_DRAFT}`). Replaces Chapter 5 of `main_v3.tex` (old numbers).
- Ch 4 and Ch 6: every `[NUMBER]` filled from `evals/results/v3_supervisor/supervisor_analysis.md`, `llm_judge_meta.json` and `evals/results/v3_rq3.json`.
- Ch 6: new paragraph "Grading speed and use of the scale" (Grader B 29 min, 3 s/pair, only 0/3, no reasons; Grader A median 8 s, almost binary). Grader B stays anonymous.
- Headline: human reference nDCG@10 semantic 0.52, TF-IDF 0.35, wizard 0.35 (11 queries), not significant (semantic–TF-IDF p = 0.16). Human kappa 0.36; judge vs reference 0.28.

Left for you (red markers): tag the causes in `disagreements_A_vs_LLM_gap2plus.csv` and `disagreements_B_vs_LLM_gap2plus.csv` (hand task, no API), the per-query appendix letter, Grader B consent / "not involved", the two references, the pipeline figure.

## Author items worked on (10 Dec 2026)

- **Cause tags (suggestions):** `evals/results/v3_supervisor/disagreements_A_vs_LLM_gap2plus_SUGGESTED_TAGS.csv` and `..._B_vs_LLM_gap2plus_SUGGESTED_TAGS.csv`. The original CSVs are unchanged. New columns: `cause_tag_SUGGESTED`, `judge_misapplied_rule_SUGGESTED`, `human_grade_doubtful_SUGGESTED`, `note_SUGGESTED`. A vs LLM (74): role fit 41, seniority 14, blocker-other 9, blocker-language 8, blocker-visa 2; judge misapplied a rule in 19, human 3 doubtful in 10. B vs LLM (52): role fit 25, seniority 15, blockers 12; judge misapplied in 9. Ch 5 and Ch 6 quote the A numbers; change them if you change tags.
- **Appendix A:** `app_perquery_v4_DRAFT.tex` (label `app:perquery`, first appendix), with per-query nDCG@10 on the human reference and the judge. Ch 5 now refers to it. Appendix B "Second-rater details" in `main_v3.tex` still describes the old rater pack and needs replacing (keep Grader B anonymous).
- **Pipeline figure:** `figures/fig_pipeline_v4_DRAFT.tex` + `.pdf` (compiled on your machine, no errors). Ch 4 now includes it as `fig:pipeline`.

## Your reading checklist for the two new references

**Cohen (1968), Weighted kappa, Psychological Bulletin 70(4), 213–220, doi 10.1037/h0026256**
- Check the definition of weighted kappa (weights on disagreement cells, observed vs expected weighted proportions) matches Equation `eq:wkappa`.
- Note the page where the weighted formula is given, and cite that page, not 213–220.
- Check what Cohen says about choosing weights. Quadratic weights are usually linked to Fleiss & Cohen (1973) (kappa ≈ intraclass correlation); if you want to justify "quadratic", you may need that paper too.
- Confirm the bib details (volume, issue, pages, DOI).

**Efron & Tibshirani (1993), An Introduction to the Bootstrap, Chapman & Hall**
- Find the chapter on the percentile confidence interval (around ch. 13) and cite those pages.
- Check that resampling whole queries (a cluster/block bootstrap) is a fair use: look for their discussion of resampling independent units when data are grouped, and say in one sentence that queries are the independent units.
- Confirm 2,000 resamples is in line with their advice for percentile intervals (they suggest at least ~1,000 for intervals).
- Confirm publisher, place and year (first published 1993; New York: Chapman & Hall).

## 10 Dec 2026 (Ritesh: "decide yourself")

- **Appendix B replaced** (draft): `app_rater_v4_DRAFT.tex`, "Human grading details" (label `app:rater`): set-up, timing table, disagreements, and the grader-A errors found after unblinding. Grader B anonymous.
- **Ch 6:** new paragraph "Grader A's own errors": 10 doubtful grade-3 pairs (possible leniency) and 4 pairs graded 0 only because the ad was silent on visa/relocation/language support (P014, P141, P151 visa; P145 language), against the "silence = met" rule. Grades left unchanged (frozen before unblinding).
- **Cause tags:** the SUGGESTED tags are the working tags; text and CSVs still mark them as author-to-confirm.
- **Whole thesis assembled:** `main_v4_DRAFT.tex` (copy of main_v3.tex wired to all v4 drafts, bibliography `ref_v4_DRAFT.bib` = ref.bib + the two new entries). Compiled on your machine: 82 pages, no errors, no undefined references or citations. `main_v3.tex` unchanged.
- **Still v3 text inside main_v4_DRAFT:** abstract, Ch 1–3 (RQ3/H3 wording, "ten queries each"), Ch 6 apart from the limitations section (it still discusses old results), Ch 7, Appendix C (replication list: old 120-job snapshot). These must be rewritten next.
- **Colloquium Q&A doc:** two corrections sent to the colloquium thread (visa answer, language-field answer).

## 10 Dec 2026, later: whole thesis on v4

New files (main_v3.tex unchanged): `abstract_v4_DRAFT.tex`, `ch1_introduction_v4_DRAFT.tex` (pilot numbers removed, objectives and "what this work adds" updated), `ch2_theory_v4_DRAFT.tex` (word for word except 5 sentences: BM25 control x2, "ten queries", old rubric, comparison-table row), `ch3_research_questions_v4_DRAFT.tex` (RQs and H1-H4 kept as registered; H3 marked not tested), `ch6_discussion_v4_DRAFT.tex` (full Ch 6, inputs the limitations), `ch7_implications_v4_DRAFT.tex` (full Ch 7; responsible-use section kept word for word), `app_replication_v4_DRAFT.tex` (Appendix C: v3 artefacts, all 50 queries with the 15 graded marked, criteria pointer, v3 enrichment prompt).
`main_v4_DRAFT.tex` now inputs every v4 file. Compiled: 81 pages, no errors, no undefined references or citations.
Length: about 90,700 characters without spaces from Chapter 1 to the bibliography (pdftotext, includes tables, captions and page headers), so probably above the 72,000-82,000 band. Cut while rewriting; Chapter 2 is the largest.
Main change of story: the old "TF-IDF best, language is the semantic weakness" is gone. Now: semantic highest on human reference but not significant and grader-dependent; German-language queries are where semantic did best; LLM judge not a safe substitute; H1/H2 not supported, H3 not tested, H4 supported.

## 2026-12-10 — Ritesh's answers applied (backup: _backup_2026-12-10_before_ritesh_answers/)
- Grader B: only role was grading, no DataForge contribution; consent by e-mail before grading. Authorchecks removed (ch4 x2, app B).
- Grader A's 10 cross-domain 3s: reframed from "leniency/errors" to a documented interpretation (a data analyst works with data from any domain); ch5, ch6 limitations (paragraph renamed "Grader A's interpretations"), app B.
- Grader A's 4 silence-based 0s: now a deliberate, documented departure from "silence = met"; new row in tab:deviations; ch6 discussion, limitations, app B.
- Citations: cohen1968weighted cited in ch4 (title fixed: "...agreement *with* provision...", checked on PubMed 19673146); efron1993bootstrap cited with pp. 168-177 (ch. 13, percentile intervals; matches np.percentile 2.5/97.5 in v3_sup_analysis.py). Remaining authorcheck: narrow Cohen page after reading.
- Recompiled: 82 pages, 0 errors, 0 undefined.
