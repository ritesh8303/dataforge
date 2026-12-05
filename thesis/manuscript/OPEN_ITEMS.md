# Open items before submission

`DataForge_Thesis_REVISED_DRAFT.pdf` shows each item below as a red **[AUTHOR TO CONFIRM: …]** marker.
To list all of them, search `main.tex` for `\authorcheck`. Remove each marker once you've filled it in.

## Resolved on 2 Dec 2026
- The rater is the same person who did the v2.0 pack. The text now says this directly.
- The cover page now shows the processing period 1 Nov 2026 – 7 Mar 2027 and a submission date of 28 Feb 2027. Change it to your actual hand-in date.
- The Place line stays Potsdam, and the markers are removed.
- RQ2 now says the tags come from the script only.
- The RQ3 deviation now gives its reason as the fact that no manual reading was carried out.
- For the eight all-zero queries, the text now says what the data shows: 2 have relevant jobs further down the lists, and 6 have none in the top 20.
- Wilcoxon: both sets of p-values are now reported, and the settings used for the re-computation are stated.
- seniority_01: the text now names the off-topic high grades as a threat to validity.

## Read from D:\dataforge on 2 Dec 2026: what the code shows
- **Labels:** generated entirely by `suggest_final_labels.py` (keyword overlap + regex). "author_confirmed" and "author_ok = yes" are set by the script automatically. 0 of 737 grades were changed by hand. Your own manual grades agree with them only at chance (κ = −0.03, n = 20). **This is now the main threat. It requires either re-labelling or a reframed thesis (see below).**
- **Snapshot:** 72 of 120 descriptions are cut at 4,000 characters, 26 at 300, and 22 are complete. The thesis now says so.
- **Embedding cut:** inputs are cut at 8,000 characters, but no job text is longer than 4,168, so the cut has no effect. No job has an ai_summary, so all three rankers saw the same text.
- **Cost:** the logged 73k tokens match the 354k characters of stored text. Resolved.
- **Wilcoxon:** the original script used a hand-written normal approximation. Both sets of p-values are now reported.
- **RQ3:** the model saw only the first 1,500 characters of each description, while the rules read the whole description. This is now disclosed.
- **Pre-audit scores:** not kept. The text now says so.
- **Appendix C:** filled with the query list, the rules, the prompt and the label distribution.
- **Still open:** the repository link or DOI (1 red marker).

## Decision needed: the labels
The ranking results (RQ1, RQ2, the filter part of RQ3) are measured against a keyword rule, not human relevance.
- **Option A (recommended):** re-grade by hand a pooled set: the top 10 from each of the three rankers for all 50 queries (roughly 800–1,000 pairs, about 8–12 hours). Then re-run the metrics and update Chapters 5–7.
- **Option B:** keep the labels and reframe the thesis as "agreement with a lexical rule". This is honest but much weaker.
- Discuss with Prof. Ahmed either way.

## Not fixable by editing (new work recommended)
- Hand-check the 40 RQ3 jobs × 4 fields (about 2–3 h). This turns "agreement" back into "accuracy", as the proposal intended.
- Ask a new rater to grade 40 pairs taken **from the main-table label set**.

## Administrative
- **AI declaration:** the Claude row has been added. Make the table and the ticked statements literally true, especially "I have marked the passages", after you rewrite.
- **Timeline:** the evaluation ran 24–31 Oct 2026, before the official start on 1 Nov 2026. Clarify this with Prof. Ahmed.
- **Front-matter order:** check it against `Thesis_Structure`.
- **IEEE paper:** IEEEtran is not installed on this machine, so compile `paper/ieee_paper.tex` on Overleaf.
- **Length:** the main text is about 77,200 characters without spaces (target 72,000–82,000). Re-check after rewriting.

## What changed in this draft
- Abstract, Results, Discussion and Implications were rewritten around the corrected findings: language is the clear weakness, location is not.
- New analyses, run on your existing per-query file:
  - Bonferroni correction
  - sensitivity analysis without the 8 all-zero queries
  - per-category Holm tests
  - RQ2 control comparison: 7 of the 14 non-losing constraint queries also show the patterns
- All three agreement comparisons are reported, κ = 0.257 is stated honestly, and the reconstructed weighted κ was removed.
- RQ3 is reframed as agreement with a rule reference. "Human filter" was renamed "rule filter" throughout.
- New section 4.12 lists the deviations from the registered plan. New threats-to-validity section (6.6).
- Literature additions, all verified: BEIR, conSultantBERT, JobBERT, SkillSpan, Wu et al. 2024, Du et al. 2024, Zheng et al. 2023, Bruch et al. 2024. Also a comparison table of related studies and a source-quality note on Al-Otaibi.
- Citation fixes: Smucker et al. pages corrected from 583–590 to 623–632 (4 places), the Hevner/Peffers range split, and "cf." made consistent.
- Informal phrases, the broken sentence and repeated passages were removed. New appendices: per-query scores, second-rater disagreements, replication material.
- IEEE paper aligned with all of the above.

## Not changed (needs you)
- Page ranges that cover a whole article (e.g. "pp. 5127–5142"). The Handreichung asks for the specific page, or "ff.", which means checking each source.

## v3 re-evaluation (built 2 Dec 2026, chosen option A)
The pipeline is in `D:\dataforge\evals\v3\`. Follow `RUN_V3.md` there. It covers:
- a 500-job snapshot with complete advert text
- 50 natural queries
- BM25 added
- blind human grading
- an independent second rater
- a 40-advert human field check
- filter-then-rank

Once the results exist, Chapters 4–7, the abstract and the paper get rewritten around them.
