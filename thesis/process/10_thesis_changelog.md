# Thesis changelog

Manuscript folder: `D:\DataForge_Thesis_for_Claude\final_submission\`. The original draft is kept unchanged in `overleaf\`.

| Date | Change | Backup |
|---|---|---|
| 2 Dec | Revised draft: abstract, Chapters 5–7 rewritten around the corrected findings; deviations section 4.12; threats to validity 6.6; literature additions (BEIR, conSultantBERT, JobBERT, SkillSpan, Wu, Du, Zheng, Bruch) + comparison table; appendices (per-query scores, rater disagreements, replication); informal register removed; Smucker pages corrected (583–590 → 623–632) | `overleaf/main.tex` |
| 2 Dec | Truthful label description (rule-generated, auto-confirmed); truncation disclosed; cost reconciled; RQ3 input asymmetry disclosed; appendix C filled (queries, rules, prompt, label distribution) | — |
| 2 Dec | Cover dates set to 1 Nov 2026 – 7 Mar 2027; rater identity, RQ2 script-only, place confirmed | — |
| 4 Dec | Reference fixes: randomization test primary; nDCG attribution (Burges 2005); Malinowski pages removed; Manning evaluation pages 151–175; Armbrust lakehouse-only; DPR dot product; Garcin for offline/online; de Ruijt fairness; Yin "chain of evidence" removed; new subsection on pooling and LLM judges; 7 references added | `main_before_refcheck.tex`, `ref_before_refcheck.bib`, `paper/ieee_paper_before_refcheck.tex` |
| 5 Dec | All 48 online references linked ("Available through:", DOI links, access dates); Yin ISBN; `\harvardurl` defined; abbreviations (+IR, BERT, BEIR; −CRM, RCT, UI); 3 figure/table references added; lone subsection promoted; new section 4.2 "Choice of method and alternatives" | `main_before_phase2.tex`, `ref_before_links.bib` |
| 5 Dec | Operations and data-quality paragraphs (4.3); provenance of semantic scores (4.10); "Silent fallback in the product" (6.6); fourth product implication (7.1); AWS added to abbreviations | `main_before_infra.tex` |
| 5 Dec | New Chapter 4 for v3 (`ch4_methodology_v3.tex`) with new pipeline figure (`figures/fig_pipeline_v3.pdf`) and v3 deviations table; Chapters 1–3 cut and updated in `main_v3.tex` (Ch 2: 36,591 → 28,329 characters); IEEE paper v3 draft (`paper/ieee_paper_v3.tex`, methods only, results pending) | `main_before_cuts.tex`; `main.tex` and `paper/ieee_paper.tex` unchanged |
| 5 Dec | Colloquium slides (13 slides) built as a Claude Slides deck: https://claude.ai/artifact/1UiV9BQUu5HZyATXf7h1Gu | — |

**Current state:** `main.tex` (v2) 81 pages; `main_v3.tex` 77 pages, 0 errors, 0 bibliography warnings, Chapters 1–7 = 73,724 characters (with v2 results still in Chapters 5–7) (limit 82,000; to be fixed in Phase 3).

| Date | Change | Backup |
|---|---|---|
| 10 Dec | Repository tidy-up: v4 files renamed without the `_v4_DRAFT` suffix (`main.tex`, `chapters/`, `appendices/`, `abstract.tex`, `ref.bib`, `figures/fig_pipeline.*`); v2 `main.tex` → `archive/main_v2.tex`, `main_v3.tex` + `ch4_methodology_v3.tex` → `archive/`; `main_before_*`, `ref_before_*` and `thesis/legacy/` removed. Text unchanged (v4 PDF text identical before and after). | `D:\dataforge_backup_2026-12-10_before_cleanup\` and git history (commit 93f75681) |
