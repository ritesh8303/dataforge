DataForge thesis pack for Claude
================================

Author: Ritesh Rakesh Jadhav
Title: When Semantic Job Matching Helps, and When It Does Not: A Case Study on DataForge
Supervisors: Prof. Dr. Iftikhar Ahmed; Dr. Ila Chandrakar
Hand-in (approved proposal): 23 March 2027, or 13 April 2027 if extended
Cover in overleaf/main.tex matches that proposal window.

CANONICAL THESIS (edit this)
----------------------------
overleaf/main.tex          single-file thesis (Ahmed uethesis.cls)
overleaf/ref.bib           Harvard bibliography (agsm)
overleaf/uethesis.cls      do not restyle unless asked
overleaf/agsm.bst
overleaf/ue-logo.pdf       required for compile
overleaf/figures/*.pdf     figures included by main.tex
overleaf/README.md
DataForge_Thesis.pdf       latest compiled PDF (62 pages)

Compile: pdfLaTeX + BibTeX, main document main.tex, TeX Live 2024+.

ALSO INCLUDED
-------------
paper/                     IEEE short paper (keep numbers aligned with thesis)
sources/                   locked proposal PDF
guidelines/                UE Handreichung, thesis structure, lecture extracts
control/                   MASTER, RULES, AUTHORING, STYLE, status, lit outline
progress/                  weekly email drafts
numbers/                   live eval summaries the thesis numbers come from
                           (final_matching_eval_live, rq2_miss_review, rq3_field_check,
                            second-rater agreement). Do not invent new scores.

NOT INCLUDED (on purpose)
-------------------------
Old chapter split files and _overleaf_pack (superseded by main.tex).
LaTeX build logs, aux, and one-off patch scripts.
Product code, job snapshot JSON, and API keys.

Locked live numbers (do not change without a new eval run)
----------------------------------------------------------
TF-IDF nDCG@10 0.4963; semantic 0.4028; wizard 0.2821
RQ3 mean field accuracy 76.9% vs deterministic DE/EN text-check rules (not a second human pass)
Seniority accuracy 52.5%
API cost ~US.00145 for 170 embedding calls
Unweighted kappa 0.599; linear-weighted kappa 0.660 (n=40)
RQ2 walkthrough query: final_location_03 (Munich), not final_location_04
Model-filter collapse example: final_visa_01


