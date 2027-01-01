# Thesis manuscript

> **Note (1 January 2027):** The thesis drafts that were in this folder (text, chapters and built PDFs) have been removed from the public repository. Links below to those files no longer work.

*When Semantic Job Matching Helps, and When It Does Not: A Case Study on DataForge* (M.Sc. Data Science, UE).

## Current version (v4, supervisor evaluation)

| Path | Contents |
|---|---|
| `main.tex` / `main.pdf` | Thesis entry point and latest build |
| `abstract.tex` | Abstract |
| `chapters/` | `ch1_introduction` … `ch7_implications` (`ch5_rq3_results` and `ch6_limitations` are `\input` from Ch 5 and Ch 6) |
| `appendices/` | A per-query scores, B rater agreement, C replication |
| `figures/` | `fig_pipeline.tex` (TikZ source) and `fig_pipeline.pdf` |
| `ref.bib` | Bibliography (Harvard, `agsm.bst`) |
| `uethesis.cls`, `agsm.bst`, `ue-logo.pdf` | Prof. Ahmed's template: do not change |
| `CHANGES_v4.md` | What changed from v3 to v4, and the decisions behind it |
| `paper/` | IEEE paper drafts (compile on Overleaf with `IEEEtran`) |
| `archive/` | Earlier drafts: `main_v2.tex` (v2, rule-made labels) and `main_v3.tex` + `ch4_methodology_v3.tex` (v3 method), with their PDFs and figures |

## Build

```powershell
cd thesis\manuscript
latexmk -pdf main.tex
```

Same as `pdflatex main; bibtex main; pdflatex main; pdflatex main`. The archived drafts build the same way from `archive\` (`latexmk -pdf main_v3.tex`); their `latexmkrc` finds the template one folder up.

Build output (`*.aux`, `*.log`, …) is git-ignored.
