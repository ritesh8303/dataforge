# Research paper — IEEE conference format

**Status:** IEEE `IEEEtran` conference draft (locked format).  
**File:** [`ieee_paper.tex`](ieee_paper.tex)  
**Same study as thesis / Proposal Revised 2.0.**

## IEEE format checklist (this draft)

| Item | Status |
|------|--------|
| `\documentclass[conference]{IEEEtran}` | Yes |
| Title + author block + affiliation | Yes |
| One-paragraph abstract (no citations) | Yes |
| Index Terms (`IEEEkeywords`) | Yes |
| Numbered sections: Intro → Related Work → System → Method → Results → Discussion → Conclusion | Yes |
| Unnumbered Acknowledgment | Yes |
| IEEE-style numbered bibliography (`thebibliography` + `cite`) | Yes |
| Tables with captions above | Yes |
| Two-column conference layout (class default) | Yes |

## Compile

1. Overleaf: New project from **IEEE Conference Template**, replace with `ieee_paper.tex`, or upload this file into a project that has `IEEEtran.cls`.
2. Local: `pdflatex ieee_paper.tex` (twice if needed for refs).
3. Do **not** use Harvard/`uethesis` for this paper — thesis stays Harvard; paper stays IEEE.

## You must still

1. Rewrite prose in your own words (AI draft ≠ submit).  
2. Confirm email / affiliation line if Ahmed wants a specific form.  
3. Compile PDF and submit with the thesis package.
