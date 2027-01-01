DataForge M.Sc. Thesis — Overleaf upload pack

> **Note (1 January 2027):** The thesis drafts that were in this folder (text, chapters and built PDFs) have been removed from the public repository. Links below to those files no longer work.
==============================================

HOW TO UPLOAD
1. Overleaf -> New Project -> Upload Project
2. Select DataForge_Thesis_Overleaf.zip
3. Settings -> Compiler = pdfLaTeX
4. Settings -> Main document = main.tex
5. Click Recompile (run twice if bibliography looks incomplete)

INCLUDED FILES (project root)
- main.tex          thesis body (all chapters inline)
- uethesis.cls      Prof. Ahmed UE thesis class
- ue-logo.pdf       title-page logo
- ref.bib           Harvard bibliography data
- agsm.bst          Harvard/agsm style (bundled for reliable compile)
- latexmkrc         pdfLaTeX + BibTeX automation

NOT INCLUDED (on purpose)
- chapters/ mirrors (main.tex is the single source of truth)
- IEEE research paper (separate: docs/thesis/paper/)

BEFORE SUPERVISOR SEND
- Replace TODO-MATRICULATION with your real number
- Rewrite AI draft prose in your own words
- Check PDF: title page, abstract, TOC, chapters, references

Compile tip: if refs show as [?], Recompile once more (BibTeX needs a second pass).
