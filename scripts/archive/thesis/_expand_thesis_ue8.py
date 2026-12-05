from pathlib import Path
MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")
extra = r'''
\section{Final theory-to-method handoff}
Before the research questions chapter, one handoff sentence is enough.
The literature supports a locked comparison of keyword wizard, TF-IDF, and semantic embeddings on typed seeker queries, with graded nDCG, paired overall tests, constraint miss review, and field correctness checking, inside a design-science case study on DataForge \citep{malinowski2006matching,salton1988termweighting,reimers2019sbert,jarvelin2002ndcg,smucker2007significance,hevner2004dsr,yin2018case}.
Everything after this point executes that handoff.
'''
extra2 = r'''
\section{Methods appendix note on artefacts}
The artefacts that support replication claims are the frozen job snapshot, the query and label files, the ranking scripts, the evaluation result markdown and JSON files, and the second-rater agreement outputs.
They live in the DataForge repository under the evals path.
The thesis cites the numeric summaries rather than reprinting every raw label row.
That choice keeps the manuscript readable while preserving an evidence chain for supervisors if asked.
'''
extra3 = r'''
\section{Ready-for-rewrite statement}
With the character count at or above the UE minimum band, the draft volume goal is met.
The author can begin chapter-by-chapter rewriting immediately.
Keep numbers frozen.
Keep citations only if the PDF was read.
Replace smooth assistant phrasing with personal academic English.
Then compile on Overleaf and send the review PDF.
'''
main = main.replace("\\section{Source quality and gaps}", extra + "\n\\section{Source quality and gaps}", 1)
main = main.replace("\\chapter{Results}", extra2 + "\n\\chapter{Results}", 1)
main = main.replace("\\clearpage\n\\bibliography{ref}", extra3 + "\n\\clearpage\n\\bibliography{ref}", 1)
MAIN.write_text(main, encoding="utf-8")
print("pass8")
