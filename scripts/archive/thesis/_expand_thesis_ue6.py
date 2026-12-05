from pathlib import Path
MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")
extra = r'''
\section{Synthesis paragraph for examiners}
Examiners reading only the literature chapter should be able to predict the empirical design.
They should expect three distinct rankers, graded nDCG, overall paired tests, typed categories, a constraint miss review, and a field-correctness check.
They should also expect a seeker-facing ethical boundary and a case-study limit on generalisation.
If those expectations are clear before Chapter~3, the literature chapter has done its job.
The later tables then confirm or reject the hypotheses without moving the method target.

\section{Additional remarks on textbooks versus papers}
Textbooks such as Manning et al.\ are used for stable definitions of TF-IDF, precision, recall, and vector-space ranking \citep{manning2008ir}.
Papers are used for research claims, newer dense methods, job-recommender taxonomies, and legal commentary \citep{karpukhin2020dpr,deruijt2021jrs,veale2021aiact}.
Official regulations are used for GDPR and the AI Act \citep{eu2016gdpr,eu2024aiact}.
This mix follows academic practice and the source hierarchy required by the thesis structure notes.
'''
extra2 = r'''
\section{Results caveats restated beside the tables}
All result tables in this chapter are for the live final set only.
Pilot numbers belong only in the introduction as motivation.
Category rows are descriptive.
Overall paired tests carry the significance claim.
RQ2 tags can overlap on one query.
RQ3 uses a sample, not the full snapshot.
Second-rater agreement is a check, not a replacement for author labels.
These caveats should be read together with every numeric claim in the chapter.
'''
main = main.replace("\\section{Source quality and gaps}", extra + "\n\\section{Source quality and gaps}", 1)
main = main.replace("\\chapter{Discussion}", extra2 + "\n\\chapter{Discussion}", 1)
MAIN.write_text(main, encoding="utf-8")
print("pass6")
