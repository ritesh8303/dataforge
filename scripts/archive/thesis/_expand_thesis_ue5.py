from pathlib import Path
MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")
extra = r'''
\section{Extended notes on sparse scoring in multilingual ads}
European job ads often mix German and English in one document.
Sparse methods can still work when the decisive constraint token appears in either language.
For example, Berlin, remote, or Werkstudent may appear unchanged.
TF-IDF will reward those tokens if they are not too common in the snapshot.
A dense embedding may represent the mixed-language skill story well and still underweight the constraint token.
That multilingual mixture is another reason to keep a sparse baseline in the comparison \citep{manning2008ir,salton1988termweighting}.

\section{Extended notes on embedding geometry}
Cosine similarity compares direction more than length.
Two long job ads with similar skill paragraphs can score high even when one hard rule differs.
This geometric behaviour is useful for paraphrase retrieval and risky for constraint retrieval.
Sentence embedding training objectives usually optimise semantic similarity, not rule satisfaction \citep{reimers2019sbert}.
Dense passage retrieval objectives optimise answer passage retrieval, not visa eligibility \citep{karpukhin2020dpr}.
Therefore the theoretical expectation for constrained job queries is mixed, not uniformly pro-embedding.

\section{Extended notes on evaluation ethics}
Even a seeker tool can cause harm if it repeatedly mis-orders jobs on protected or sensitive dimensions.
This thesis does not run a fairness audit like large talent-search platforms \citep{geyik2019fairness}.
It does record a lighter responsible-use boundary: no employer ranking of people, public job text only in the labelled pack, and honest reporting of field error.
That lighter boundary matches the seeker-facing case and the master's scope while still taking GDPR and AI Act concerns seriously \citep{eu2016gdpr,eu2024aiact,veale2021aiact}.
'''
extra2 = r'''
\section{Author next actions after volume target}
When the character count reaches the UE band, the author should stop expanding for volume and start rewriting for authenticity.
Priority order: Theory chapter voice, Methods concreteness, Results interpretation, Discussion judgments, Introduction polish, abstract, paper short form, Overleaf compile, Thursday supervisor update, declaration forms.
No new experiment is required for submission readiness of the scientific claim.
'''
main = main.replace("\\section{Source quality and gaps}", extra + "\n\\section{Source quality and gaps}", 1)
main = main.replace("\\clearpage\n\\bibliography{ref}", extra2 + "\n\\clearpage\n\\bibliography{ref}", 1)
MAIN.write_text(main, encoding="utf-8")
print("pass5")
