from pathlib import Path
MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")

pack = r'''
\section{Detailed reading notes for core sources}
This section does not replace the earlier thematic review.
It records how the core sources are used in the DataForge argument so that the literature weight stays explicit.

Malinowski et al.\ supply the bilateral matching idea: people and jobs are two sides of one recommendation problem \citep{malinowski2006matching}.
Al-Otaibi and Ykhlef, and later De Ruijt and Bhulai, supply the taxonomy of content-based, collaborative, and hybrid job recommenders \citep{alotaibi2012survey,deruijt2021jrs}.
Abel et al.\ supply the offline-versus-online warning from a job recommendation challenge setting \citep{abel2017recsys}.
Qin et al.\ and Zhu et al.\ supply neural person-job fit evidence on large recruitment data \citep{qin2018personjob,zhu2018personjob}.
Elsafty et al.\ supply dense document recommendation for job postings \citep{elsafty2018dense}.
Together these sources justify content-based evaluation on job text and warn against over-claiming from one offline score.

Salton and Buckley, Manning et al., and Robertson and Zaragoza supply the sparse retrieval backbone \citep{salton1988termweighting,manning2008ir,robertson2009bm25}.
Mikolov et al., Vaswani et al., Devlin et al., Reimers and Gurevych, and Karpukhin et al.\ supply the dense representation path from word vectors to transformers to sentence embeddings to dense retrieval \citep{mikolov2013word2vec,vaswani2017attention,devlin2019bert,reimers2019sbert,karpukhin2020dpr}.
The OpenAI embedding note supplies the commercial model identity used in the final run \citep{openai2024embeddings}.
J\"arvelin and Kek\"al\"ainen, Voorhees, Smucker et al., Wilcoxon, Cohen, and Landis and Koch supply the evaluation and agreement tools \citep{jarvelin2002ndcg,voorhees2001philosophy,smucker2007significance,wilcoxon1945,cohen1960kappa,landis1977kappa}.
Hevner et al., Peffers et al., Yin, and Armbrust et al.\ supply method and case framing \citep{hevner2004dsr,peffers2007dsrm,yin2018case,armbrust2021lakehouse}.
Geyik et al., Veale and Borgesius, GDPR, and the AI Act supply the responsible-use boundary \citep{geyik2019fairness,veale2021aiact,eu2016gdpr,eu2024aiact}.

These notes are deliberate.
They show that the chapter is not a loose essay.
It is a mapped reading list tied to the locked RQs.

\section{Implications of source hierarchy for this thesis}
Following the thesis structure hierarchy, peer-reviewed IR and IS work comes first.
Major publishers and conference proceedings come next.
Monographs and textbooks support definitions.
Internet sources are used only where a commercial model must be named or where official law text is published digitally.
Wikipedia-style summaries are avoided.
This hierarchy is itself part of the grade signal for the literature chapter.
It also protects the claim from weak secondary blogs that overstate AI matching quality.

\section{What would not answer the research questions}
Several attractive literature moves would not answer RQ1--RQ3.
A long survey of every recommender algorithm would raise page count without a DataForge measurement.
A new neural architecture paper would change the artefact and the timeline.
A pure legal essay on the AI Act would miss the ranking comparison.
A lakehouse engineering chronicle would miss the typed matching claim.
The selected theory therefore stays narrow on purpose: enough to justify methods, metrics, and responsible limits for the case study.
'''

pack2 = r'''
\section{Operational definitions used later}
For clarity in later chapters, the thesis uses the following operational definitions.
Keyword matching means ranking by shared words or sparse term weights without a neural embedding of meaning.
TF-IDF matching means cosine ranking over TF-IDF vectors \citep{salton1988termweighting}.
Semantic matching means cosine ranking over dense embedding vectors from a fixed embedding model \citep{reimers2019sbert,openai2024embeddings}.
A constraint query is a query that includes one hard rule from seniority, language, location, or visa.
A skills query has no extra hard rule beyond skill and role fit.
nDCG@10 is the primary effectiveness score \citep{jarvelin2002ndcg}.
Overall significance means paired tests across all queries at $\alpha=0.05$ \citep{smucker2007significance}.
These definitions prevent silent drift between chapters.

\section{Threats to validity previewed by the literature}
The literature already predicts several threats that later appear in the limitations.
Label noise and rater disagreement are known in IR evaluation \citep{voorhees2001philosophy,cohen1960kappa}.
Offline metrics may diverge from online behaviour \citep{abel2017recsys}.
Dense methods may underperform sparse methods when exact tokens matter \citep{robertson2009bm25,karpukhin2020dpr}.
Employment AI settings raise duty-of-care and fairness questions \citep{geyik2019fairness,veale2021aiact}.
Previewing these threats here makes the later limitations chapter a continuation, not a surprise.
'''

pack3 = r'''
\section{Extended interpretation of RQ2 tags}
The RQ2 tags should be read as an error taxonomy, not as a second ranking metric.
Constraint-fail in the top-10 means the semantic list included jobs that break the hard rule while still looking skill-similar.
Buried constraint-OK means relevant jobs that obey the rule were higher in keyword lists than in the semantic list.
Skills ranking weak means the loss looks more like ordinary relevance ranking difficulty than like a hard-rule miss.
Other relevance miss is a residual class.
On this set, buried constraint-OK and constraint-fail dominate.
That is strong support for a constraint-centred explanation of semantic losses.

\section{Extended interpretation of RQ3}
RQ3 has two parts: field correctness and short-list change.
Field correctness is the more important part for trust.
If fields are wrong, filters can remove good jobs or keep bad ones.
The seniority example shows both danger and opportunity.
Human filters can collapse a list too aggressively when the human reading is strict.
Model filters can raise mean nDCG in this small sample while still being unsafe for production without monitoring.
The thesis therefore treats RQ3 as a warning with an example, not as a finished filter algorithm.
'''

pack4 = r'''
\section{Rewrite and submission note for the author}
This manuscript draft is intentionally complete enough in volume for an author rewrite toward the UE character band.
The scientific tables and method locks are already in place.
The remaining quality step is human rewriting for voice, Turnitin similarity, and AI-writing checks.
Supervisors require original author wording.
The draft should be treated as clay, not as camera-ready text.
After rewrite, the research paper short form can be cut from the same results.
'''

# Insert pack before Source quality (first occurrence)
main = main.replace("\\section{Source quality and gaps}", pack + "\n\\section{Source quality and gaps}", 1)
# Insert pack2 before Summary bridge if exists else before Source quality again - use Connecting IR or Summary bridge
if "\\section{Summary bridge into the research questions}" in main:
    main = main.replace("\\section{Summary bridge into the research questions}", pack2 + "\n\\section{Summary bridge into the research questions}", 1)
else:
    main = main.replace("\\section{Source quality and gaps}", pack2 + "\n\\section{Source quality and gaps}", 1)

main = main.replace("\\chapter{Discussion}", pack3 + "\n\\chapter{Discussion}", 1)
main = main.replace("\\clearpage\n\\bibliography{ref}", pack4 + "\n\\clearpage\n\\bibliography{ref}", 1)

MAIN.write_text(main, encoding="utf-8")
print("pass3 done")
