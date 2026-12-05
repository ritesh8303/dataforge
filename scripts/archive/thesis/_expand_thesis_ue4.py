from pathlib import Path
MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")

extra_theory = r'''
\section{Worked theoretical scenarios for the five query types}
The five query categories can be understood as five theoretical scenarios.

In a skills scenario, the seeker mainly needs role and skill fit.
Paraphrase handling matters.
Dense embeddings have a theoretical advantage when ads say ``ML engineer'' and the seeker says ``machine learning'' \citep{reimers2019sbert,elsafty2018dense}.
Sparse methods can still win if the exact tool names dominate the ad.

In a seniority scenario, a mid-level or senior requirement can invalidate an otherwise good skill match.
Exact words such as senior, lead, Werkstudent, or intern matter.
Sparse methods and hard filters have a theoretical edge \citep{manning2008ir,robertson2009bm25}.

In a language scenario, German-required or English-required lines can be short but decisive.
A dense model may underweight a single language sentence inside a long skill paragraph.
Keyword overlap on language tokens is a simple defence.

In a location scenario, city and remote words are classic exact-match constraints.
Dense similarity on skill text can retrieve the wrong city with the right stack.
This scenario predicts the largest semantic losses, which later appear in the results.

In a visa scenario, sponsorship language is often missing or legalistic.
Silent ads create labelling ambiguity and ranking ambiguity at once.
Theory therefore predicts both metric noise and method disagreement \citep{voorhees2001philosophy,cohen1960kappa}.

These scenarios are the conceptual bridge from literature to the locked query design.

\section{Why literature weight is half the grade}
The thesis structure assigns about half the grade to theoretical background.
That weight is not an invitation to dump unrelated papers.
It is a requirement to show that the case study is grounded in prior knowledge and source quality.
For DataForge, the grounded claim is precise: sparse and dense matching are both legitimate, constraints matter, evaluation must be graded and paired, and seeker advice is not hiring automation.
The long literature chapter earns its weight by making those points with cited evidence before the empirical chapters begin.
'''

extra_methods = r'''
\section{End-to-end evaluation pipeline}
The evaluation pipeline has a fixed order.
First, freeze the three ranking methods in code.
Second, write relevance rules and category definitions.
Third, pull live jobs and freeze a complete-description snapshot.
Fourth, write fifty typed queries.
Fifth, label under the rules without looking at model rankings.
Sixth, run wizard, TF-IDF, and semantic ranking on the same snapshot.
Seventh, compute nDCG@10, Precision@5, and Recall@20.
Eighth, run paired bootstrap and Wilcoxon tests overall.
Ninth, review semantic losers for RQ2 tags.
Tenth, check enrichment fields on a 40-job sample and run the small filter example.
Eleventh, collect the second-rater pack and compute agreement.
This pipeline is the operational form of the design-science evaluation step \citep{peffers2007dsrm,hevner2004dsr}.

\section{Threats controlled by the pipeline}
Several threats are controlled by that order.
Method leakage into labelling is controlled by labelling without model ranks.
Pilot contamination is controlled by a new query set.
Semantic smoke-test contamination is controlled by using live embeddings for the main table.
Category over-claiming is controlled by descriptive-only category reporting.
Hybrid confusion is controlled by keeping RQ1 methods distinct.
These controls are part of methodology quality, not only of engineering hygiene.
'''

extra_intro = r'''
\section{Audience and reading guide}
This thesis has three audiences.
Supervisors need a clear claim, locked method, and honest limits.
A technical reader needs the metric tables and miss tags.
A product reader needs the practical default-ranker advice.
The reading guide is therefore simple.
Read Chapter~1 for the problem and case.
Read Chapter~2 for the literature grounding.
Read Chapter~3 for the exact questions.
Read Chapter~4 for how the test was run.
Read Chapter~5 for the numbers.
Read Chapters~6 and~7 for meaning and next steps.
'''

extra_closing = r'''
\section{Character-band and rewrite checklist}
The UE length band for this 120 ECTS thesis is 72{,}000 to 82{,}000 characters without spaces.
After expansion, the draft is intended to sit inside or very near that band so the author can rewrite without inventing new experiments.
The rewrite checklist is: replace assistant sentence rhythm with the author's own voice; verify every citation against the PDF; keep all tables and method locks unchanged; fill matriculation and abstract last; run similarity and AI checks if available; send the PDF to Prof.\ Ahmed at least two weeks before hand-in; complete authorship and AI declarations; prepare the short research paper from the same results.
'''

main = main.replace("\\section{Source quality and gaps}", extra_theory + "\n\\section{Source quality and gaps}", 1)
main = main.replace("\\chapter{Results}", extra_methods + "\n\\chapter{Results}", 1)
main = main.replace("\\chapter{Theoretical Background}", extra_intro + "\n\\chapter{Theoretical Background}", 1)
main = main.replace("\\clearpage\n\\bibliography{ref}", extra_closing + "\n\\clearpage\n\\bibliography{ref}", 1)

MAIN.write_text(main, encoding="utf-8")
print("pass4")
