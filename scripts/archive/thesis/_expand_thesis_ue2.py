from pathlib import Path
import re

MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")

# Large theory appendix sections to insert before Source quality section
block = r'''
\section{Connecting IR baselines to the DataForge comparison}
The three locked methods in this thesis can be read through the IR baseline story in the previous sections.
The keyword wizard is a transparent product rule over skills, title, and location tokens.
TF-IDF is a classical sparse vector baseline \citep{salton1988termweighting,manning2008ir}.
Semantic embeddings are a dense similarity baseline in the family of sentence and passage embedding methods \citep{reimers2019sbert,karpukhin2020dpr,openai2024embeddings}.
Keeping them separate makes RQ1 answerable.
If the thesis had started with a hybrid, a win or loss would be harder to explain.

This connection also explains the miss-review design.
IR error analysis often asks whether a loss is about topicality or about another failure mode.
For job matching, constraint failure is a central failure mode.
RQ2 therefore tags constraint-linked misses when semantic ranking loses.
That is an IR-style error analysis adapted to labour-market constraints.

\section{Graded relevance and early-career job text}
Graded relevance is especially useful for early-career ads.
A job can be skill-relevant and still only a weak fit because seniority is too high.
Another job can be an excellent fit when both skills and the hard rule match.
Binary labels would flatten those differences.
nDCG with grades 0 to 3 keeps them visible \citep{jarvelin2002ndcg}.
The DataForge label protocol uses that graded scale and an unclear flag for missing constraint text.
Unclear is not the same as relevant.
It means the advert does not give enough evidence for the hard rule.

This matters for visa and remote language.
Many European ads leave sponsorship or hybrid rules for the application form.
A rater who guesses will create false certainty.
A rater who marks unclear follows the written rule.
Second-rater disagreement then becomes evidence of ad silence, not only of rater noise \citep{cohen1960kappa,landis1977kappa}.

\section{Sparse versus dense retrieval as a research tension}
The wider IR literature often frames sparse and dense retrieval as competing or complementary families \citep{robertson2009bm25,karpukhin2020dpr,manning2008ir}.
Sparse methods are strong when exact tokens matter.
Dense methods are strong when paraphrase and vocabulary mismatch dominate.
Job matching contains both situations in one product.
Skills paraphrases push toward dense methods.
City, visa, and seniority words push toward sparse methods or hard filters.
A typed evaluation is therefore more informative than a single overall winner claim.
Proposal Revised 2.0 asks for that typed view on purpose.

Transformer attention and contextual encoders made dense methods easier to deploy \citep{vaswani2017attention,devlin2019bert}.
Sentence-level embedding models then made cosine ranking practical \citep{reimers2019sbert}.
Commercial APIs lowered the engineering cost further \citep{openai2024embeddings}.
None of that progress removes the sparse-versus-dense tension for constrained job search.
The DataForge results later show the tension in numbers.

\section{Design evaluation versus model novelty}
A master's thesis can chase a new model architecture, or it can evaluate an existing system carefully.
Design-science guidance supports the second path when the artefact already exists and the open question is effectiveness in context \citep{hevner2004dsr,peffers2007dsrm}.
Person-job fit papers show what new neural architectures can do on large platforms \citep{qin2018personjob,zhu2018personjob}.
This thesis does not try to beat those architectures on their own ground.
It asks whether one fixed semantic method helps on DataForge, and when it fails.
That is a smaller claim, but it is a claim that matches the case and the time box.

Case-study logic supports the same choice \citep{yin2018case}.
One case, clear boundaries, locked evidence, cautious generalisation.
The lakehouse is context \citep{armbrust2021lakehouse}.
The evaluation pack is the research artefact.

\section{Responsible AI notes for short-list tools}
Seeker short lists look harmless compared with automated hiring.
They still shape applications and expectations.
If a semantic list repeatedly promotes wrong cities, seekers waste time.
If enrichment fields show a false visa-friendly tag, seekers may trust the wrong job.
GDPR and the AI Act supply the legal frame for personal data and AI risk \citep{eu2016gdpr,eu2024aiact,veale2021aiact}.
Fairness literature on talent search shows how ranking choices matter in employment settings \citep{geyik2019fairness}.
Job-recommender reviews also separate job-to-people and people-to-job settings \citep{deruijt2021jrs,alotaibi2012survey}.
For DataForge, the responsible design lesson is simple: keep seeker advice distinct, show uncertainty, and do not let format validity hide field error.

\section{Summary bridge into the research questions}
Across the theory chapter, five ideas are fixed for the rest of the thesis.
First, job matching is bilateral and constraint-sensitive \citep{malinowski2006matching}.
Second, sparse keyword methods remain serious baselines \citep{salton1988termweighting,robertson2009bm25,manning2008ir}.
Third, dense embeddings are a justified semantic alternative with known constraint risk \citep{reimers2019sbert,karpukhin2020dpr,elsafty2018dense}.
Fourth, graded metrics and paired significance tests are the right evaluation tools \citep{jarvelin2002ndcg,smucker2007significance,voorhees2001philosophy}.
Fifth, seeker advice is not employer ranking, and legal duties still apply \citep{geyik2019fairness,veale2021aiact,eu2024aiact}.
The gap is the typed DataForge measurement.
Chapter~3 turns that gap into RQ1--RQ3 and H1--H4.
'''

# insert before \section{Source quality and gaps} inside theory
marker = "\\section{Source quality and gaps}"
if marker not in main:
    raise SystemExit('marker missing')
# only first occurrence in theory
main = main.replace(marker, block + "\n" + marker, 1)

# Expand abstract slightly and add more discussion/results paragraphs
more_disc = r'''

\section{Why an overall semantic loss is still informative}
An overall semantic loss can look like a negative thesis result.
In design-science terms it is still a valid evaluation outcome \citep{hevner2004dsr}.
The artefact was tested against locked criteria.
The test says that, on this snapshot, TF-IDF and the wizard are safer defaults.
That answer helps product design more than a forced semantic win would.
It also helps the literature by showing a case where dense similarity does not dominate sparse baselines under typed constraints.

\section{Category patterns and hypothesis judgment}
H1 expected a semantic win on skills.
The skills row does not support that expectation on this set.
H2 expected keyword methods to hold or win on constraint categories.
Location and visa strongly support that reading; seniority and language also favour TF-IDF.
H3 expected field filters to help short lists.
The small seniority example shows a mean lift for model-field filtering, but human filtering is unstable.
H4 expected format validity to differ from field correctness.
The 100\% versus 76\% gap supports H4.
These judgments stay tied to the locked plan and the descriptive category warning.

\section{Limits that bound every claim}
The snapshot has 120 jobs and 50 queries.
One embedding model is used.
Author labels are primary.
Second-rater agreement is moderate.
Many ads omit visa or remote details.
No online seeker study is included.
No BM25 arm is included.
No multi-provider bake-off is included.
Those limits are intentional scope choices from the proposal, not hidden weaknesses.
They mean the result is a strong case finding, not a universal law of job matching.
'''

more_impl = r'''

\section{Product roadmap implications}
For the DataForge product roadmap, three changes follow from the results.
First, keep TF-IDF or an equally strong sparse ranker in the serving path.
Second, keep the wizard as an explainable baseline.
Third, if semantic ranking stays in the UI, pair it with visible constraint warnings or hard filters.
Enrichment fields should show confidence or human-check status before they drive filters.
These roadmap notes are practical implications, not new research questions.

\section{Implications for academic reporting}
For academic reporting, the thesis shows the value of typed query sets in job matching evaluation.
Overall scores alone can hide constraint failures.
Miss tags make the failure mode readable.
Field correctness checks stop the false comfort of valid JSON.
Second-rater packs expose silent-ad ambiguity.
Those reporting habits can transfer to other seeker-facing recommenders.

\section{Final statement before submission process}
The empirical answer is ready for rewrite and formalisation.
The remaining submission work is process and voice: author rewrite against Turnitin and AI checks, Overleaf polish, research paper short form, declarations, and supervisor review.
The scientific comparison itself is no longer the blocker.
'''

more_res = r'''

\section{Practical numeric reading guide}
Readers can use a simple reading guide for the result tables.
If the question is ``what should be the default ranker on this snapshot?'', the answer is TF-IDF by overall nDCG@10.
If the question is ``where does semantic ranking look least bad?'', look at skills, seniority, and language.
If the question is ``where does semantic ranking fail hardest?'', look at location and visa.
If the question is ``why does semantic ranking lose?'', use the RQ2 tag counts.
If the question is ``can enrichment fields be trusted as filters?'', use the RQ3 accuracy gap and the unstable human-filter example.

\section{Relation to offline versus online evaluation warnings}
Abel et al.\ warn that offline and online job-recommendation outcomes can differ \citep{abel2017recsys}.
This thesis accepts that warning and still does the offline study first.
Without offline typed evidence, an online test would be hard to interpret.
The present numbers are therefore a necessary layer, not the final product proof.
'''

main = main.replace("\\chapter{Implications and Future Research}", more_disc + "\n\\chapter{Implications and Future Research}", 1)
# Wait - that puts discussion text before implications chapter header - but more_disc should be inside discussion.
# Fix: insert before Implications is correct IF discussion chapter ends there - yes more_disc is discussion content before next chapter. Good.

main = main.replace("\\clearpage\n\\bibliography{ref}", more_impl + "\n\\clearpage\n\\bibliography{ref}", 1)
main = main.replace("\\chapter{Discussion}", more_res + "\n\\chapter{Discussion}", 1)

MAIN.write_text(main, encoding="utf-8")
print("expanded again")
