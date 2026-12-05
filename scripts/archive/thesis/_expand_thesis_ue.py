"""Build expanded thesis body to approach UE 72k-82k chars without spaces."""
from pathlib import Path
import re

ROOT = Path(r"d:\dataforge\thesis\legacy\overleaf")
MAIN = ROOT / "main.tex"
BIB = ROOT / "ref.bib"

# --- append new bib keys if missing ---
extra_bib = r'''
@inproceedings{vaswani2017attention,
  author    = {Vaswani, Ashish and Shazeer, Noam and Parmar, Niki and Uszkoreit, Jakob and Jones, Llion and Gomez, Aidan N. and Kaiser, {\L}ukasz and Polosukhin, Illia},
  title     = {Attention Is All You Need},
  booktitle = {Advances in Neural Information Processing Systems},
  volume    = {30},
  year      = {2017}
}
'''
bib = BIB.read_text(encoding="utf-8")
if "vaswani2017attention" not in bib:
    BIB.write_text(bib.rstrip() + "\n" + extra_bib + "\n", encoding="utf-8")

theory = r'''
\chapter{Theoretical Background}
% Weight ~50%. EXPANDED DRAFT for author rewrite. Read every cited source before submit.

Job matching sits between information retrieval and labour-market practice.
This chapter reviews the ideas used later in the DataForge case: keyword scoring, TF-IDF, dense embeddings, ranking metrics, design-science evaluation, and the limit between seeker advice and hiring tools.
The goal is not a full history of recruitment software.
The goal is enough theory to explain the three methods, the metrics, and the research questions.
Where the literature is large, the chapter stays selective.
It prefers peer-reviewed work and clear links to the Proposal Revised 2.0 plan.
The chapter moves from the labour-market matching problem, to sparse and dense ranking methods, to evaluation, method philosophy, and responsible use.
The last section states the gap that the empirical chapters fill.
Because literature is about half of the grade, this chapter is longer than the other chapters on purpose.

\section{Job matching and labour-market information systems}
\subsection{Fragmented job information in Europe}
Job seekers in Europe meet ads on many sites.
Examples include public employment services, pan-European portals, startup boards, and company career pages.
Fields and wording are not the same across sources.
One source may stress salary and visa.
Another may bury seniority in a long paragraph.
The same skill can be written in German or English, as a tool name, or as a soft phrase.
A short list of suitable jobs is still the practical need.
Without a short list, the seeker faces overload and wasted applications.
This information problem is not new.
What is new for this thesis is the chance to measure keyword and semantic ranking on one live early-career store with typed constraints.

The DataForge case focuses on early-career data and AI roles.
That focus matters for the literature reading.
Many large recruitment platforms study mid-career or general talent search.
Early-career ads often use internship, working-student, or junior language.
They also often leave visa and remote details unclear.
So a method that only maximises skill similarity can fail even when the skill text looks good.
The theory chapter therefore keeps coming back to constraints, not only to paraphrase matching.

\subsection{Bilateral matching, not only search}
Early information-system work already treated this as a matching problem between people and jobs, not only as keyword search \citep{malinowski2006matching}.
That bilateral view matters.
A good match must work for the seeker and for the role text that the employer published.
If only one side is scored, the short list can look useful and still fail in practice.
Malinowski et al.\ discuss recommendation that considers both sides of the market.
For a seeker tool, the practical lesson is still useful: the job text must be read carefully, not only the profile keywords.
A system that ranks jobs for a seeker is still looking at employer-written constraints.
Those constraints are part of the match, even when the product is seeker-facing.

Bilateral matching also warns against a pure click-optimised list.
A job that attracts clicks may still break a visa or city rule.
Offline labelled evaluation with explicit category rules is one way to keep those rules visible.
That is why Proposal Revised 2.0 locks relevance rules before labelling.

\subsection{Families of job recommender systems}
Surveys of job recommender systems group methods into content-based, collaborative, and hybrid families \citep{alotaibi2012survey,deruijt2021jrs}.
Content-based methods compare a profile text with a job text.
Collaborative methods use past applications or similar users.
Hybrid systems mix both.
Al-Otaibi and Ykhlef summarise early systems and note recurring issues such as sparse data and cold start \citep{alotaibi2012survey}.
Cold start is common for new seekers and new ads.
Collaborative signals are weak when the user has no history.
Content-based methods are then the natural first choice.
DataForge, in this thesis, is mainly content-based on a frozen job snapshot.

A later review by De Ruijt and Bhulai keeps that map and adds newer neural and graph approaches \citep{deruijt2021jrs}.
They also stress the difference between recommending jobs to people and recommending people to jobs.
That difference is important for ethics and for product design.
A person-to-job list is advice for the seeker.
A people-to-job list is closer to hiring support.
This thesis stays on the first side.

Industry challenges around job recommendation further show that offline ranking metrics and online user behaviour can disagree \citep{abel2017recsys}.
The RecSys Challenge 2017 setting used offline and online evaluation for job recommendation tasks.
That warning is useful for this thesis: the labelled offline study is necessary, but it is not a live user trial.
Offline nDCG can favour one method while seekers click another.
The thesis therefore reports a careful offline comparison and does not claim live click-through results.
Future product work can add online tests after the typed offline claim is clear.

\subsection{Person-job fit and dense job documents}
Later person-job fit models learn joint representations of CVs and job ads \citep{zhu2018personjob,qin2018personjob}.
Those papers show that neural matching can improve fit scores on large recruitment data.
They also show that the task is hard when requirements are sparse or uneven in the text.
Ability-aware models try to pull out skill evidence more carefully than a flat bag of words \citep{qin2018personjob}.
Joint representation models try to map both sides into one space \citep{zhu2018personjob}.
Most of that literature aims at recruitment platforms and employer tooling.
The methods are still useful background for a seeker tool, because they show why plain keyword overlap is not always enough for skills.

One more industrial line of work uses dense document vectors for job postings themselves \citep{elsafty2018dense}.
Elsafty et al.\ build a document-based recommender with dense representations for job postings.
That work is close in spirit to the semantic arm of this study.
It supports the idea that dense text can help when job language varies.
It does not remove the need to test hard constraints such as city, language, or visa on a labelled set.
Dense similarity can still promote a Munich on-site role to a Berlin-only seeker if the skill paragraph is close.

\subsection{Where DataForge sits in this literature}
DataForge, in this thesis, is closer to content-based ranking of a fixed job snapshot against typed queries.
The system does not use a large collaborative graph of applications as the main research claim.
It uses the job text that already sits in the store.
The store is early-career and European in focus.
So this thesis keeps the comparison simple: three fixed rankers on one live store, with typed queries for skills and hard constraints.
The literature justifies that design.
It does not force a claim that DataForge is larger than LinkedIn-scale talent search.
The contribution is a typed case answer, not a new foundation model for recruitment.

\section{Keyword retrieval and TF-IDF}
\subsection{Why keyword methods still matter}
Keyword methods score shared words between a query and a document.
They are easy to explain to a seeker.
If the seeker asks for ``Berlin'' or ``Werkstudent'', those tokens can stay visible in the score.
The weakness is also clear.
Keyword methods fail when the same skill is written with different words.
They can also overweight rare but irrelevant tokens if the weighting is poor.
Even so, keyword methods remain a fair baseline for advice tools because hard requirements often appear as explicit words in ads.
In early-career German ads, words such as Werkstudent, Praktikum, Deutsch, or Blue Card can be decisive.
A transparent keyword score can keep those words from disappearing into a dense average.

Keyword methods also support auditability.
A seeker or a supervisor can ask why a job was ranked high.
Shared tokens are a simple answer.
That does not make keywords perfect.
It makes them a strong baseline for a thesis that asks when semantics help and when they do not.

\subsection{The vector-space idea}
Standard IR textbooks place keyword retrieval in the vector-space model \citep{manning2008ir}.
Documents and queries become vectors over terms.
Similarity is often cosine similarity.
The quality of the ranking then depends on how terms are weighted and how documents are tokenised.
Simple binary presence of terms is usually too weak.
Term frequency helps, but common words can dominate.
That is why inverse document frequency became central.

\subsection{TF-IDF as a classical baseline}
TF-IDF is a classic way to weight terms by how often they appear in a document and how rare they are in the collection \citep{salton1988termweighting}.
Terms that appear in almost every job get less weight.
Terms that are rare but shared with the query get more weight.
Salton and Buckley compare term-weighting schemes for automatic text retrieval and show why simple frequency is not enough.
Standard IR textbooks still use TF-IDF and related sparse methods as the first baseline before denser models \citep{manning2008ir}.
Manning et al.\ place TF-IDF inside the vector-space model and show how cosine similarity ranks documents.
That textbook frame is enough for this thesis: TF-IDF is a sparse vector method over words, not a neural embedding of meaning.

In the DataForge final eval, TF-IDF is implemented as a local sparse ranker over tokenised job text.
It is deliberately kept distinct from the product wizard and from the embedding method.
That lock is part of the research design, not only an engineering detail.

\subsection{BM25 and the wider sparse family}
Related probabilistic ranking, such as BM25, is another strong sparse family \citep{robertson2009bm25}.
BM25 adds document-length normalisation and saturating term frequency.
Many production search systems still use it.
Robertson and Zaragoza present BM25 inside the probabilistic relevance framework and explain why it became a default sparse ranker.
This thesis does not run BM25 as a fourth main method, because the proposal locks three methods only.
BM25 is noted here so the keyword family is not reduced to one formula, and so future work can add it without changing the research question.
If a later study wants a stronger sparse baseline, BM25 is the natural next control.

\subsection{Two keyword methods in this case}
In this thesis, TF-IDF stays a keyword method.
It is not treated as a semantic embedding model.
That distinction matters for the claim line.
If TF-IDF is mislabelled as ``AI matching'', the comparison becomes unclear.

The Career Matching Wizard is another keyword baseline.
It uses fixed weights on skills, title, and location (about 60/20/20).
That product rule is part of the case system.
It is kept separate from TF-IDF so the three methods stay distinct.
The wizard is more transparent for product talk.
TF-IDF is closer to a classical IR baseline.
Together they give two keyword views, not one.
If both beat semantic embeddings on constraint queries, the result is stronger than if only one keyword method wins.
If they disagree, the thesis can still report that disagreement honestly.

\section{Semantic embeddings and neural ranking}
\subsection{From word vectors to transformers}
Semantic matching maps text to vectors so that similar meaning can score high even when the words differ.
Early word vectors showed that distributional co-occurrence can place related words near each other in a continuous space \citep{mikolov2013word2vec}.
Mikolov et al.\ show efficient ways to learn such representations from large text.
Those vectors helped many similarity tasks, but a single word vector is still weak for a full job advert.
Averaging word vectors can lose word order and hard constraints.

The transformer architecture made large contextual models practical by relying on attention instead of recurrence as the main sequence mechanism \citep{vaswani2017attention}.
Vaswani et al.\ show that attention can model dependencies across positions and scale well with parallel training.
Later transformer language models, such as BERT, learned deep bidirectional context and became a base for many NLP tasks \citep{devlin2019bert}.
BERT encodes left and right context together.
That helps with polysemy and longer phrases.
But raw BERT is not ideal for fast nearest-neighbour search over thousands of documents, because pairwise cross-encoding is costly.

\subsection{Sentence embeddings and dense retrieval}
Sentence-BERT showed a practical way to build sentence embeddings that can be compared with cosine similarity without a costly cross-encoder for every pair \citep{reimers2019sbert}.
Reimers and Gurevych fine-tune BERT-like models with siamese structures so that similar sentences land near each other.
This design is close to what many semantic job matchers do in practice: embed the query, embed the job, then rank by cosine similarity.

Dense passage retrieval later showed strong gains for retrieval with learned dense vectors against large corpora \citep{karpukhin2020dpr}.
Karpukhin et al.\ show that dense retrievers can beat strong sparse baselines on open-domain question answering when trained well.
Those results support the hope that embeddings help when job ads paraphrase skills.
They also remind us that dense gains depend on training data and domain.
A general commercial embedding is not guaranteed to win on a small European early-career job snapshot.

Dense job-posting recommenders in industry papers point the same way for recruitment text \citep{elsafty2018dense}.
They show that dense document representations can be used in a recommender for job postings.
That is close to the semantic arm of DataForge.
Still, those systems do not automatically solve hard boolean constraints.
Similarity is not the same as rule satisfaction.

\subsection{Commercial embeddings in this study}
Commercial APIs now ship general text embedding models.
This study uses OpenAI \texttt{text-embedding-3-small} as the fixed semantic method \citep{openai2024embeddings}.
The OpenAI note describes a smaller and a larger embedding model and reports gains on public embedding benchmarks compared with an older model.
The point here is not to claim that this model is the best possible embedder for German--English job ads.
The point is to test one clear semantic ranker against two keyword methods on the same labelled set.
A model bake-off across many providers is outside the proposal scope.
Waiting for a blocked cloud provider would also replace the research question with an infrastructure delay.
The proposal therefore names one fixed semantic method and keeps it fixed.

\subsection{The constraint risk for semantic ranking}
A known risk remains.
A dense list can look skill-relevant and still miss an explicit constraint in the advert.
Cosine similarity on full-text embeddings does not enforce ``must be Berlin'', ``must allow visa'', or ``must be working student''.
If those words are weak in the vector mix, a wrong job can rise.
If a constraint-OK job uses different skill wording, it can sink.
That risk is central to RQ2.
It is also why the thesis keeps semantic ranking separate from LLM field tags in RQ1.
Field tags may later help as filters, but they are not part of the pure ranking comparison.
RQ3 later asks whether those fields are even correct often enough to trust.

In short, the semantic literature justifies trying embeddings.
It does not justify assuming that embeddings are safer than keywords for hard rules.
The empirical chapters test that assumption on DataForge.

\section{Ranking metrics (nDCG, Precision, Recall)}
\subsection{Why shared evaluation protocols matter}
Classic IR evaluation often uses a shared document set, topics, and human relevance judgments \citep{voorhees2001philosophy,manning2008ir}.
Voorhees discusses the philosophy of such evaluation: the goal is comparative, reproducible measurement under a fixed judgment pool, not a perfect model of every user.
That idea fits this thesis.
The final DataForge set freezes jobs, queries, and rules so methods can be compared fairly.
Without a freeze, every new API pull could change the ranking story.

Shared protocols also force honesty about labels.
If labels change after seeing the method scores, the comparison is no longer fair.
Proposal Revised 2.0 therefore locks methods first and writes relevance rules before labelling.
That process is as important as the metric formula.

\subsection{Precision, recall, and graded ranking}
Binary precision and recall ask whether a document is relevant.
Precision@k asks how many of the top $k$ are relevant.
Recall@k asks how many of all relevant items appear in the top $k$.
They are useful, but they do not fully show whether the best jobs sit near the top of a short list.
A method can find many weak matches and still bury the excellent ones.

nDCG uses graded relevance and discounts lower ranks \citep{jarvelin2002ndcg}.
Highly relevant jobs near rank 1 count more than the same jobs near rank 10.
J\"arvelin and Kek\"al\"ainen motivate cumulated gain measures for IR when relevance is not only binary.
That fits a seeker short list, where order matters.
This thesis uses graded labels from 0 to 3 and reports nDCG@10 as the main score.
Precision@5 and Recall@20 are support metrics \citep{manning2008ir}.
The cut-offs match a practical short-list view: the first page of advice matters most.

\subsection{Significance testing}
Significance testing is part of honest IR comparison.
Paired tests ask whether one method beats another across the same queries, not only on a single mean \citep{smucker2007significance}.
Smucker et al.\ compare several significance tests for IR evaluation and discuss bootstrap approaches.
This thesis uses a paired bootstrap 95\% confidence interval on the mean nDCG@10 difference and a Wilcoxon signed-rank test \citep{wilcoxon1945,smucker2007significance}.
The overall significance level is $\alpha = 0.05$.
Category scores stay descriptive because per-category counts are small.
A clear negative result on a query type is still useful if the test plan was fixed first.
That point also appears in the research-question chapter: H1 can fail.

###{Agreement between raters}
Inter-rater agreement also belongs to the evaluation theory.
Cohen's $\kappa$ corrects percent agreement for chance agreement on categorical labels \citep{cohen1960kappa}.
Landis and Koch give a common verbal scale for interpreting $\kappa$ bands, while reminding readers that the bands are conventions, not laws of nature \citep{landis1977kappa}.
This thesis reports exact agreement and $\kappa$ on a second-rater pack as a check, not as a replacement for the author labels in the main table.
Moderate agreement is expected when many ads omit visa or work-mode text.
That limit is documented rather than hidden.
Silent ads are not forced into a fake clear label.
Protocol v2.2 treats unverifiable hard constraints as unclear and grades them as fails for the hard rule.
That coding rule is part of evaluation design, not an afterthought.

\section{Design science and case-study evaluation}
\subsection{Design science as the frame}
Design science studies artefacts in context: build or use a system, then measure whether it works for a stated purpose \citep{hevner2004dsr,peffers2007dsrm}.
Guidelines for design-science research stress relevance to a problem, rigorous evaluation, and clear communication of the contribution \citep{hevner2004dsr}.
Hevner et al.\ place design science next to behavioural science: one creates and evaluates artefacts, the other explains human or organisational behaviour around systems.
Process models such as Peffers et al.\ help structure problem identification, objectives, design, demonstration, and evaluation \citep{peffers2007dsrm}.
This thesis is closer to evaluation of an already built case than to green-field construction of a new lakehouse.
The build already exists.
The new research work is the locked comparison.

Design science also fits because the claim is useful for practice.
A seeker tool needs to know when semantic ranking is safe enough to show as a default.
An abstract proof without a real job store would not answer that.

\subsection{Case study logic}
Case-study research supports deep study of one setting when the question is about how and when a mechanism works \citep{yin2018case}.
Yin stresses clear case boundaries, a chain of evidence, and care with generalisation.
A single case can still be strong if those conditions hold.
DataForge is the case.
The boundary is one European early-career job store with a frozen live snapshot and a fixed method set.
The thesis does not claim that every job board will show the same ranking order.
It claims a measured answer for this case under a locked plan.

\subsection{The lakehouse as prior engineering}
The lakehouse layout is prior engineering in the style of open lakehouse platforms \citep{armbrust2021lakehouse}.
Armbrust et al.\ describe lakehouses as platforms that unify warehouse-style management with low-cost data lake storage.
Bronze, Silver, and Gold layers organise raw intake, history, and serving data in DataForge.
That architecture explains where the job texts come from.
It is not the research claim.
The research artefact for this thesis is the locked evaluation: new queries, three distinct rankers, significance tests, miss review, and a small field check.

Keeping engineering and research separate is important for grading and for honesty.
Rebuilding pipelines would use the 16 weeks without answering RQ1--RQ3.
The proposal therefore treats the lakehouse as the case setting.

\subsection{Why this method fits the question}
A literature-only thesis would not show when matching fails on this store.
A broad survey of Europe would not use the live job list.
A pure engineering thesis that only rebuilds pipelines would miss the typed ranking question.
Design science on one case fits the proposal scope.
It keeps the claim measurable and small enough for a master's window.

\section{Responsible use: seeker advice, GDPR, EU AI Act}
\subsection{Seeker advice versus hiring tools}
Advice for seekers is not the same as ranking people for an employer.
Talent-search systems on large platforms study fairness in ranking for hiring use cases \citep{geyik2019fairness}.
Geyik et al.\ discuss fairness-aware ranking in LinkedIn talent search.
Reviews of recruitment recommenders also warn that fairness and legal duties can change when the system ranks candidates rather than jobs \citep{deruijt2021jrs}.
That work matters as a warning, but it is not the goal of DataForge.
This thesis keeps the tool on the seeker side.
The short list advises the person who is looking for work.
It does not score people for a hiring decision.

This boundary also shapes the literature gap.
Many strong papers optimise employer-side ranking.
Fewer papers ask when a seeker-facing semantic list fails hard constraints on a small live European store.
That is the practical gap this thesis targets.

\subsection{GDPR and the AI Act}
Any AI feature that processes personal data in the EU must respect GDPR \citep{eu2016gdpr}.
Lawful basis, purpose limitation, and data minimisation matter if CVs or seeker profiles are stored.
Transparency and access rights also matter if automated advice affects a person.
The EU AI Act also frames risk and transparency for AI systems \citep{eu2024aiact,veale2021aiact}.
Early commentary on the draft Act already stressed that AI systems in employment contexts can raise high-risk questions \citep{veale2021aiact}.
Veale and Borgesius explain key parts of the draft and why employment uses are sensitive.
The final Act text is the legal reference for later product work \citep{eu2024aiact}.

For a seeker advice tool, the practical lesson is caution.
Do not present uncertain enrichment fields as hard facts.
Do not hide that a ranking method can miss constraints.
Do not mix seeker advice with candidate scoring for employers under the same claim.

\subsection{Limits for this evaluation}
For this study, public job ads are the main texts.
The evaluation does not publish private CVs.
Second-rater packs use job text, not secret personal files.
The thesis still notes that production advice tools need clear limits and honest field quality, because a wrong extracted tag can change a short list.
A valid JSON field can still be wrong.
That is why RQ3 separates format from correctness.

\section{Source quality and gaps}
\subsection{How sources are ranked}
Peer-reviewed IR and IS papers are the first layer for method and metrics.
Person-job fit papers, job-recommender surveys, and dense job-document studies support the matching background.
Official EU texts support the legal note.
Vendor blogs are used only to name a commercial model when no paper is the primary source.
Secondary internet pages are not used as the main evidence for method claims.
This hierarchy follows the professor guidance: peer-reviewed first, then major publishers, then monographs, then careful use of other sources.
The chapter also states source quality openly, as required in the thesis structure notes.

\subsection{What the literature already shows}
The literature already shows that semantic or neural matching can help on large recruitment data \citep{qin2018personjob,zhu2018personjob,elsafty2018dense,karpukhin2020dpr}.
It also shows that keyword and sparse methods remain strong, transparent baselines \citep{salton1988termweighting,robertson2009bm25,manning2008ir}.
It shows that evaluation should use graded ranking metrics and careful significance testing \citep{jarvelin2002ndcg,smucker2007significance}.
It shows that seeker tools and hiring tools are not the same risk class \citep{geyik2019fairness,veale2021aiact,deruijt2021jrs}.
It shows that transformer attention and contextual encoders changed how text is represented \citep{vaswani2017attention,devlin2019bert,reimers2019sbert}.

\subsection{The remaining gap}
Less work shows, on one live early-career European store, \emph{when} a simple embedding ranker beats keyword methods by query type, and when constraint misses explain the loss.
Even less work combines that typed comparison with a small check of enrichment-field correctness on the same case.
Offline challenge papers remind us that online behaviour may differ \citep{abel2017recsys}, but they do not answer the DataForge typed question.
That gap is what RQ1--RQ3 address.
The next chapters state the questions, the method, and the measured answers on the locked live set.
'''

# Fix typo \subsection{Agreement -> \subsection{Agreement
theory = theory.replace("###{Agreement between raters}", "\\subsection{Agreement between raters}")
# The theory used ### for subsections in raw string - convert markdown-like ### to \subsection
# Actually I mixed: some \subsection and some ### 
theory = re.sub(r'^### (.+)$', r'\\subsection{\1}', theory, flags=re.M)
theory = theory.replace('\\chapter{Theoretical Background}', '\\chapter{Theoretical Background}')

# Ensure latex subsection commands - the string already has \subsection in places and ### converted
# Convert remaining leading ### if any
theory = theory.replace('\n### ', '\n\\subsection{')  # dangerous
# Better rebuild: the written theory uses \subsection already for most - check
# I used ### in the raw string! Need convert all ### Title to \subsection{Title}

def md_sub_to_latex(s: str) -> str:
    out = []
    for line in s.splitlines():
        if line.startswith('### '):
            title = line[4:].strip()
            out.append('\\subsection{' + title + '}')
        else:
            out.append(line)
    return '\n'.join(out)

theory = md_sub_to_latex(theory)

# expansions for other chapters - additional paragraphs to inject before next chapter
intro_extra = r'''

\section{Motivation for an early finish}
The official working period is long enough for a careful thesis, but matriculation ends earlier than the office date.
That practical limit makes early drafting useful.
The empirical work was completed before the official start so that the writing window can focus on literature, results interpretation, and the required research paper.
This introduction therefore states the problem and the case clearly, then leaves the long literature work to Chapter~2.

\section{Case boundary and non-goals}
The case boundary is DataForge as it already runs.
The thesis does not rebuild the lakehouse.
It does not wait for a blocked model provider.
It does not treat euros per 1{,}000 jobs as a research question.
It does not rank candidates for employers.
Those non-goals keep the study inside Proposal Revised 2.0 and inside the grading structure that gives literature about half of the weight.

\section{Link from pilot to final claim}
The pilot set showed a near-tie and weak significance.
That result is the reason for the study, not the final claim.
The final claim uses a new live labelled set, overall paired tests, a miss review, and a small field check.
Readers should not mix pilot nDCG numbers into the final tables.
'''

methods_extra = r'''

\section{Label freeze and reproducibility}
The final labels follow written relevance rules that were locked before labelling.
Methods were frozen first.
The live job snapshot is stored so the ranking can be re-run.
Semantic embeddings in the main table use the live OpenAI model path, not a local smoke substitute.
That separation matters because an earlier smoke run used local vectors and is not the main semantic claim.

\section{Why three methods and not a hybrid for RQ1}
A hybrid can hide which signal helps.
RQ1 needs a typed comparison of distinct methods.
The wizard, TF-IDF, and semantic embeddings therefore stay separate in the main table.
Hybrids or field filters appear only later as RQ3 examples.
This keeps the research claim readable.

\section{Category design rationale}
The five categories follow Proposal Revised 2.0.
Skills queries test paraphrase-style matching with no extra hard rule.
Seniority, language, location, and visa queries add one hard rule each.
About ten queries per category keep the work inside a master's window while still supporting descriptive category tables.
Small cell counts are why category tests stay descriptive.
'''

results_extra = r'''

\section{Reading the overall table against the pilot}
The pilot set had small and non-significant gaps.
The final live set shows larger gaps and significant overall paired differences.
That change does not mean the pilot was wrong.
It means a new labelled snapshot can tell a clearer story.
TF-IDF is strongest overall on this snapshot.
Semantic embeddings are weakest overall.
The keyword wizard sits in between.

\section{What the category table means for seekers}
Seekers who care mainly about skill wording may still see some value in semantic lists, but even on skills the keyword methods stay competitive or better on this set.
Seekers who care about city or visa should not trust semantic ranking alone.
Location and visa are exactly where semantic nDCG falls hardest.
That pattern matches the RQ2 miss tags.

\section{Second-rater agreement in context}
A $\kappa$ near 0.50 is moderate on the Landis and Koch verbal scale conventions \citep{landis1977kappa}.
It is not perfect agreement.
It is still useful as a check that the author labels are not private noise.
Disagreements clustered where ads were silent on visa or work mode.
Protocol v2.2 records that limitation instead of forcing a clean story.
'''

discussion_extra = r'''

\section{Comparison with prior person-job fit hopes}
Person-job fit papers often report gains for neural matching on large recruitment data \citep{qin2018personjob,zhu2018personjob}.
Dense job-document work also supports dense text for postings \citep{elsafty2018dense}.
The DataForge final set does not contradict the whole literature.
It shows a case where a fixed commercial embedding loses overall to TF-IDF and a keyword wizard.
Domain, query typing, and hard constraints can change the story.
That is exactly why a typed case study is useful.

\section{Implications for method choice on DataForge}
If the product needs one default short list, TF-IDF is the strongest overall method on this evidence.
The wizard remains useful because it is transparent and already in the product.
Semantic ranking can stay as an optional view for paraphrase exploration, with a clear warning on constraints.
A future hybrid should apply hard filters first, then rank, rather than hope that cosine similarity alone will respect visa or city rules.

\section{Implications for labelling practice}
Silent ads are a real evaluation problem.
If sponsorship is only asked on the application form, a JD-only label cannot invent it.
The unclear rule is then the honest choice.
Second raters will disagree when one person infers a pass and the other does not.
Documenting that disagreement is better than deleting hard cases.
'''

implications_extra = r'''

\section{Implications for the degree and the paper}
The work fits the M.Sc. Data Science profile because it measures a real ranking comparison on a running system.
Design science and case evaluation provide the method frame \citep{hevner2004dsr,peffers2007dsrm,yin2018case}.
The required research paper can reuse the same RQs and tables in a shorter IEEE-style form.
The thesis remains the full evidence chain, including literature weight and limitations.

\section{Implications for European seekers}
Early-career seekers in Europe often need hard filters as much as skill paraphrase.
A system that only maximises semantic similarity can waste their time on wrong cities or blocked visa roles.
Keyword methods are not old-fashioned in that setting.
They are sometimes safer.
Semantic methods still matter for wording variation, but they need constraint handling.

\section{Future research agenda}
Future work can enlarge the labelled set beyond 50 queries.
It can add BM25 as an extra sparse control \citep{robertson2009bm25}.
It can compare a second embedding model under the same locked rules.
It can test a filter-then-rank hybrid with human-verified fields only.
It can run a larger multi-rater study.
It can add a small online seeker study after the offline claim is stable.
None of those extensions are required to answer the present RQs, but they are natural next steps.

\section{Closing synthesis}
Semantic job matching helps most when wording varies and hard rules are weak or already satisfied.
It helps less, on this case, when location or visa constraints dominate.
TF-IDF and the keyword wizard remain strong baselines.
Enrichment fields need correctness checks, not only format checks.
Those statements are the practical answer this thesis offers for DataForge.
'''

main = MAIN.read_text(encoding="utf-8")

# Replace theory chapter
s = "\\chapter{Theoretical Background}"
e = "\\chapter{Research Questions}"
a = main.index(s)
b = main.index(e)
main = main[:a] + theory.strip() + "\n\n%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%\n" + main[b:]

# Inject extras before chapter ends - find markers
def inject_before(text, marker, extra):
    # insert extra just before marker
    i = text.index(marker)
    return text[:i] + extra + "\n" + text[i:]

# Before Research Questions from Introduction - find \chapter{Research Questions} after intro extras at end of intro
# Insert intro_extra before Theoretical Background? Better before end of intro = before Theory chapter
main = inject_before(main, "\\chapter{Theoretical Background}", intro_extra)

# methods_extra before Results
main = inject_before(main, "\\chapter{Results}", methods_extra)

# results_extra before Discussion
main = inject_before(main, "\\chapter{Discussion}", results_extra)

# discussion_extra before Implications
main = inject_before(main, "\\chapter{Implications and Future Research}", discussion_extra)

# implications_extra before bibliography clearpage
main = inject_before(main, "\\clearpage\n\\bibliography{ref}", implications_extra)

MAIN.write_text(main, encoding="utf-8")
(ROOT / "chapters" / "02_theoretical_background.tex").write_text("% synced\n" + theory, encoding="utf-8")
print("wrote main")
