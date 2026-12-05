# -*- coding: utf-8 -*-
"""Hard de-AI rewrite pass for thesis main.tex. Author still rewrites after this."""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(r"d:\dataforge\docs\thesis\overleaf\main.tex")

INTRO = r"""\chapter{Introduction}
% Weight ~5%. Pass: de-AI draft. Author: rewrite again in your own voice before submit.

If you look for an early-career data role in Germany or nearby, you jump between several boards.
BA Jobsuche, EURES, Arbeitnow, Berlin Startup Jobs and company career pages all publish ads, but the fields never line up cleanly.
Even the same skill can be written three different ways.
What a seeker actually needs is a short list that still respects hard rules: junior vs senior, German vs English, Berlin vs remote, visa wording if it exists.

I built DataForge before this master's work.
It is a live European early-career data and AI job store on an S3 lakehouse in Frankfurt (Bronze, Silver, Gold) \citep{armbrust2021lakehouse}.
The site already has a keyword Career Matching Wizard and an embedding-based Match path.
That product work is the \emph{case}.
The research question is narrower: on this store, when does semantic ranking help, and when is a keyword method safer?

\section{Background}
Keyword search has been the default on job boards for years.
Count overlapping words, rank, done.
It is easy to explain, and it often keeps tokens like ``Berlin'' or ``Werkstudent'' in the score.
The downside is paraphrase: ``NLP'' and ``natural language processing'' may not meet.

Semantic matching flips that trade-off.
Embeddings compare meaning, so wording can drift and the job still rises.
The failure mode I care about is different.
A list can look skill-relevant and still push a Munich on-site role, a senior title, or a visa-blocked advert to someone who asked for the opposite.

Large surveys map content-based, collaborative and hybrid job recommenders \citep{alotaibi2012survey}.
Person-job fit papers push neural joint models on big platforms \citep{qin2018personjob,zhu2018personjob}.
I stay smaller on purpose.
One seeker-facing store, typed queries, three fixed rankers.

A pilot already hinted that ``AI matching wins'' was the wrong storyline.
On 103 queries and 96 jobs the wizard scored nDCG@10 of 0.1462, TF-IDF 0.1258, OpenAI embeddings 0.1531.
The gaps were tiny and not clearly significant.
So I do not try to force a semantic win.
I test \emph{when} it helps and when the keyword baseline is safer.

\section{Problem Statement}
An average near-tie can hide two stories.
Either embeddings are just weak on this corpus, or they help on some query types and fail on others.
The failure that matters for a seeker is concrete: the top-10 looks related, yet a working-student rule, a language rule, a city, or a visa line is gone.
The wizard is clumsier with paraphrases, but those hard words often stay visible.
I study that trade-off with a locked plan on DataForge (Proposal Revised 2.0).

\section{Research Objectives}
\subsection{General objective}
Find when semantic job matching on DataForge ranks suitable jobs higher than the keyword wizard, and when it does not.
Explain misses where seniority, language, location or visa wording matters.

\subsection{Specific objectives}
\begin{enumerate}
\item Read literature on job matching, keyword vs semantic search, ranking metrics, and the line between seeker advice and hiring tools.
\item Build a new final query set (separate from the 103 pilot queries), about 10 per category across skills, seniority, language, location and visa (about 50--60 total), with relevance rules written before labelling.
\item Compare three methods that stay distinct --- wizard, TF-IDF, semantic embeddings --- overall and by category.
\item Test overall differences with a paired bootstrap interval and a Wilcoxon signed-rank test.
\item Review misses and note whether they look constraint-linked.
\item On a small constraint set, compare ranking with and without a field filter, as an example of how a wrong field can change the short list.
\item Check enrichment fields on a job sample for seniority, language, location and visa correctness.
\item Ask a second person to label a small pack ($\sim$10 queries) blind to my grades and report agreement.
\item Write the thesis and the required research paper; literature carries about half the grade weight.
\end{enumerate}

\section{What this work adds}
I bring five things that stay inside the proposal: a typed live comparison of wizard, TF-IDF and embeddings on a new query set; an overall significance test (category tables only as support); a miss review when semantic ranking loses on constraints; a small field-correctness check plus a filter example; and a hard line between pilot numbers and final tables.
Cost, provider choice and lakehouse ops stay in the method notes --- not as extra research questions.
I also keep clear non-goals: no lakehouse rebuild, no waiting on blocked Bedrock quota, no euros-per-1{,}000 cost model as a research claim, and no ranking of people for employers.
Matriculation ends earlier than the office date, so I finished the empirical run early and use the writing window for literature and interpretation.
Do not mix pilot nDCG into the final tables.

\section{How the chapters are organised}
Chapter~2 is the long literature chapter (about half the grade).
Chapter~3 locks RQ1--RQ3 and H1--H4.
Chapter~4 covers design, data, the three rankers and significance.
Chapter~5 is results.
Chapter~6 discusses when semantic matching helps and when it does not.
Chapter~7 covers implications and future work.
References are one Harvard list.

"""

RQ = r"""\chapter{Research Questions}
% Weight ~1%. Wording locked to Proposal Revised 2.0.

The questions below are copied from Proposal Revised 2.0 on purpose.
I am not rebuilding the lakehouse, and I am not turning cost or provider choice into separate RQs.

\section{Research questions}
\textbf{RQ1.} For which query types do semantic embeddings rank relevant jobs higher than the keyword wizard and TF-IDF, and for which types do they not?

\textbf{RQ2.} When semantic embeddings lose, is that because they miss an explicit constraint such as seniority, language, location, or visa eligibility?

\textbf{RQ3.} How often are the language-model fields for those constraints correct on a sample, and can a wrong field change the short list?

RQ1 is the main horse race.
RQ2 asks whether losses look like missed hard rules.
RQ3 stays small: field accuracy on a sample, plus one short-list filter example.

\section{Hypotheses}
\begin{itemize}
  \item \textbf{H1.} On skill queries, semantic embeddings score higher than the keyword wizard and higher than TF-IDF on nDCG@10.
  \item \textbf{H2.} On seniority, language, location, and visa queries, the wizard or TF-IDF scores higher, or the semantic gain disappears.
  \item \textbf{H3.} On a small set of constraint queries, keeping only jobs that match a correct field, and then ranking by semantic similarity, can raise the quality of the short list.
  \item \textbf{H4.} A valid JSON field is not the same as a correct field. Human checks on a sample will show errors that a format check misses.
\end{itemize}

H1 is allowed to fail.
A clean ``no'' still counts if the plan was frozen first \citep{jarvelin2002ndcg}.
Category scores with only about ten queries each stay descriptive.
The main significance claim is overall on the live set.

\section{Out of scope as research questions}
I still log integration notes, which model I used, and rough API cost.
Those notes support the method; they are not RQs.
Ranking candidates for employers is out.
The tool advises the seeker; it does not score people for hiring \citep{veale2021aiact,eu2024aiact}.

"""

METHODS = r"""\chapter{Methodology}
% Weight ~5%. Pass: de-AI. Author rewrite still required.

\section{Research design}
I treat this as design science on one running system \citep{hevner2004dsr,peffers2007dsrm}.
DataForge is the artefact; the claim is not ``I rebuilt a lakehouse''.
The claim is a fixed comparison of three rankers, a look at constraint-linked semantic misses, and a small check of LLM field tags.

A single case is enough here.
I am not ranking every European job board; I want to know when one method helps on this store \citep{yin2018case}.
Proposal Revised 2.0 locked the plan before final labels were confirmed.
Methods froze first.
Relevance rules were written before labelling.
Categories stay descriptive; only overall paired tests use $\alpha=0.05$.

\section{Case system: DataForge}
Jobs sit in Bronze / Silver / Gold style layers on S3 in Frankfurt \citep{armbrust2021lakehouse}.
The product already exposes the keyword Career Matching Wizard and a Match path that can use dense embeddings.
That engineering is prior work --- case setting, not the thesis deliverable.

For the final run I froze a Gold snapshot with full descriptions.
LLM enrichment fields never entered the RQ1 rankers.
They show up only in RQ3.

\section{Datasets}
The pilot (103 queries, 96 jobs) is closed.
Its nDCG numbers stay out of the main final table.

For the final set I pulled live Jobs API data (about 11{,}445 ads), then froze 120 jobs with complete descriptions.
I wrote 50 new queries --- about ten each for skills, seniority, language, location and visa --- one category rule per query.
A job is relevant only if skills fit and the category rule holds when the advert states it.
If the advert is silent, I mark the constraint unclear.
Grades are 0--3.
I labelled the full set; main tables use my labels.

\section{Ranking methods}
Three methods, never merged into one hybrid for RQ1.

\paragraph{Keyword wizard.}
Product Career Matching Wizard: token overlap with skills 60\%, title 20\%, location 20\%.
Transparent keyword baseline.

\paragraph{TF-IDF.}
Local TF-IDF vectors for query and job text, cosine rank \citep{salton1988termweighting}.
Still keyword-style --- not an embedding model.

\paragraph{Semantic embeddings.}
OpenAI \texttt{text-embedding-3-small} for query and job, cosine rank \citep{openai2024embeddings}.
Dense sentence embeddings are a common paraphrase tool \citep{reimers2019sbert}; here the commercial model stays fixed for the whole run.
No LLM field tags inside this ranker.

\section{Metrics and significance}
Primary metric: nDCG@10 on the graded labels \citep{jarvelin2002ndcg}.
Support: Precision@5 and Recall@20.
Overall pairs: bootstrap 95\% CI on the mean nDCG@10 difference, plus Wilcoxon signed-rank \citep{smucker2007significance,wilcoxon1945}, $\alpha=0.05$.
Category tables are descriptive only.

\section{RQ2 miss review}
When semantic loses to wizard and/or TF-IDF, I checked top-10 lists by hand with simple tags: constraint-fail jobs inside the semantic top-10, and constraint-OK relevants that sat higher in keyword lists.
Structured review --- not a fourth ranker.

\section{RQ3 field check and filter example}
On 40 jobs I scored LLM fields against human reading of the same text.
Proposal fields: seniority, language, location (city), visa stance.
Work mode is reported as support because the product schema emits it.
Format presence $\neq$ correctness.
Then, on eight constraint queries (two each from seniority, language, location, visa), I compared full semantic ranking vs human-filter-then-rank vs model-filter-then-rank.
That is an example, not a production filter claim.

\section{Second-person labelling}
An independent rater labelled about 10 queries (40 judgments) with the same written rules, blind to my grades.
I report exact agreement and Cohen's $\kappa$ \citep{cohen1960kappa}.
Disagreements stayed in the file.
After feedback on silent visa/remote text, protocol v2.2 says: judge only from the JD; if sponsorship or work mode cannot be verified, mark unclear and grade 0 on that hard constraint.

\section{Model choice, cost, ethics}
Semantic method is fixed to OpenAI \texttt{text-embedding-3-small}.
No provider bake-off as an RQ.
Support note only: live ranking used 170 embedding calls at about \$0.00025 USD logged API cost; RQ3 used 40 enrichment calls.
Cheap to repeat --- not a pricing study.
Bedrock stayed out because of quota, as in the proposal.

Ads are public.
I do not publish private seeker CVs in the tables.
I study short-list advice on one case, not hiring decisions.
GDPR and the EU AI Act matter for later product use \citep{eu2016gdpr,eu2024aiact}; this chapter only records the evaluation design.
Limits: one snapshot, one embedder, author-primary labels, moderate second-rater agreement when ads omit visa or remote detail.

\section{How the run was ordered}
In short: freeze methods in code; write rules; pull and freeze the snapshot; write the 50 queries; label without peeking at model ranks; run the three rankers; compute nDCG@10 / P@5 / R@20; run overall bootstrap and Wilcoxon; tag RQ2 losers; run the 40-job field check and the eight-query filter example; collect the second-rater pack.
That order is the practical form of the design-science evaluate step \citep{peffers2007dsrm,hevner2004dsr}.
It also blocks the usual leaks: method leakage into labels, pilot reuse, smoke-test embeddings in the main table, over-claiming on tiny category cells, and hybrid confusion in RQ1.

Replication artefacts (snapshot, queries, labels, scripts, result JSON/MD, second-rater files) live under \texttt{evals/} in the DataForge repo.
I cite numeric summaries rather than dumping every raw row.

"""

DISCUSSION = r"""\chapter{Discussion}
% Weight ~5%. Pass: de-AI. Author rewrite still required.

\section{When semantic matching helps}
On this live set, embeddings did not win overall.
They were least far behind on skills, seniority and language --- still usually under TF-IDF.
So ``helps'' here is modest: less damage on skill-like wording than on place or visa rules.
It does \emph{not} mean semantic ranking should be the default short list on DataForge today.

\section{When it does not}
Location and visa are where the semantic list falls over (Table~\ref{tab:category_ndcg}).
RQ2 shows the pattern: wrong jobs creep into the top-10, or good constraint-OK jobs stay buried while keywords keep the token.
If a seeker cares about city, work permit or seniority words that actually appear in the ad, that keyword habit is useful.

\section{Hypotheses on this set}
H1 is not supported: on skills, semantic does not beat both keyword methods.
H2 largely holds in the descriptive tables --- TF-IDF or the wizard lead on constraint categories, with ugly location/visa gaps.
H3 is mixed: filters can lift mean nDCG on the small example, but the human-filter path is jumpy query by query.
H4 holds: format was 100\% present, mean proposal-field accuracy only 77\%.
A failed H1 is still fine; the plan was fixed first.

\section{What I would tell a seeker using DataForge}
Default to keyword or TF-IDF on this evidence.
Keep semantic as an optional ``explore paraphrases'' view with a constraint warning.
If enrichment chips are shown, say they can be wrong --- a green JSON box is not proof that seniority or work mode is correct.

\section{Limits}
One 120-job snapshot, one embedding model, my labels as primary, only moderate second-rater agreement, many silent ads, small category cells.
This is a case finding, not a claim about every European board.

\section{Reading the result against person-job fit hopes}
Neural person-job fit papers often report gains on large recruitment data \citep{qin2018personjob,zhu2018personjob}.
Dense job-document work points the same way \citep{elsafty2018dense}.
My set does not kill that literature.
It shows a seeker-facing early-career snapshot where a fixed commercial embedding loses overall to TF-IDF and a transparent wizard.
Domain, typed constraints and silent ads change the story --- which is why a typed case study was worth doing.

\section{Method choice on the product}
If DataForge needs one default list, TF-IDF is strongest overall here.
The wizard stays useful because people can understand it.
Semantic can stay optional, with hard filters before dense rank if we build a hybrid later.
Do not hope cosine alone will respect visa or city.

\section{Labelling practice}
Silent ads hurt.
If sponsorship only appears on the application form, a JD-only label cannot invent it --- unclear is the honest mark.
Second raters will disagree when one person infers a pass and the other refuses.
Better to keep the disagreement than delete the hard cases.

"""

IMPLICATIONS = r"""\chapter{Implications and Future Research}
% Weight ~10%. Pass: de-AI. Author rewrite still required.

\section{Implications}
For the product: keep the wizard and a strong sparse ranker visible; treat semantic ranking as an optional view; if you show enrichment chips, show uncertainty too.
For research on seeker advice: report typed query results and miss tags, not only one overall score.
For responsible use: keep seeker advice separate from employer ranking of people \citep{geyik2019fairness,veale2021aiact}.

Early-career seekers in Europe often need hard filters as much as paraphrase recovery.
A system that only maximises semantic similarity wastes time on wrong cities or blocked visa roles.
Keyword methods are not ``old-fashioned'' in that setting; they are sometimes safer.

The work still fits an M.Sc.\ Data Science profile: measure a real ranking comparison on a running system under design science / case evaluation \citep{hevner2004dsr,peffers2007dsrm,yin2018case}.
The required research paper can reuse the same RQs and tables in shorter IEEE form; the thesis keeps the full evidence chain.

\section{Future research}
Natural next steps (not required to answer the present RQs): larger labelled sets; BM25 as an extra sparse control \citep{robertson2009bm25}; a second embedding model under the same locked rules; filter-then-rank hybrids with human-checked fields; a bigger multi-rater study; a careful online seeker test after the offline claim is stable.

\section{Conclusions}
I asked when semantic job matching helps on DataForge, and when it does not.
On the final live set, TF-IDF ranked best overall, then the keyword wizard, then OpenAI embeddings, with significant paired gaps.
Semantic losses on constraint queries often looked constraint-linked.
Enrichment fields were structurally present but only partly correct.
Practical takeaway for this case: keyword methods are safer for hard rules; semantic matching is not a free upgrade.

\section{Roadmap notes for DataForge}
Three product moves follow from the numbers without inventing new RQs: keep TF-IDF (or an equally strong sparse ranker) in the serving path; keep the wizard as an explainable baseline; if semantic stays in the UI, pair it with constraint warnings or hard filters, and do not treat valid JSON as truth.

\section{How I would frame review and colloquium}
One sentence for supervisors: on DataForge, TF-IDF beats the wizard and OpenAI embeddings overall, and semantic losses are often constraint-linked.
Under an augmented-analytics colloquium theme, that is a story about when an AI matching layer adds value and when a simpler baseline is safer --- without needing a fake ``embeddings must win'' plot.

\section{Consistency with Proposal Revised 2.0}
Interpretation stays inside the registered plan: three distinct methods; final set separate from pilot; overall significance as the main statistical claim; categories descriptive; RQ2 as miss review; RQ3 as sample field check plus short-list example.
No excluded item (multi-provider bake-off, employer ranking, lakehouse rebuild) is smuggled back into the claim.

"""


def splice_chapter(text: str, title: str, new_body: str) -> str:
    pat = rf"(\\chapter\{{{re.escape(title)}\}})"
    m = re.search(pat, text)
    if not m:
        raise SystemExit(f"missing chapter {title}")
    start = m.start()
    # next chapter or clearpage before bib
    rest = text[m.end() :]
    nxt = re.search(r"\\chapter\{|\\clearpage\s*\\bibliography", rest)
    if not nxt:
        raise SystemExit(f"no end for {title}")
    end = m.end() + nxt.start()
    return text[:start] + new_body + text[end:]


def humanize_theory(chunk: str) -> str:
    """Light structural de-AI on Theory without deleting citations/content."""
    reps = [
        (r"\bThis thesis\b", "This work"),
        (r"\bthis thesis\b", "this work"),
        (r"\bThe thesis\b", "The study"),
        (r"\bthe thesis\b", "the study"),
        (r"That is why ", "So "),
        (r"It does not ", "It doesn't "),
        (r"It is not ", "It's not "),
        (r"First, ", ""),
        (r"Second, ", ""),
        (r"Third, ", ""),
        (r"Fourth, ", ""),
        (r"Fifth, ", ""),
        (r"In short, ", ""),
        (r"The goal is not a full history of recruitment software\.\nThe goal is enough theory",
         "I am not writing a museum history of recruiting software.\nI need enough theory"),
        (r"Because literature is about half of the grade, this chapter is longer than the other chapters on purpose\.",
         "Literature is about half the grade, so this chapter runs long on purpose."),
        (r"What is new for this work is the chance to measure",
         "What I can add is a measurement of"),
        (r"The theory chapter therefore keeps coming back to constraints, not only to paraphrase matching\.",
         "I keep circling back to constraints, not only paraphrase matching."),
        (r"Eight seniority queries are enough for an illustration, not for a policy\.",
         "Eight balanced constraint queries are enough for an illustration, not for a policy."),
    ]
    for a, b in reps:
        chunk = re.sub(a, b, chunk)
    # break some "X. Y. Z." monotony by joining selected short pairs is risky; skip
    # rewrite chapter open more naturally
    old_open = """Job matching sits between information retrieval and labour-market practice.
This work reviews the ideas used later in the DataForge case: keyword scoring, TF-IDF, dense embeddings, ranking metrics, design-science evaluation, and the limit between seeker advice and hiring tools.
I am not writing a museum history of recruiting software.
I need enough theory to explain the three methods, the metrics, and the research questions.
Where the literature is large, the chapter stays selective.
It prefers peer-reviewed work and clear links to the Proposal Revised 2.0 plan.
The chapter moves from the labour-market matching problem, to sparse and dense ranking methods, to evaluation, method philosophy, and responsible use.
The last section states the gap that the empirical chapters fill.
Literature is about half the grade, so this chapter runs long on purpose."""
    new_open = """Job matching sits awkwardly between classic IR and day-to-day hiring practice.
Before I show numbers on DataForge, I need the pieces that the experiment actually uses: keyword scoring, TF-IDF, dense embeddings, ranking metrics, design-science evaluation, and the thin line between seeker advice and hiring tools.
I am not writing a museum history of recruiting software.
I need enough theory to explain the three methods, the metrics, and the research questions --- selective on purpose, peer-reviewed where I can, and tied to Proposal Revised 2.0.
The path is: labour-market matching problem, then sparse vs dense ranking, then evaluation, then method philosophy and responsible use, then the gap the empirical chapters try to fill.
Literature is about half the grade, so this chapter runs long on purpose."""
    # after first replace pass, "This work reviews" may exist
    chunk2 = chunk
    # replace first ~9 lines after chapter comment
    chunk2 = re.sub(
        r"(%[^\n]*\n\n)Job matching sits between.*?on purpose\.",
        r"\1" + new_open,
        chunk2,
        count=1,
        flags=re.S,
    )
    if chunk2 == chunk:
        # fallback if comment line differs
        chunk2 = re.sub(
            r"Job matching sits between information retrieval and labour-market practice\..*?on purpose\.",
            new_open,
            chunk,
            count=1,
            flags=re.S,
        )
    return chunk2


def humanize_results(chunk: str) -> str:
    chunk = re.sub(r"\bThis thesis\b", "This work", chunk)
    chunk = re.sub(r"\bthis thesis\b", "this work", chunk)
    chunk = re.sub(r"Eight seniority queries are enough", "Eight balanced constraint queries are enough", chunk)
    chunk = re.sub(
        r"The final scored set has 50 queries and 120 jobs with complete descriptions\.\nSemantic embeddings use OpenAI \\texttt\{text-embedding-3-small\}\.\nThe pilot set is not mixed into these tables\.\nEach query sits in one category: skills, seniority, language, location, or visa\.",
        "Final scored set: 50 queries, 120 full job descriptions, OpenAI \\texttt{text-embedding-3-small}.\nPilot numbers stay out of these tables.\nEach query sits in exactly one category (skills, seniority, language, location, visa).",
        chunk,
    )
    chunk = re.sub(r"So H1 \(semantic beats both keyword methods on skills\) is not supported on this set\.",
                   "H1 (semantic beats both keyword methods on skills) fails on this set.", chunk)
    chunk = re.sub(r"So H3 is only partly supported:", "H3 is only partly supported:", chunk)
    return chunk


def main() -> None:
    text = ROOT.read_text(encoding="utf-8")
    text = splice_chapter(text, "Introduction", INTRO)
    # Theory: extract, humanize, put back
    m = re.search(r"\\chapter\{Theoretical Background\}", text)
    rest = text[m.end() :]
    nxt = re.search(r"\\chapter\{", rest)
    th = text[m.start() : m.end() + nxt.start()]
    th_h = humanize_theory(th)
    text = text[: m.start()] + th_h + text[m.end() + nxt.start() :]

    text = splice_chapter(text, "Research Questions", RQ)
    text = splice_chapter(text, "Methodology", METHODS)

    m = re.search(r"\\chapter\{Results\}", text)
    rest = text[m.end() :]
    nxt = re.search(r"\\chapter\{", rest)
    res = text[m.start() : m.end() + nxt.start()]
    text = text[: m.start()] + humanize_results(res) + text[m.end() + nxt.start() :]

    text = splice_chapter(text, "Discussion", DISCUSSION)
    text = splice_chapter(text, "Implications and Future Research", IMPLICATIONS)

    # global leftover formulaic glue
    text = re.sub(r"\bThis thesis\b", "This work", text)
    text = re.sub(r"\bthis thesis\b", "this work", text)

    ROOT.write_text(text, encoding="utf-8")
    print("wrote", ROOT)
    print("chars", len(text))


if __name__ == "__main__":
    main()
