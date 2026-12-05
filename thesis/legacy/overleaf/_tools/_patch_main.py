"""One-shot structural polish for main.tex. Numbers only from locked evals."""
from __future__ import annotations

import re
from pathlib import Path

PATH = Path(__file__).with_name("main.tex")
text = PATH.read_text(encoding="utf-8")

# --- Front matter ---
text = text.replace(
    r"\renewcommand{\matriculation}{TODO-MATRICULATION}",
    r"\renewcommand{\matriculation}{35117821}",
)

# --- Broken macros / quotes ---
# Line 546 had a TAB before "exttt" (missing backslash).
broken_tab = "OpenAI \textt{text-embedding-3-small}."
# Construct with real tab character
broken_tab = "OpenAI " + "\t" + "exttt{text-embedding-3-small}."
text = text.replace(broken_tab, r"OpenAI \texttt{text-embedding-3-small}.")
text = re.sub(
    r"OpenAI[ \t]+\\?texttt\{text-embedding-3-small\}\.",
    r"OpenAI \\texttt{text-embedding-3-small}.",
    text,
)
text = text.replace(
    r"about \.00025 for 170 embedding calls",
    r"about \$0.00025 USD for 170 embedding calls",
)
text = text.replace(
    "It is not evidence that `AI matching is free'', and it is not a pricing model.",
    "It is not evidence that ``AI matching is free'', and it is not a pricing model.",
)
text = text.replace(
    "I would not claim DataForge `proves embeddings fail everywhere''.",
    "I would not claim DataForge ``proves embeddings fail everywhere''.",
)
text = text.replace(
    "`AI best match'' is marketing.\n`Keyword list'', `TF-IDF list'', `semantic exploration'' is closer to what I measured.",
    "``AI best match'' is marketing.\n``Keyword list'', ``TF-IDF list'', ``semantic exploration'' is closer to what I measured.",
)

# Wilcoxon p ≈ 0 -> p < 0.001 (exact key lines)
text = text.replace(
    r"Wilcoxon $p \approx 0$",
    r"Wilcoxon $p < 0.001$",
)
text = text.replace(
    r"Wilcoxon $p \approx 0$",
    r"Wilcoxon $p < 0.001$",
)
# list item form
text = re.sub(
    r"(semantic minus TF-IDF:.*?Wilcoxon )\$p \\approx 0\$",
    r"\1$p < 0.001$",
    text,
)

# Proposal Revised 2.0 -> formal phrasing (prose only; keep file-header comments)
def replace_proposal(s: str) -> str:
    # keep comment lines with Proposal Revised
    out = []
    for line in s.splitlines(keepends=True):
        if line.lstrip().startswith("%"):
            out.append(line)
            continue
        line = line.replace(
            "Proposal Revised 2.0",
            "the approved research proposal",
        )
        out.append(line)
    return "".join(out)


text = replace_proposal(text)

# Grade-weight diary lines
text = text.replace(
    r"\item Write the thesis and the required research paper; literature carries about half the grade weight.",
    r"\item Write the thesis and the required research paper with a substantial theoretical background chapter.",
)
text = text.replace(
    "Chapter~2 is the long literature chapter (about half the grade).",
    "Chapter~2 is the long literature chapter.",
)
text = text.replace(
    "so the literature weight stays visible",
    "so the source map stays explicit",
)

# Section renames / Ch1
text = text.replace(
    r"\section{Why I care about this as the builder}",
    r"\section{Author Motivation and Practical Context}",
)

# Matriculation / Bedrock informal notes in Ch1 contribution block
text = text.replace(
    "I also keep clear non-goals: no lakehouse rebuild, no waiting on blocked Bedrock quota, no euros-per-1{,}000 cost model as a research claim, and no ranking of people for employers.\n"
    "Matriculation ends earlier than the office date, so I finished the empirical run early and use the writing window for literature and interpretation.\n"
    "Do not mix pilot nDCG into the final tables.",
    "I also keep clear non-goals: no lakehouse rebuild, no multi-provider bake-off delayed by API quota limits, no euros-per-1{,}000 cost model as a research claim, and no ranking of people for employers.\n"
    "The empirical run was completed under a fixed cutoff before the writing window, so literature and interpretation could use the remaining time.\n"
    "Do not mix pilot nDCG into the final tables.",
)

# --- Consolidate late Chapter 2 (from Connecting IR ... through Source quality) ---
LATE_CH2_START = r"\section{Connecting IR baselines to the DataForge comparison}"
LATE_CH2_END = r"%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%"  # before RQ chapter

idx_start = text.find(LATE_CH2_START)
idx_end = text.find(r"\chapter{Research Questions}", idx_start)
if idx_start < 0 or idx_end < 0:
    raise SystemExit(f"late ch2 markers not found: {idx_start}, {idx_end}")

NEW_LATE_CH2 = r"""\section{Connecting IR baselines to the DataForge comparison}
The three locked methods align with the IR story above. The Career Matching Wizard is a transparent product baseline over skills, title and location. TF-IDF is the classical sparse baseline \citep[cf.][]{salton1988termweighting,manning2008ir}. The embedding method is a dense semantic baseline in the sentence and passage retrieval family \citep[cf.][]{reimers2019sbert,karpukhin2020dpr,openai2024embeddings}. Keeping them separate makes RQ1 answerable.

RQ2 adapts ordinary IR error analysis to DataForge: when semantic ranking loses, tag whether the miss looks constraint-linked (location, language, visa, seniority). Graded labels from 0 to 3 fit early-career ads better than binary labels, because not every ``relevant'' job is equally useful \citep[cf.][]{jarvelin2002ndcg}. The protocol also keeps an unclear flag when the advert is silent on a hard rule; Protocol v2.2 treats unverifiable hard constraints as unclear and not as successful matches for that rule \citep[cf.][]{cohen1960kappa,landis1977kappa}.

\section{Sparse versus dense retrieval as a research tension}
Sparse methods are usually strongest when exact terms matter. Dense methods are usually strongest when vocabulary mismatch dominates \citep[cf.][]{robertson2009bm25,karpukhin2020dpr,manning2008ir}. Job matching contains both conditions at once. Skills push toward dense retrieval because companies paraphrase heavily. City, visa, language and seniority push back toward sparse signals or explicit filters. That is why typed evaluation matters more than one overall average. The approved research proposal keeps the five categories visible for that reason. Transformers and sentence embeddings made dense ranking easy to ship \citep[cf.][]{vaswani2017attention,devlin2019bert,reimers2019sbert,openai2024embeddings}. None of that removes the sparse-versus-dense tension. It only makes the semantic option easier to test.

\section{Design evaluation versus model novelty}
The design-science literature supports careful evaluation of an artefact in context when that is the open question \citep[cf.][]{hevner2004dsr,peffers2007dsrm}. Person-job fit papers show what large-scale neural modelling can achieve on big datasets \citep[cf.][]{qin2018personjob,zhu2018personjob}. I am not trying to beat that literature on its own ground. I ask a smaller question: does one fixed semantic method help on DataForge, and where does it fail? Case-study logic supports that narrower choice \citep[cf.][]{yin2018case}. The lakehouse remains context \citep[cf.][]{armbrust2021lakehouse}. The evaluation pack is the research artefact.

\section{Responsible use notes for short-list tools}
Seeker short lists still shape effort and expectation. Wrong cities waste time. Wrong visa chips push people into dead ends. GDPR and the AI Act supply the wider legal frame if personal data are processed later \citep[cf.][]{eu2016gdpr,eu2024aiact,veale2021aiact}. Employment-ranking work reminds us that ranking choices are never fully neutral \citep[cf.][]{geyik2019fairness}. Job-recommender surveys keep seeker advice separate from employer ranking of people \citep[cf.][]{deruijt2021jrs,alotaibi2012survey}. For DataForge, the practical lesson is simple: stay on the seeker side, show uncertainty where field quality is weak, and do not confuse valid format with correct content.

\section{Operational definitions and validity threats}
In this thesis, keyword matching means ranking by shared words or sparse term weights without a neural embedding. TF-IDF matching means cosine ranking over TF-IDF vectors \citep[cf.][]{salton1988termweighting}. Semantic matching means cosine ranking over dense vectors from one fixed embedding model \citep[cf.][]{reimers2019sbert,openai2024embeddings}. A constraint query includes one hard rule from seniority, language, location or visa. A skills query focuses on role and skill fit. nDCG@10 is the primary metric \citep[cf.][]{jarvelin2002ndcg}. Overall significance means paired tests across all queries at $\alpha=0.05$ \citep[cf.][]{smucker2007significance}.

The literature already predicts the main threats: label noise and disagreement \citep[cf.][]{voorhees2001philosophy,cohen1960kappa}; offline versus online divergence \citep[cf.][]{abel2017recsys}; dense underperformance when exact tokens matter \citep[cf.][]{robertson2009bm25,karpukhin2020dpr}; and duty-of-care concerns for employment-related AI \citep[cf.][]{geyik2019fairness,veale2021aiact}.

\section{Worked scenarios for the five query types}
In a skills query, dense embeddings have a natural theoretical edge on paraphrase (``machine learning'' versus ``ML'') \citep[cf.][]{reimers2019sbert,elsafty2018dense}. Sparse methods can still win if exact tool names dominate. In seniority, language and location queries, one short hard token can cancel a long attractive paragraph, which gives sparse methods and hard filters an edge \citep[cf.][]{manning2008ir,robertson2009bm25}. Visa queries are messier because sponsorship language is often missing or vague, so both ranking noise and labelling disagreement are expected \citep[cf.][]{voorhees2001philosophy,cohen1960kappa}. Mixed German--English ads make decisive tokens such as ``Berlin'' or ``Werkstudent'' especially valuable for sparse baselines \citep[cf.][]{manning2008ir,salton1988termweighting}. Cosine geometry helps paraphrase but does not encode rule satisfaction \citep[cf.][]{reimers2019sbert,karpukhin2020dpr}. These scenarios motivate the typed query design in the approved research proposal.

\section{Source map and remaining gap}
Core support comes from bilateral matching and job-recommender surveys \citep[cf.][]{malinowski2006matching,alotaibi2012survey,deruijt2021jrs,abel2017recsys}; person-job fit and dense job-document work \citep[cf.][]{qin2018personjob,zhu2018personjob,elsafty2018dense}; sparse and dense IR baselines \citep[cf.][]{salton1988termweighting,manning2008ir,robertson2009bm25,mikolov2013word2vec,vaswani2017attention,devlin2019bert,reimers2019sbert,karpukhin2020dpr,openai2024embeddings}; evaluation and agreement tools \citep[cf.][]{jarvelin2002ndcg,voorhees2001philosophy,smucker2007significance,wilcoxon1945,cohen1960kappa,landis1977kappa}; design-science and case framing \citep[cf.][]{hevner2004dsr,peffers2007dsrm,yin2018case,armbrust2021lakehouse}; and responsible-use boundaries \citep[cf.][]{geyik2019fairness,veale2021aiact,eu2016gdpr,eu2024aiact}.

What the literature shows less clearly is when a simple embedding ranker beats keyword methods on one live early-career European store, and when losses are better explained by missed constraints than by general semantic weakness. That remaining gap is where RQ1--RQ3 come from. The next chapters state the questions and test them on the locked live set.

"""

text = text[:idx_start] + NEW_LATE_CH2 + text[idx_end:]

# --- RQ chapter lead ---
text = text.replace(
    "The questions below are copied from the approved research proposal on purpose.\n"
    "I am not rebuilding the lakehouse, and I am not turning cost or provider choice into separate RQs.",
    "The questions below follow the approved research proposal on purpose.\n"
    "I am not rebuilding the lakehouse, and I am not turning cost or provider choice into separate RQs.",
)

# --- Methods: datasets / ranking / rubric / figures ---
OLD_DATASETS = r"""\section{Datasets}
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
"""

NEW_DATASETS = r"""\section{Datasets}
The pilot (103 queries, 96 jobs) is closed.
Its nDCG numbers stay out of the main final table.

For the final set I pulled live Jobs API data (about 11{,}445 ads), then froze 120 jobs with complete descriptions.
I wrote 50 new queries with exact counts of 10 skills, 10 seniority, 10 language, 10 location and 10 visa queries --- one category rule per query.
A job is relevant only if skills fit and the category rule holds when the advert states it.
If the advert is silent, I mark the constraint unclear.
Grades are 0--3 under Protocol DF-SR-2026-10 v2.2.
I labelled the full set; main tables use my labels.

\begin{figure}[ht]
\centering
\includegraphics[width=\textwidth]{figures/fig_pipeline.pdf}
\caption{Locked DataForge evaluation pipeline: lakehouse snapshot, typed queries, three distinct rankers, and RQ1--RQ3 checks.}
\label{fig:pipeline}
\end{figure}

Figure~\ref{fig:pipeline} summarises the locked run used in later chapters.

\section{Relevance rubric (Protocol v2.2)}
\begin{table}[ht]
\centering
\caption{Graded relevance scale used for all final labels (Protocol v2.2).}
\label{tab:relevance_rubric}
\begin{tabular}{cl}
\toprule
Grade & Meaning \\
\midrule
0 & Not relevant \\
1 & Weak / stretch \\
2 & Good fit \\
3 & Excellent fit \\
\bottomrule
\end{tabular}
\end{table}

A job must fit the skill profile and, for constraint queries, the category rule when the advert states that rule.
If the advert is silent on the hard rule, the rater marks \emph{unclear} and does not invent visa, language, seniority or work-mode facts.
Protocol v2.2 adds a coding rule for silent sponsorship or silent remote/onsite/hybrid wording: judge only from JD text; if the hard constraint cannot be verified, mark unclear and grade 0 on that hard rule.

\section{Ranking methods}
Three methods, never merged into one hybrid for RQ1.
All three are implemented in the locked \texttt{evals/final\_ranking.py} path.

\paragraph{Keyword wizard.}
Product Career Matching Wizard: token overlap with skills 60\%, title 20\%, location 20\%.
Tokens are lower-cased alphanumeric strings of length $\geq 3$ (regex \texttt{[a-z0-9\_]\{3,\}}).
Transparent keyword baseline.

\paragraph{TF-IDF.}
Custom local TF-IDF (not a third-party library wrapper): same tokenizer as the wizard; unigram tokens only; no stopword list; per-term weight $(c/|d|)\cdot(\log((1+N)/(1+\mathrm{df}))+1)$; cosine similarity between query and job vectors \citep[cf.][]{salton1988termweighting}.
Still keyword-style --- not an embedding model.

\paragraph{Semantic embeddings.}
OpenAI \texttt{text-embedding-3-small} for query and job, cosine rank \citep[cf.][]{openai2024embeddings}.
Dense sentence embeddings are a common paraphrase tool \citep[cf.][]{reimers2019sbert}; here the commercial model stays fixed for the whole run.
No LLM field tags inside this ranker.
"""

if OLD_DATASETS not in text:
    raise SystemExit("OLD_DATASETS block not found")
text = text.replace(OLD_DATASETS, NEW_DATASETS)

OLD_RQ3 = r"""\section{RQ3 field check and filter example}
On 40 jobs I scored LLM fields against human reading of the same text.
Proposal fields: seniority, language, location (city), visa stance.
Work mode is reported as support because the product schema emits it.
Format presence $\neq$ correctness.
Then, on eight constraint queries (two each from seniority, language, location, visa), I compared full semantic ranking vs human-filter-then-rank vs model-filter-then-rank.
That is an example, not a production filter claim.
"""

NEW_RQ3 = r"""\section{RQ3 field check and filter example}
On 40 jobs I scored LLM enrichment fields against human reading of the same text.
The enrichment call uses OpenAI \texttt{gpt-4o-mini} with temperature 0 and \texttt{response\_format=json\_object}.
The prompt asks for JSON keys \texttt{seniority}, \texttt{visa\_stance}, \texttt{language}, \texttt{english\_ok}, \texttt{work\_mode} and \texttt{city}, with fixed enum-like value sets; on failure the code falls back to deterministic DE/EN rules.
Proposal fields for accuracy: seniority, language, location (city), visa stance.
Work mode is reported as support because the product schema emits it.
Format presence $\neq$ correctness.
Then, on eight constraint queries (two each from seniority, language, location, visa), I compared full semantic ranking vs human-filter-then-rank vs model-filter-then-rank.
That is an example, not a production filter claim.
"""

if OLD_RQ3 not in text:
    raise SystemExit("OLD_RQ3 block not found")
text = text.replace(OLD_RQ3, NEW_RQ3)

text = text.replace(
    "Bedrock stayed out because of quota, as in the proposal.",
    "A second cloud embedding path stayed out of the main comparison because of API quota limits stated in the approved research proposal.",
)

text = text.replace(
    "About ten queries per category is small, and that is exactly why I refuse to run category significance tests as the main claim.\n"
    "Still, ten per cell is enough to see ugly gaps --- especially on location --- without pretending it is a multi-site RCT.",
    "Exactly ten queries per category is small, and that is exactly why I refuse to run category significance tests as the main claim.\n"
    "Still, ten per cell is enough to see ugly gaps --- especially on location --- without pretending it is a multi-site RCT.",
)

# --- Results fixes ---
text = text.replace(
    "Final scored set: 50 queries, 120 full job descriptions, OpenAI \texttt{text-embedding-3-small}.\n"
    "Pilot numbers stay out of these tables.\n"
    "Each query sits in exactly one category (skills, seniority, language, location, visa).",
    "Final scored set: 50 queries (10 per category), 120 full job descriptions, OpenAI \\texttt{text-embedding-3-small}.\n"
    "Pilot numbers stay out of these tables.\n"
    "Each query sits in exactly one category (skills, seniority, language, location, visa).",
)

# Insert figures after overall table commentary / category / significance / rq2 / rq3
# Find "This is the main RQ1 overall picture." and append figure
marker = "This is the main RQ1 overall picture."
fig_overall = r"""
\begin{figure}[ht]
\centering
\includegraphics[width=\textwidth]{figures/fig_ndcg_comparison.pdf}
\caption{Overall and per-category nDCG@10 on the live final set (50 queries, 120 jobs). Category bars are descriptive.}
\label{fig:ndcg}
\end{figure}
Figure~\ref{fig:ndcg} shows the same overall order as Table~\ref{tab:overall_ndcg}, with the category gaps that matter later for seekers.
"""
if marker in text and "fig:ndcg" not in text:
    text = text.replace(marker, marker + "\n" + fig_overall, 1)

# After significance list, ensure p < 0.001 already handled; add paired CI figure near RQ2
rq2_marker = r"\section{Miss review (RQ2)}"
fig_rq2 = r"""\begin{figure}[ht]
\centering
\includegraphics[width=\textwidth]{figures/fig_paired_ci_rq2.pdf}
\caption{Overall paired nDCG@10 differences with 95\% bootstrap CIs, and RQ2 miss-tag counts on semantic-loser queries (tags can overlap).}
\label{fig:paired_rq2}
\end{figure}

"""
if rq2_marker in text and "fig:paired_rq2" not in text:
    text = text.replace(rq2_marker, fig_rq2 + rq2_marker, 1)

# Add qualitative example after miss review intro if not present
if "final\\_location\\_04" not in text and r"final\_location\_04" not in text:
    loc_ex = (
        "One clear example is query \\texttt{final\\_location\\_04}: semantic nDCG@10 $=0.000$ while wizard and TF-IDF both reach $1.000$, "
        "with tags \\texttt{constraint\\_miss} and \\texttt{buried\\_constraint\\_ok} and ten constraint-fail jobs in the semantic top-10.\n"
    )
    # insert after first paragraph of miss review - look for tag sentence
    needle = "Structured review --- not a fourth ranker."
    # actually that's methods. In results:
    needle2 = r"\section{Miss review (RQ2)}"
    # find next blank after a first few lines of that section - simpler: after table caption of miss tags if any
    # Use a stable results sentence
    for cand in [
        "Among constraint-category losses, almost all cases show at least one constraint-linked pattern.",
        "When semantic loses on constraint queries, a large share of cases show either constraint-failing jobs",
    ]:
        if cand in text:
            text = text.replace(cand, cand + "\n" + loc_ex, 1)
            break
    else:
        # insert right after fig+section header block by searching tag counts table area
        if r"\section{Miss review (RQ2)}" in text:
            # append after section header line content - handled below with broader replace
            pass

# RQ3 figure
rq3_sec = r"\section{Enrichment field sample and short-list example (RQ3)}"
fig_rq3 = r"""\begin{figure}[ht]
\centering
\includegraphics[width=\textwidth]{figures/fig_rq3_fields_filters.pdf}
\caption{RQ3 per-field accuracy on 40 jobs, and nDCG@10 under full semantic versus human/model field filters on eight constraint queries.}
\label{fig:rq3}
\end{figure}

"""
if rq3_sec in text and "fig:rq3" not in text:
    text = text.replace(rq3_sec, fig_rq3 + rq3_sec, 1)

# --- Cut late Chapter 5 repetition (from Reading the overall table ... through end before Discussion) ---
ch5_cut_start = r"\section{Reading the overall table against the pilot}"
ch5_cut_end = r"\chapter{Discussion}"
i5s = text.find(ch5_cut_start)
i5e = text.find(ch5_cut_end)
if i5s < 0 or i5e < 0:
    raise SystemExit(f"ch5 cut markers not found: {i5s}, {i5e}")

NEW_CH5_TAIL = r"""\section{Reading guide beside the tables}
The pilot set had small and non-significant gaps; the final live set shows larger gaps and significant overall paired differences.
That change does not mean the pilot was wrong. It means a new labelled snapshot can tell a clearer story.

A simple reading guide for the tables is enough.
If the question is ``what should be the default ranker on this snapshot?'', the answer is TF-IDF by overall nDCG@10.
If the question is ``where does semantic ranking look least bad?'', look at skills, seniority and language.
If the question is ``where does semantic ranking fail hardest?'', look at location and visa (Figure~\ref{fig:ndcg}).
If the question is ``why does semantic ranking lose?'', use the RQ2 tag counts (Figure~\ref{fig:paired_rq2}).
If the question is ``can enrichment fields be trusted as filters?'', use the RQ3 accuracy gap and the unstable human-filter example on \\texttt{final\\_seniority\\_01} (Figure~\ref{fig:rq3}).

Abel et al.\ warn that offline and online job-recommendation outcomes can differ \citep[cf.][]{abel2017recsys}.
This work accepts that warning and still does the offline study first.
Category rows stay descriptive. Overall paired tests carry the significance claim. RQ2 tags can overlap. RQ3 uses a sample, not the full snapshot. Second-rater agreement is a check, not a replacement for author labels.

"""

text = text[:i5s] + NEW_CH5_TAIL + text[i5e:]

# Fix double-escaped texttt that may have been introduced in NEW_CH5_TAIL
text = text.replace(r"\\texttt{final\\_seniority\\_01}", r"\texttt{final\_seniority\_01}")

# Ensure location example exists in miss review - inject if missing
if r"final\_location\_04" not in text:
    # after miss review section - find first occurrence of buried_constraint or similar in results
    m = re.search(r"(\\section\{Miss review \(RQ2\)\}.*?\n)", text)
    # insert after first paragraph following section - look for "\begin{table}" of miss tags
    mt = text.find(r"\section{Miss review (RQ2)}")
    # find end of first non-empty paragraph after tables? Insert before Enrichment section
    insert_at = text.find(r"\begin{figure}[ht]", text.find(r"\section{Enrichment field sample"))
    # better: after miss review table block - search tag line
    for line_pat in [
        "tags can overlap",
        "constraint-linked",
        "Miss tags",
    ]:
        pass
    # Place after fig:paired_rq2 caption block's following section content:
    anchor = r"\label{fig:paired_rq2}"
    pos = text.find(anchor)
    if pos > 0:
        # find next \section after miss review content - insert before Enrichment fig
        enr = text.find(r"\begin{figure}[ht]", text.find("Enrichment field sample"))
        # Insert example paragraph just before enrichment figure
        example_para = (
            "\nOne clear RQ2 example is query \\texttt{final\\_location\\_04}: semantic nDCG@10 $=0.000$ while wizard and TF-IDF both reach $1.000$, "
            "with tags \\texttt{constraint\\_miss} and \\texttt{buried\\_constraint\\_ok} and ten constraint-fail jobs in the semantic top-10.\n\n"
        )
        # Find end of miss review section = start of enrichment figure we inserted
        er = text.find(r"\begin{figure}[ht]\n\centering\n\includegraphics[width=\\textwidth]{figures/fig_rq3_fields_filters.pdf}")
        if er < 0:
            er = text.find(r"figures/fig_rq3_fields_filters.pdf")
            er = text.rfind(r"\begin{figure}", 0, er)
        if er > 0 and r"final\_location\_04" not in text:
            text = text[:er] + example_para + text[er:]

# Discussion Bedrock / cost already partly fixed
text = text.replace(
    "Bedrock stayed out because of quota.\nWaiting for it would have delayed the typed study for no gain on RQ1--RQ3.",
    "A second cloud embedding path stayed out because of API quota limits.\nWaiting for quota would have delayed the typed study for no gain on RQ1--RQ3.",
)

# --- Chapter 7 consolidate informal sections ---
ch7_start = r"\section{How I would say it in review or colloquium}"
ch7_end = r"\clearpage"
i7s = text.find(ch7_start)
i7e = text.find(ch7_end, i7s)
if i7s < 0 or i7e < 0:
    raise SystemExit(f"ch7 markers not found: {i7s}, {i7e}")

NEW_CH7_TAIL = r"""\section{Fidelity to the Registered Design}
Interpretation stays inside the registered plan.
Three distinct methods.
Final set separate from pilot.
Overall significance as the main statistical claim.
Categories descriptive.
RQ2 as miss review.
RQ3 as sample field check plus short-list example.
No excluded item --- multi-provider bake-off, employer ranking, lakehouse rebuild --- is smuggled back into the claim.
That consistency is part of research quality: the thesis answers the plan it registered.

One sentence for review: on DataForge, TF-IDF beats the wizard and OpenAI embeddings overall, and semantic losses are often constraint-linked.
That is a story about when an AI matching layer adds value and when a simpler baseline is safer.
I do not need a plot where embeddings must win.

\section{Boundaries of Generalisation}
I would not claim DataForge ``proves embeddings fail everywhere''.
I would not claim TF-IDF is always best on every corpus.
I would say: on this early-career European snapshot, with typed hard constraints, sparse methods were safer for the default short list, and semantic losses often looked constraint-linked.
That sentence is narrower, and it matches the evidence.

\section{Implications for Interface Copy}
If match scores are shown to seekers, the words on the screen should match the evaluation.
``AI best match'' is marketing.
``Keyword list'', ``TF-IDF list'', ``semantic exploration'' is closer to what I measured.
Same for enrichment chips: if the JD is silent, the chip should look uncertain.

"""

text = text[:i7s] + NEW_CH7_TAIL + text[i7e:]

# Soften remaining "about half" if any
text = text.replace("about half the grade", "a large share of the thesis")

# Convert remaining plain \citep{...} to \citep[cf.][]{...} for paraphrases,
# but do NOT double-wrap already cf. cites, and skip if optional args present.
def add_cf(m: re.Match) -> str:
    inner = m.group(1)
    return r"\citep[cf.][]{" + inner + "}"


text = re.sub(r"\\citep\{([^{}]+)\}", add_cf, text)

# Fix accidental cf. inside already-cf (shouldn't happen) and fix \citep[cf.][][cf.][] 
text = text.replace(r"\citep[cf.][][cf.][]{", r"\citep[cf.][]{")

PATH.write_text(text, encoding="utf-8")
print("Patched", PATH)
print("chars", len(text))
