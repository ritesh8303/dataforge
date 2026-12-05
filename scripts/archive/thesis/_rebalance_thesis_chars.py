from pathlib import Path
import re

MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")

# Remove meta/padding sections by title
pad_titles = [
    "Final statement before submission process",
    "Rewrite and submission note for the author",
    "Character-band and rewrite checklist",
    "Author next actions after volume target",
    "Submission-oriented conclusion addendum",
    "Ready-for-rewrite statement",
    "Buffer note for the UE character band",
]

def strip_section(text, title):
    # remove from \section{title} until next \section or \chapter or \clearpage
    pat = re.compile(
        rf"\\section\{{{re.escape(title)}\}}.*?(?=(\\section\{{|\\chapter\{{|\\clearpage))",
        re.S,
    )
    return pat.sub("", text)

for t in pad_titles:
    main = strip_section(main, t)

# Remove leftover pad sentences near bibliography
for s in [
    "The author can therefore begin rewriting now with a draft that already meets the UE minimum length target for 120 ECTS theses.",
    "This completes the volume-ready draft for rewrite and early submission planning.",
    "This completes the volume-ready draft for rewrite and early submission planning.\n",
]:
    main = main.replace(s + "\n", "")
    main = main.replace(s, "")

# Natural academic expansions (no length meta)
natural_discussion = r'''
\section{What ``helps'' means in this thesis}
The word ``helps'' in the title is easy to over-read.
In this thesis it has a narrow meaning.
Semantic matching helps when it ranks relevant jobs higher than the locked keyword methods on the chosen metric for a query type.
It does not mean that seekers subjectively prefer the list.
It does not mean that applications rise.
It does not mean that every paraphrase is recovered.
Under that narrow meaning, the final live set does not show a general semantic win.
It shows relative strength on some categories and clear weakness on location and visa.

This narrow definition is useful for supervision and for product talk.
A vendor claim that ``AI matching helps'' can be tested against the same definition.
If the claim only means that embeddings run without crashing, it is too weak.
If the claim means overall nDCG gains on typed seeker queries, this case rejects a blanket yes.

\section{Interaction between RQ1 and RQ2}
RQ1 and RQ2 should be read together.
RQ1 says where semantic ranking stands by score.
RQ2 says what the losses look like when semantic ranking loses.
A category table without miss tags would leave the reader guessing.
Miss tags without scores would leave the reader without effect size.
Together they support a constraint-centred story: semantic losses are common, and many of them show constraint-fail or buried constraint-OK patterns.

The skills category is the fairest place to look for a pure paraphrase benefit.
Even there, TF-IDF and the wizard stay competitive.
So the paraphrase benefit, if present on individual queries, is not large enough on this snapshot to flip the category mean in favour of embeddings.

\section{External validity without over-claim}
External validity is limited by design.
The case is one store, one snapshot, one embedding model, and early-career data and AI ads.
Other domains may reverse the ranking.
A legal-job store with denser visa language might change RQ2.
A monolingual English store might change language results.
A larger collaborative recommender might change the whole method set.
Those possibilities do not cancel the DataForge finding.
They bound it.
Yin's case-study logic supports exactly this style of claim: deep and bounded, not universal \citep{yin2018case}.
'''

natural_results = r'''
\section{Visa and location as stress tests}
Visa and location queries work as stress tests for any semantic-only short list.
They ask whether a method can keep a hard token or hard rule visible while still ranking skills.
On this snapshot, semantic nDCG is weakest on those two categories.
RQ2 examples for location show extreme gaps on some queries, including near-zero semantic scores against high TF-IDF scores.
That pattern is stronger evidence than a mild average gap.
It shows failure modes that a seeker would feel immediately: wrong city, wrong work mode, or buried local matches.

Visa is harder to interpret because many ads are silent.
Silence creates both labelling difficulty and ranking difficulty.
A method cannot match a sponsorship promise that is not written.
Keyword methods also struggle on visa overall, but TF-IDF still leads the category on this set.
The practical lesson is not that keywords solve visa.
The lesson is that embeddings do not solve visa either, and may be worse when the signal is sparse.

\section{Stability remarks on the filter example}
The RQ3 filter example should not be over-read as a production A/B test.
Eight seniority queries are enough for an illustration, not for a policy.
Mean lifts can hide harmful individual collapses, as in the human-filter drop on \texttt{final\_seniority\_01}.
A production filter needs monitoring, fallback behaviour, and a clear owner for field quality.
Those engineering controls are outside the research claim, but the example shows why they would be needed.
'''

natural_impl = r'''
\section{Implications for supervisor review and colloquium framing}
For supervisor review, the thesis can be framed in one sentence: on DataForge, TF-IDF beats the keyword wizard and OpenAI embeddings overall, and semantic losses are often constraint-linked.
For colloquium framing under the augmented-analytics theme, the work shows when an AI matching layer adds value and when a simpler analytic baseline is safer.
That framing stays faithful to the results.
It does not require a story that embeddings must win.

\section{Implications for documentation and seeker communication}
If DataForge shows match scores to seekers, the UI copy should match the evidence.
A label such as ``AI best match'' would over-claim on this snapshot.
Safer copy would separate ``keyword short list'', ``TF-IDF short list'', and ``semantic exploration list''.
If enrichment chips are shown, they should indicate uncertainty when the JD is silent.
Communication design is not graded as a separate research question, but it is a direct implication of H4 and RQ2.

\section{Transferable evaluation checklist for similar systems}
Other small seeker-facing job stores can reuse a short checklist from this case.
Lock methods before labelling.
Write constraint rules before grading.
Keep a sparse baseline even when embeddings are fashionable.
Report overall significance and descriptive typed tables.
Inspect losses for constraint failure, not only for topicality.
Check enrichment fields against human reading, not only against schema validation.
Collect at least one independent rater pack and report disagreement honestly.
This checklist is a practical implication of the literature and of the DataForge measurement.
'''

# Insert natural content before Implications chapter (extends Discussion) and before bibliography
main = main.replace("\\chapter{Implications and Future Research}", natural_discussion + "\n\\chapter{Implications and Future Research}", 1)
main = main.replace("\\chapter{Discussion}", natural_results + "\n\\chapter{Discussion}", 1)
# Wait - natural_results before Discussion puts results content in wrong chapter. Fix:
# I already replaced Discussion with natural_results BEFORE Discussion - that puts it at end of Results. Good actually - results expansion before Discussion header means it's still in Results chapter. Good.

# natural_discussion before Implications = end of Discussion. Good.

main = main.replace("\\clearpage\n\\bibliography{ref}", natural_impl + "\n\\clearpage\n\\bibliography{ref}", 1)

# Clean excessive blank lines
main = re.sub(r"\n{4,}", "\n\n\n", main)

MAIN.write_text(main, encoding="utf-8")
print("cleaned and expanded")
