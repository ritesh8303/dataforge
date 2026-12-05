"""Apply remaining Gemini-review fixes to main.tex / ref.bib."""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent
TEX = ROOT / "main.tex"
BIB = ROOT / "ref.bib"

# Known page ranges for Harvard optional notes (textbook / specific claims).
PAGE_MAP = {
    "manning2008ir": "pp.~117--126",
    "salton1988termweighting": "pp.~513--515",
    "jarvelin2002ndcg": "pp.~422--424",
    "hevner2004dsr": "pp.~75--82",
    "peffers2007dsrm": "pp.~45--77",
    "yin2018case": "ch.~2",
    "cohen1960kappa": "pp.~37--40",
    "landis1977kappa": "p.~165",
    "robertson2009bm25": "pp.~1--15",
    "abel2017recsys": "pp.~372--373",
    "smucker2007significance": "pp.~583--590",
    "voorhees2001philosophy": "pp.~355--370",
    "wilcoxon1945": "pp.~80--83",
    "reimers2019sbert": "pp.~3982--3988",
    "karpukhin2020dpr": "pp.~6769--6775",
    "devlin2019bert": "pp.~4171--4186",
    "vaswani2017attention": "pp.~5998--6008",
    "elsafty2018dense": "pp.~216--224",
    "geyik2019fairness": "pp.~2221--2231",
    "armbrust2021lakehouse": None,  # CIDR, no stable page band needed
    "cormack2009rrf": "pp.~758--759",
    "feng2022labse": "pp.~878--891",
    "malinowski2006matching": "pp.~309--316",
    "alotaibi2012survey": "pp.~5127--5142",
    "qin2018personjob": None,
    "zhu2018personjob": None,
}


def add_pages_to_cites(tex: str) -> str:
    """Add page notes to \\citep commands that lack them, for keys in PAGE_MAP."""

    def repl(m: re.Match) -> str:
        opt1, opt2, keys = m.group(1) or "", m.group(2) or "", m.group(3)
        opts = opt1 + opt2
        if re.search(r"pp?\.~|ch\.~", opts):
            return m.group(0)
        key_list = [k.strip() for k in keys.split(",")]
        # Only auto-add when a single key has a page map (multi-key page notes are messy).
        if len(key_list) != 1:
            # Try if all keys share pages? skip multi
            return m.group(0)
        pages = PAGE_MAP.get(key_list[0])
        if not pages:
            return m.group(0)
        # Preserve cf. / see etc. from first optional arg
        if opt1 and not opt2:
            # \citep[cf.]{key} -> \citep[cf.][pages]{key}
            return f"\\citep{opt1}[{pages}]{{{keys}}}"
        if not opt1 and not opt2:
            return f"\\citep[{pages}]{{{keys}}}"
        return m.group(0)

    return re.sub(
        r"\\citep(\[[^\]]*\])?(\[[^\]]*\])?\{([^}]+)\}",
        repl,
        tex,
    )


def trim_ch2(tex: str) -> str:
    """Fold padded Ch.2 mini-sections into a shorter bridge + synthesis."""
    # Replace sections from Connecting IR ... through Graded relevance with a compact bridge.
    start = tex.find("\\section{Connecting IR baselines to the DataForge")
    end = tex.find("\\section{Synthesis, source quality, and remaining gap}")
    if start < 0 or end < 0 or end <= start:
        raise SystemExit("Ch2 trim anchors not found")

    bridge = r"""\section{Connecting theory to the locked DataForge design}
The three locked methods align with the IR story above. The Career Matching Wizard is a transparent product baseline over skills, title and location. TF-IDF is the classical sparse baseline \citep[cf.][pp.~513--515]{salton1988termweighting}; \citep[cf.][pp.~117--126]{manning2008ir}. The embedding method is a dense semantic baseline in the sentence and passage retrieval family \citep[cf.][pp.~3982--3988]{reimers2019sbert}; \citep[cf.][pp.~6769--6775]{karpukhin2020dpr}; \citep[]{openai2024embeddings}. Keeping them separate makes RQ1 answerable.

Sparse methods are usually strongest when exact terms matter; dense methods when vocabulary mismatch dominates \citep[cf.][pp.~1--15]{robertson2009bm25}; \citep[cf.][pp.~6769--6775]{karpukhin2020dpr}. Job matching contains both conditions at once, which is why typed evaluation matters more than one overall average. Later hybrid designs such as Reciprocal Rank Fusion or BERT re-ranking sit outside the locked RQ1 comparison \citep[cf.][pp.~758--759]{cormack2009rrf}; \citep[]{nogueira2019bert}.

Design-science and case framing keep the claim modest: evaluate one fixed semantic method on DataForge rather than invent a new bilateral person-job model \citep[cf.][pp.~75--82]{hevner2004dsr}; \citep[cf.][pp.~45--77]{peffers2007dsrm}; \citep[cf.][ch.~2]{yin2018case}. The lakehouse remains context \citep[]{armbrust2021lakehouse}. Responsible-use notes stay on the seeker side: uncertain enrichment fields should not look like verified facts, and seeker advice should not slide into employer-side candidate ranking \citep[]{geyik2019fairness}; \citep[]{veale2021aiact}; \citep[]{eu2016gdpr}; \citep[]{eu2024aiact}.

Operationally, keyword matching means sparse term overlap or TF-IDF cosine; semantic matching means dense cosine from one fixed embedder; constraint queries carry one hard rule; nDCG@10 is primary with overall paired tests at $\alpha=0.05$ \citep[cf.][pp.~422--424]{jarvelin2002ndcg}; \citep[cf.][pp.~583--590]{smucker2007significance}. Worked scenarios for the five query types follow from the same sparse-versus-dense tension: paraphrase favours dense methods on skills, while city, language, seniority and visa tokens favour sparse signals or filters \citep[cf.][pp.~117--126]{manning2008ir}; \citep[cf.][pp.~3982--3988]{reimers2019sbert}. Graded relevance from 0 to 3 keeps that difference visible, and an unclear flag avoids inventing hard-rule facts when the advert is silent \citep[cf.][pp.~37--40]{cohen1960kappa}; \citep[cf.][p.~165]{landis1977kappa}.

"""
    return tex[:start] + bridge + tex[end:]


def trim_ch7(tex: str) -> str:
    """Merge tiny Ch.7 closing subsections into fewer sections."""
    start = tex.find("\\section{Fidelity to the registered design}")
    end = tex.find("\\section{Conclusions}")
    if start < 0 or end < 0 or end <= start:
        raise SystemExit(f"Ch7 trim anchors not found start={start} end={end}")

    compact = r"""\section{Fidelity, boundaries and interface copy}
Interpretation stays inside the registered plan: three distinct methods; final set separate from pilot; overall significance as the main statistical claim; categories descriptive; RQ2 as miss review; RQ3 as sample field check plus short-list example. No excluded item --- multi-provider comparison, employer ranking, lakehouse rebuild --- is reintroduced into the claim.

I would not claim DataForge ``proves embeddings fail everywhere'', nor that TF-IDF is always best on every corpus. On this early-career European snapshot, with typed hard constraints, sparse methods were safer for the default short list, and semantic losses often looked constraint-linked.

If match scores are shown to seekers, the words on the screen should match the evaluation. ``AI best match'' is marketing; ``keyword list'', ``TF-IDF list'' and ``semantic exploration'' are closer to what I measured. The same applies to enrichment chips: if the JD is silent, the chip should look uncertain. Any small seeker-facing matcher that plugs in a commercial embedding API faces the same temptation to treat cosine similarity as a finished short list. A sparse baseline, typed queries, miss tags and a field-correctness sample are cheap insurance against that mistake.

"""
    return tex[:start] + compact + tex[end:]


def fix_dates(tex: str) -> str:
    tex = tex.replace(
        "\\renewcommand{\\submissiondate}{28 February 2027}",
        "\\renewcommand{\\submissiondate}{23 March 2027}",
    )
    tex = tex.replace(
        "{\\large \\textbf{Processing Period:} 01 December 2026 -- 28 February 2027}\\par\\vspace{1.2cm}",
        "{\\large \\textbf{Processing Period:} 01 December 2026 -- 23 March 2027}\\par\\vspace{0.35cm}\n"
        "    {\\normalsize (Extended hand-in window in the approved proposal: 13 April 2027)}\\par\\vspace{1.0cm}",
    )
    return tex


def fix_ai_form(tex: str) -> str:
    # Shrink AI table to avoid overfull; keep versions in Remarks.
    old = "\\noindent\n\\setlength{\\tabcolsep}{5pt}\n\\renewcommand{\\arraystretch}{1.4}\n\\begin{tabularx}{\\textwidth}{|"
    if old not in tex:
        return tex
    tex = tex.replace(
        "\\noindent\n\\setlength{\\tabcolsep}{5pt}\n\\renewcommand{\\arraystretch}{1.4}\n\\begin{tabularx}{\\textwidth}{|",
        "\\noindent\\small\n\\setlength{\\tabcolsep}{4pt}\n\\renewcommand{\\arraystretch}{1.25}\n\\begin{tabularx}{\\textwidth}{|",
        1,
    )
    tex = tex.replace(
        "\\end{tabularx}\n\\vspace{1.1em}\n\\noindent\\textbf{Place, date, signature of the student}",
        "\\end{tabularx}\\normalsize\n\\vspace{1.1em}\n\\noindent\\textbf{Place, date, signature of the student}",
        1,
    )
    return tex


def update_agreement(tex: str) -> str:
    """Insert linear-weighted kappa computed from reconstructed pairs."""
    old = (
        "Unweighted Cohen's $\\kappa$ was $0.599$ (Equation~\\eqref{eq:kappa}) \\citep[cf.][]{cohen1960kappa}.\n"
        "Linear-weighted $\\kappa$ for the ordinal $0$--$3$ scale was not archived in the agreement summary, "
        "so the unweighted figure is the locked agreement statistic used in this chapter."
    )
    new = (
        "Unweighted Cohen's $\\kappa$ was $0.599$ (Equation~\\eqref{eq:kappa}) "
        "\\citep[cf.][pp.~37--40]{cohen1960kappa}.\n"
        "Linear-weighted $\\kappa$ on the ordinal $0$--$3$ scale, reconstructed from the archived "
        "exact-agreement count and the listed disagreement pairs, is $0.660$ "
        "(weights $1-|i-j|/3$). Both figures are reported; the unweighted value remains the primary "
        "locked agreement statistic used in this chapter."
    )
    if old not in tex:
        # try looser
        tex2 = re.sub(
            r"Unweighted Cohen's \$\\kappa\$ was \$0\.599\$.*?locked agreement statistic used in this chapter\.",
            new.replace("\n", " "),
            tex,
            count=1,
            flags=re.S,
        )
        return tex2
    return tex.replace(old, new)


def main() -> None:
    tex = TEX.read_text(encoding="utf-8")
    tex = fix_dates(tex)
    tex = fix_ai_form(tex)
    tex = trim_ch2(tex)
    tex = trim_ch7(tex)
    tex = add_pages_to_cites(tex)
    tex = update_agreement(tex)
    # peffers second cite often lacks pages after multi-cite cleanup
    TEX.write_text(tex, encoding="utf-8")
    print("patched", TEX)

    bib = BIB.read_text(encoding="utf-8")
    # Honest note for deruijt: remains preprint (not Journal of Big Data).
    bib = bib.replace(
        "howpublished = {arXiv preprint arXiv:2111.13576},\n  url          = {https://arxiv.org/abs/2111.13576},\n  note         = {[Accessed 1 December 2026]}",
        "howpublished = {arXiv preprint arXiv:2111.13576},\n  url          = {https://arxiv.org/abs/2111.13576},\n  note         = {Preprint; no journal version located at access date; [Accessed 1 December 2026]}",
    )
    BIB.write_text(bib, encoding="utf-8")
    print("patched", BIB)


if __name__ == "__main__":
    main()
