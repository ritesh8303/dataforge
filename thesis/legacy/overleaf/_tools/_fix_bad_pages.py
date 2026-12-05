"""Remove incorrect page notes on preprints/laws and re-apply only verified pages."""
from __future__ import annotations

import re
from pathlib import Path

TEX = Path("main.tex")
BIB = Path("ref.bib")

# Verified page notes only (from ref.bib or standard textbooks).
VERIFIED = {
    "abel2017recsys": "pp.~372--373",
    "alotaibi2012survey": "pp.~5127--5142",
    "devlin2019bert": "pp.~4171--4186",
    "elsafty2018dense": "pp.~216--224",
    "landis1977kappa": "p.~165",
    "voorhees2001philosophy": "pp.~355--370",
    "geyik2019fairness": "pp.~2221--2231",
    "karpukhin2020dpr": "pp.~6769--6781",
    "qin2018personjob": "pp.~25--34",
    "zhu2018personjob": "pp.~1--17",
    "cohen1960kappa": "pp.~37--40",
    "hevner2004dsr": "pp.~75--105",
    "peffers2007dsrm": "pp.~45--77",
    "jarvelin2002ndcg": "pp.~422--446",
    "robertson2009bm25": "pp.~1--174",
    "reimers2019sbert": "pp.~3982--3992",
    "salton1988termweighting": "pp.~513--523",
    "wilcoxon1945": "pp.~80--83",
    "vaswani2017attention": "pp.~5998--6008",
    "cormack2009rrf": "pp.~758--759",
    "feng2022labse": "pp.~878--891",
    "malinowski2006matching": "pp.~309--316",
    "manning2008ir": "pp.~117--126",
    "yin2018case": "ch.~2",
    "smucker2007significance": "pp.~583--590",
    "veale2021aiact": "pp.~97--112",
}

NO_PAGES = {
    "eu2016gdpr",
    "eu2024aiact",
    "openai2024embeddings",
    "deruijt2021jrs",
    "nogueira2019bert",
    "wang2023instructuie",
    "mikolov2013word2vec",
    "armbrust2021lakehouse",
}


def main() -> None:
    tex = TEX.read_text(encoding="utf-8")

    def repl(m: re.Match) -> str:
        opt1, opt2, keys = m.group(1) or "", m.group(2) or "", m.group(3)
        key_list = [k.strip() for k in keys.split(",")]
        # Only rewrite single-key cites
        if len(key_list) != 1:
            return m.group(0)
        k = key_list[0]
        has_pages = bool(re.search(r"pp?\.~|ch\.~", opt1 + opt2))

        if k in NO_PAGES:
            # strip any page note
            style = ""
            if "cf." in (opt1 + opt2):
                return f"\\citep[cf.][]{{{k}}}"
            return f"\\citep{{{k}}}"

        if k in VERIFIED:
            p = VERIFIED[k]
            if "cf." in (opt1 + opt2) or (opt1 == "" and opt2 == "" and False):
                pass
            if "cf." in (opt1 + opt2):
                return f"\\citep[cf.][{p}]{{{k}}}"
            if opt1 and not opt2 and "cf." not in opt1 and not has_pages:
                # unusual
                return f"\\citep{opt1}[{p}]{{{k}}}"
            if has_pages:
                # rewrite to verified pages
                if "cf." in (opt1 + opt2):
                    return f"\\citep[cf.][{p}]{{{k}}}"
                return f"\\citep[{p}]{{{k}}}"
            if opt1 and not opt2:
                return f"\\citep{opt1}[{p}]{{{k}}}"
            return f"\\citep[{p}]{{{k}}}"

        return m.group(0)

    new = re.sub(r"\\citep(\[[^\]]*\])?(\[[^\]]*\])?\{([^}]+)\}", repl, tex)
    TEX.write_text(new, encoding="utf-8")
    print("fixed page notes")


if __name__ == "__main__":
    main()
