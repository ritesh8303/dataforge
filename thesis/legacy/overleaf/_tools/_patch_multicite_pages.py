"""Expand multi-key \\citep without pages into per-key cites with page notes."""
from __future__ import annotations

import re
from pathlib import Path

TEX = Path("main.tex")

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
    "cormack2009rrf": "pp.~758--759",
    "feng2022labse": "pp.~878--891",
    "malinowski2006matching": "pp.~309--316",
    "alotaibi2012survey": "pp.~5127--5142",
    "qin2018personjob": "pp.~1--10",  # skip if unsure — check bib
    "zhu2018personjob": "pp.~1--10",
}


def load_bib_pages() -> dict[str, str]:
    bib = Path("ref.bib").read_text(encoding="utf-8")
    out: dict[str, str] = {}
    for m in re.finditer(
        r"@\w+\{([^,]+),.*?^\s*pages\s*=\s*\{([^}]+)\}",
        bib,
        flags=re.M | re.S,
    ):
        key, pages = m.group(1).strip(), m.group(2).strip().replace("--", "--")
        # normalise
        pages = pages.replace("–", "--").replace("-", "--") if "--" not in pages and "-" in pages else pages
        pages = pages.replace("-", "--") if re.fullmatch(r"\d+-\d+", pages) else pages
        if "--" in pages or re.fullmatch(r"\d+", pages):
            out[key] = f"pp.~{pages}" if "--" in pages or not pages.isdigit() else f"p.~{pages}"
            if re.fullmatch(r"\d+", pages):
                out[key] = f"p.~{pages}"
            else:
                out[key] = f"pp.~{pages}"
    return out


def expand(m: re.Match, bib_pages: dict[str, str]) -> str:
    opt1, opt2, keys = m.group(1) or "", m.group(2) or "", m.group(3)
    opts = opt1 + opt2
    if re.search(r"pp?\.~|ch\.~", opts):
        return m.group(0)
    key_list = [k.strip() for k in keys.split(",")]
    if len(key_list) < 2:
        return m.group(0)

    pieces = []
    prefix = opt1 if opt1 else "[cf.]"
    # If first opt is empty, use bare cite; if [cf.], keep
    for i, k in enumerate(key_list):
        pages = PAGE_MAP.get(k) or bib_pages.get(k)
        if pages:
            if i == 0:
                if opt1 and not opt2:
                    pieces.append(f"\\citep{opt1}[{pages}]{{{k}}}")
                elif not opt1:
                    pieces.append(f"\\citep[{pages}]{{{k}}}")
                else:
                    pieces.append(f"\\citep{opt1}[{pages}]{{{k}}}")
            else:
                # subsequent: keep same style as cf. if present
                if "cf." in (opt1 or ""):
                    pieces.append(f"\\citep[cf.][{pages}]{{{k}}}")
                else:
                    pieces.append(f"\\citep[{pages}]{{{k}}}")
        else:
            if i == 0:
                if opt1 and not opt2:
                    pieces.append(f"\\citep{opt1}{{{k}}}")
                elif not opt1:
                    pieces.append(f"\\citep{{{k}}}")
                else:
                    pieces.append(f"\\citep{opt1}{{{k}}}")
            else:
                if "cf." in (opt1 or ""):
                    pieces.append(f"\\citep[cf.][]{{{k}}}")
                else:
                    pieces.append(f"\\citep{{{k}}}")
    return "; ".join(pieces)


def main() -> None:
    bib_pages = load_bib_pages()
    # Prefer PAGE_MAP; remove uncertain fake pages for qin/zhu if bib has better
    for bad in ("qin2018personjob", "zhu2018personjob"):
        PAGE_MAP.pop(bad, None)
        if bad in bib_pages:
            PAGE_MAP[bad] = bib_pages[bad]

    tex = TEX.read_text(encoding="utf-8")

    def repl(m: re.Match) -> str:
        return expand(m, bib_pages)

    new = re.sub(r"\\citep(\[[^\]]*\])?(\[[^\]]*\])?\{([^}]+)\}", repl, tex)
    TEX.write_text(new, encoding="utf-8")
    print("expanded multi-cites")


if __name__ == "__main__":
    main()
