"""Final pass: add pages to remaining single-key cites from ref.bib pages fields."""
from __future__ import annotations

import re
from pathlib import Path

TEX = Path("main.tex")
BIB = Path("ref.bib")

# Keys that should NOT get invented page notes (laws, blogs, preprints without pages).
SKIP = {
    "eu2016gdpr",
    "eu2024aiact",
    "openai2024embeddings",
    "deruijt2021jrs",
    "nogueira2019bert",
    "wang2023instructuie",
    "mikolov2013word2vec",
    "armbrust2021lakehouse",  # CIDR often unpaged
}


def bib_pages() -> dict[str, str]:
    text = BIB.read_text(encoding="utf-8")
    out: dict[str, str] = {}
    entries = re.split(r"\n(?=@)", text)
    for ent in entries:
        m = re.match(r"@\w+\{([^,]+),", ent)
        if not m:
            continue
        key = m.group(1).strip()
        pm = re.search(r"pages\s*=\s*\{([^}]+)\}", ent)
        if not pm:
            continue
        pages = pm.group(1).strip().replace("–", "--").replace("—", "--")
        pages = re.sub(r"(?<=\d)-(?=\d)", "--", pages)
        if re.fullmatch(r"\d+", pages):
            out[key] = f"p.~{pages}"
        else:
            out[key] = f"pp.~{pages}"
    return out


def main() -> None:
    pages = bib_pages()
    # manual overrides / extras
    pages.update(
        {
            "yin2018case": "ch.~2",
            "wilcoxon1945": "pp.~80--83",
            "smucker2007significance": "pp.~583--590",
        }
    )
    tex = TEX.read_text(encoding="utf-8")

    def repl(m: re.Match) -> str:
        opt1, opt2, keys = m.group(1) or "", m.group(2) or "", m.group(3)
        opts = opt1 + opt2
        if re.search(r"pp?\.~|ch\.~", opts):
            return m.group(0)
        key_list = [k.strip() for k in keys.split(",")]
        if len(key_list) != 1:
            return m.group(0)
        k = key_list[0]
        if k in SKIP or k not in pages:
            return m.group(0)
        p = pages[k]
        if opt1 and not opt2:
            return f"\\citep{opt1}[{p}]{{{k}}}"
        if not opt1 and not opt2:
            return f"\\citep[{p}]{{{k}}}"
        return m.group(0)

    new = re.sub(r"\\citep(\[[^\]]*\])?(\[[^\]]*\])?\{([^}]+)\}", repl, tex)
    TEX.write_text(new, encoding="utf-8")
    print("done; sample pages", {k: pages[k] for k in list(pages)[:8]})


if __name__ == "__main__":
    main()
