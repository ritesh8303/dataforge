from pathlib import Path

tex = Path("main.tex").read_text(encoding="utf-8")

repls = [
    (
        "Second-rater agreement uses Cohen's $\\kappa$ \\citep[cf.][]{cohen1960kappa}.",
        "Second-rater agreement uses Cohen's $\\kappa$ \\citep[cf.][pp.~37--40]{cohen1960kappa}.",
    ),
    (
        "I report exact agreement and Cohen's $\\kappa$ \\citep[cf.][]{cohen1960kappa}.",
        "I report exact agreement, unweighted Cohen's $\\kappa$, and linear-weighted $\\kappa$ \\citep[cf.][pp.~37--40]{cohen1960kappa}.",
    ),
    (
        "Second-rater agreement under Protocol DF-SR-2026-10 v2.2 is reported as a labelling check: exact agreement 77.5\\% and unweighted Cohen's $\\kappa\\approx0.60$ versus the author's same-pack grades on 40 items",
        "Second-rater agreement under Protocol DF-SR-2026-10 v2.2 is reported as a labelling check: exact agreement 77.5\\%, unweighted $\\kappa=0.599$, and linear-weighted $\\kappa=0.660$ versus the author's same-pack grades on 40 items",
    ),
]

# Insert weighted-kappa sentence after eq:kappa if missing
needle = (
    "\\label{eq:kappa}\n"
    "\\kappa=\\frac{p_o-p_e}{1-p_e}.\n"
    "\\end{equation}\n"
)
insert = (
    "\\label{eq:kappa}\n"
    "\\kappa=\\frac{p_o-p_e}{1-p_e}.\n"
    "\\end{equation}\n"
    "On the ordinal $0$--$3$ grades I also report linear-weighted $\\kappa$ with weights $w_{ij}=1-|i-j|/3$.\n"
)
if "linear-weighted $\\kappa$ with weights" not in tex and needle in tex:
    tex = tex.replace(needle, insert, 1)

for a, b in repls:
    if a in tex:
        tex = tex.replace(a, b)
        print("replaced:", a[:60])
    else:
        print("MISSING:", a[:80])

Path("main.tex").write_text(tex, encoding="utf-8")

ieee = Path(r"d:\dataforge\docs\thesis\paper\ieee_paper.tex")
it = ieee.read_text(encoding="utf-8")
it2 = it.replace("human reading rules", "deterministic DE/EN text-check rules")
it2 = it2.replace("against human reading", "against deterministic DE/EN text-check rules")
ieee.write_text(it2, encoding="utf-8")
print("ieee updated", it != it2)
