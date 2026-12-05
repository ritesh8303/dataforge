from pathlib import Path
import re

text = Path(__file__).with_name("main.tex").read_text(encoding="utf-8")
checks = [
    "35117821",
    "TODO-MATRICULATION",
    "\t" + "exttt{",
    "\\texttt{",
    r"\.00025",
    r"\$0.00025",
    r"p < 0.001",
    r"p \approx 0",
    "half the grade",
    "Proposal Revised",
    "Author Motivation",
    "Fidelity to the Registered",
    "Boundaries of Generalisation",
    "Implications for Interface Copy",
    "fig_pipeline",
    "fig_ndcg_comparison",
    "fig_paired_ci_rq2",
    "fig_rq3_fields_filters",
    r"final\_location\_04",
    "gpt-4o-mini",
    "10 skills",
    "tab:relevance_rubric",
    "AI matching is free",
    "proves embeddings",
    r"citep[cf.][]",
]
for c in checks:
    print(f"{c!r}: {text.count(c)}")

print("--- Wilcoxon lines ---")
for i, l in enumerate(text.splitlines(), 1):
    if "Wilcoxon" in l and "p" in l:
        print(i, l.strip()[:140])

print("--- suspect quote/macro lines ---")
for i, l in enumerate(text.splitlines(), 1):
    if "\textt{" in l or r"\.00025" in l:
        print("broken", i, repr(l[:120]))
    if re.search(r"(?<!`)`[A-Za-z]", l):
        print("backtick", i, repr(l[:120]))

# body char count without spaces (chapters only)
m = re.search(r"\\chapter\{Introduction\}(.*)\\bibliography\{ref\}", text, re.S)
body = m.group(1) if m else text
# strip comments
plain = re.sub(r"(?m)%.*?$", "", body)
# strip latex commands roughly
plain = re.sub(r"\\[a-zA-Z]+\*?(?:\[[^\]]*\])?(?:\{[^{}]*\})?", " ", plain)
plain = re.sub(r"[{}$\\]", " ", plain)
nospace = re.sub(r"\s+", "", plain)
print("approx body chars no spaces:", len(nospace))
raw_nospace = re.sub(r"\s+", "", body)
print("raw chapter body chars no spaces (incl macros):", len(raw_nospace))
