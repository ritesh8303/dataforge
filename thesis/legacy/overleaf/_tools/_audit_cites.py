import re
from collections import Counter
from pathlib import Path

tex = Path("main.tex").read_text(encoding="utf-8")
pat = re.compile(r"\\citep(\[[^\]]*\])?(\[[^\]]*\])?\{([^}]+)\}")
cites = pat.findall(tex)
yes, no = [], []
for a, b, k in cites:
    o = (a or "") + (b or "")
    if re.search(r"pp?\.~|ch\.~", o):
        yes.append((o, k))
    else:
        no.append((o, k))
print("total", len(cites), "with_pages", len(yes), "without", len(no))
c = Counter()
for _, k in no:
    for kk in k.split(","):
        c[kk.strip()] += 1
for k, n in c.most_common():
    print(f"{n}\t{k}")
