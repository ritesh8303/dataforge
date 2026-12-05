from pathlib import Path
import re
main = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex").read_text(encoding="utf-8")
lines = []
for line in main.splitlines():
    if line.strip().startswith("%"):
        continue
    if "%" in line:
        line = re.split(r"(?<!\\)%", line, maxsplit=1)[0]
    lines.append(line)
body = "\n".join(lines)
chapters = [
    "Introduction",
    "Theoretical Background",
    "Research Questions",
    "Methodology",
    "Results",
    "Discussion",
    "Implications and Future Research",
]
idxs = []
for c in chapters:
    needle = "\\chapter{" + c + "}"
    pos = body.find(needle)
    idxs.append((c, pos))
idxs.append(("END", body.find("\\bibliography")))
total = 0
rows = []
for i, (name, start) in enumerate(idxs[:-1]):
    end = idxs[i + 1][1]
    chunk = body[start:end]
    n = len("".join(chunk.split()))
    w = len(chunk.split())
    total += n
    rows.append((name, n, w))
for name, n, w in rows:
    print(f"{name}\t{n}\t{w}")
print(f"TOTAL\t{total}")
print(f"vs_min_pct\t{round(100 * total / 72000, 1)}")
print(f"need_min\t{max(0, 72000 - total)}")
print(f"need_mid\t{max(0, 77000 - total)}")
th = next(n for name, n, w in rows if name == "Theoretical Background")
print(f"theory_chars\t{th}")
print(f"theory_pct_of_draft\t{round(100 * th / total, 1)}")
print(f"theory_pct_of_target_mid\t{round(100 * th / 77000, 1)}")
