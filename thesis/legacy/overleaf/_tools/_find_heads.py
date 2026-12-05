import re
from pathlib import Path

t = Path("main.tex").read_text(encoding="utf-8")
for m in re.finditer(r"\\(chapter|section)\*?\{([^}]*)\}", t):
    print(f"{m.start():5d} {m.group(0)}")
