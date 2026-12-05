from pathlib import Path
import re

text = Path(__file__).with_name("main.tex").read_text(encoding="utf-8")
parts = re.split(r"\\chapter\{", text)
print("n", len(parts) - 1)
for p in parts[1:]:
    title = p.split("}", 1)[0]
    body = p.split("}", 1)[1]
    # stop at bibliography for last
    if r"\bibliography" in body:
        body = body.split(r"\bibliography", 1)[0]
    plain = re.sub(r"(?m)%.*?$", "", body)
    nos = re.sub(r"\s+", "", plain)
    print(f"{title}: raw_nospace={len(nos)}")

m = re.search(r"\\chapter\{Introduction\}(.*)\\bibliography\{ref\}", text, re.S)
body = m.group(1) if m else ""
plain = re.sub(r"(?m)%.*?$", "", body)
# strip latex commands for "readable text" estimate
stripped = re.sub(r"\\[a-zA-Z]+\*?(?:\[[^\]]*\])?", " ", plain)
stripped = re.sub(r"\{[^{}]*\}", " ", stripped)
stripped = re.sub(r"[{}\\]", " ", stripped)
print("TOTAL raw nospace chapters:", len(re.sub(r"\s+", "", plain)))
print("TOTAL stripped nospace approx:", len(re.sub(r"\s+", "", stripped)))
