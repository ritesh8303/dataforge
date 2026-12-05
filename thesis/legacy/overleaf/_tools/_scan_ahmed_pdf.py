from pypdf import PdfReader

p = r"d:\dataforge\docs\thesis\templates\ue-thesis\main.pdf"
r = PdfReader(p)
t = "\n".join((x.extract_text() or "") for x in r.pages)
for kw in ["blue", "colour", "color", "link", "black", "white", "print", "hyperref"]:
    print(kw, kw.lower() in t.lower())
print("---")
print(t[:1200])
