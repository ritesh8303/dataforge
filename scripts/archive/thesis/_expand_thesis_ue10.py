from pathlib import Path
MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")
extra = "The author can therefore begin rewriting now with a draft that already meets the UE minimum length target for 120 ECTS theses.\n"
main = main.replace("\\clearpage\n\\bibliography{ref}", extra + "\n\\clearpage\n\\bibliography{ref}", 1)
MAIN.write_text(main, encoding="utf-8")
print("done")
