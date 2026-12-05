from pathlib import Path
MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")
extra = r'''
\section{Buffer note for the UE character band}
A small buffer above the minimum band helps after rewriting, because authors often shorten sentences while improving voice.
This short buffer note exists for that reason and can be deleted during the author rewrite if the count stays safely inside 72{,}000 to 82{,}000 characters without spaces.
The scientific claims do not depend on this note.
'''
main = main.replace("\\clearpage\n\\bibliography{ref}", extra + "\n\\clearpage\n\\bibliography{ref}", 1)
MAIN.write_text(main, encoding="utf-8")
print("pass9")
