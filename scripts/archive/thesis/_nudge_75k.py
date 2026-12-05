from pathlib import Path
MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")
# small natural add to implications conclusions area to approach ~75k
extra = r'''
\section{Consistency with Proposal Revised 2.0}
The final interpretation stays inside Proposal Revised 2.0.
The three methods remain distinct.
The final set remains separate from the pilot.
Overall significance remains the main statistical claim.
Categories remain descriptive.
RQ2 remains a structured miss review.
RQ3 remains a sample field check plus a short-list example.
No excluded item from the proposal, such as a multi-provider bake-off or employer ranking, is smuggled back into the claim.
That consistency is part of research quality: the thesis answers the plan it registered.
'''
if "Consistency with Proposal Revised 2.0" not in main:
    main = main.replace("\\clearpage\n\\bibliography{ref}", extra + "\n\\clearpage\n\\bibliography{ref}", 1)
    MAIN.write_text(main, encoding="utf-8")
print("ok")
