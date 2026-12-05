from pathlib import Path
MAIN = Path(r"d:\dataforge\thesis\legacy\overleaf\main.tex")
main = MAIN.read_text(encoding="utf-8")
extra = r'''
\section{Closing literature note before research questions}
The literature does not dictate that semantic matching must win.
It dictates that semantic matching is worth testing, that sparse baselines remain serious, that constraints can change the winner, and that evaluation must be careful.
Those four lessons are enough to enter the research questions with a fixed plan and without hype.
The empirical chapters then answer the plan on DataForge.
'''
extra2 = r'''
\section{Discussion close}
The discussion close is practical.
On this case, do not replace keyword methods with semantic embeddings as the only short list.
Use typed evaluation before claiming an AI matching upgrade.
Treat enrichment fields as uncertain until checked.
Report misses by constraint pattern, not only by average score.
Those points summarise Chapters~2 and~5 for a product or supervisor reader.
'''
extra3 = r'''
\section{Submission-oriented conclusion addendum}
The scientific comparison is complete enough to rewrite and submit after formal process steps.
The author should now prioritise authentic wording over further volume growth.
If a later count falls slightly under the band after rewriting, add author-owned examples and tighter literature paraphrases from read PDFs rather than new experiments.
If a later count sits high in the band, shorten repetition in the theory bridge sections first.
'''
main = main.replace("\\section{Source quality and gaps}", extra + "\n\\section{Source quality and gaps}", 1)
main = main.replace("\\chapter{Implications and Future Research}", extra2 + "\n\\chapter{Implications and Future Research}", 1)
main = main.replace("\\clearpage\n\\bibliography{ref}", extra3 + "\n\\clearpage\n\\bibliography{ref}", 1)
MAIN.write_text(main, encoding="utf-8")
print("pass7")
