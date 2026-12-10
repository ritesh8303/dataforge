# AI assistance log

A transparent record of which AI tools were used for what. It is the basis for the official *Declaration on AI Usage*. Final responsibility for every statement in the thesis lies with the author.

| Tool | Period | Used for | Not used for |
|---|---|---|---|
| Cursor IDE (agent) | 2026 | Product code, v2 evaluation scripts, early thesis drafting and LaTeX layout | — |
| ChatGPT (GPT-4o web) | 2026 | Occasional wording and debugging help | — |
| OpenAI API: text-embedding-3-small | Oct–Dec 2026 | The semantic ranking method under test | — |
| OpenAI API: gpt-4o-mini | Oct–Dec 2026 | RQ3 structured-field extraction (the object of study) | — |
| OpenAI API: gpt-4o | Dec 2026 (planned) | Blind relevance judge for v3 labels, validated against human grades | Replacing human validation |
| Claude (chat, with Claude Science) | 2–5 Dec 2026 | Examiner-style review; code and data audit; v3 pipeline code; statistics; reference verification; guideline audit; revision drafts; this process record | Human relevance grades or field checks (those are by the author and the second rater) |
| Claude Code | from Dec 2026 (planned) | Continuing thesis and code work, using `CLAUDE.md` | — |

## Commitments
- All relevance grades used for human validation are made by people, without AI help.
- No data, scores or references were invented. Every reference was verified at Crossref or arXiv ([07](07_reference_verification.md)).
- The author rewrites the thesis text in his own words before submission (university limits on AI-written text: 20% Kouatly, 25% Ahmed).

## 6–10 Dec 2026
Claude (Anthropic) helped build the blind grading sheet and page, the judge and analysis scripts, the field-check page, suggested cause tags, and drafted the v4 chapters as plain drafts for the author to rewrite. Cursor was used by the author on 7 Dec to produce two model grade files; these are excluded and documented. All human grades and the field-check reading are the graders' own. The LLM judge (gpt-4o-2024-08-06) is reported separately and never as a human label.
