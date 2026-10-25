# Final evaluation set (Proposal 2.0)

**Pilot (`evals/data/label_queries.json`) is CLOSED.** Do not put pilot scores in the main thesis results table.

## Files

| File | Role |
|------|------|
| `FREEZE_CHECKLIST.md` | Lock methods + job snapshot before scoring |
| `RELEVANCE_RULES.md` | Written **before** labelling (required) |
| `queries_draft.json` | ~50–60 query templates (no grades yet) |
| `labels_author.json` | *(create when you label)* your grades |
| `labels_second_rater.json` | *(create later)* ~10 queries, blind |
| `jobs_snapshot.json` | *(create on freeze day)* frozen job list |

## Order of work

1. Read and tick `FREEZE_CHECKLIST.md`
2. Agree `RELEVANCE_RULES.md` (edit if needed, then lock)
3. Review `queries_draft.json` — fix wording, keep ~10 per category
4. Freeze jobs → `jobs_snapshot.json`
5. You label → `labels_author.json`
6. Second person labels ~10 → `labels_second_rater.json`
7. Run comparison script (wizard / TF-IDF / embeddings) — next coding step
