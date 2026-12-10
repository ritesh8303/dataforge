# Thesis process record

This folder documents **how the thesis was reviewed, corrected and re-evaluated**: what was found, where the evidence came from, which decisions were taken and why. Every number links back to a file or a verifiable source.

Thesis: *When Semantic Job Matching Helps, and When It Does Not: A Case Study on DataForge*. Author: Ritesh Rakesh Jadhav. Supervisors: Prof. Dr. Iftikhar Ahmed, Dr. Ila Chandrakar.

| File | What it records |
|---|---|
| [01_timeline.md](01_timeline.md) | Dated log of every work session and its outcome |
| [02_examiner_review.md](02_examiner_review.md) | The examiner-style review of the draft (2 Dec 2026) and every problem found |
| [03_code_audit_findings.md](03_code_audit_findings.md) | What reading the evaluation code and data revealed, with file and line evidence |
| [04_decisions_log.md](04_decisions_log.md) | Every decision: options, reason, consequence |
| [05_v3_evaluation_design.md](05_v3_evaluation_design.md) | The redesigned evaluation (v3): data, queries, methods, labelling, freeze, costs |
| [06_statistics.md](06_statistics.md) | Statistical tests used, why, and the computed values |
| [07_reference_verification.md](07_reference_verification.md) | How all references were verified and what was corrected |
| [08_guideline_compliance.md](08_guideline_compliance.md) | Audit against the university guidelines, decisions and status |
| [09_sources_and_searches.md](09_sources_and_searches.md) | Every external search and source consulted, with links |
| [10_thesis_changelog.md](10_thesis_changelog.md) | Changes made to the thesis, bibliography and paper, with backups |
| [11_open_items.md](11_open_items.md) | What remains and who owns it |
| [12_ai_assistance_log.md](12_ai_assistance_log.md) | Transparent record of AI tool use (basis for the AI declaration) |
| [13_provider_check.md](13_provider_check.md) | Check that every OpenAI-based number is real (not a silent local fallback) |
| [14_supervisor_evaluation_v4.md](14_supervisor_evaluation_v4.md) | Supervisor evaluation (6–10 Dec): grading, LLM judge, field check, analysis, re-run check, v4 thesis |

## Where the artefacts are
- **Evaluation code:** `evals/v3/` (current) and `evals/*.py` (v2, locked)
- **Evaluation data:** `evals/data/v3/` (frozen 3 Dec 2026; see `freeze_manifest.json`) and `evals/data/final/` (v2)
- **Results:** `evals/results/`
- **Thesis manuscript:** `thesis/manuscript/` (current v4 in `main.tex`; v2/v3 drafts in `manuscript/archive/`)
- **Earlier drafts and proposal:** removed from the tree on 10 Dec 2026 (in git history, commit 93f75681)
- **Review reports:** `D:\DataForge_Thesis_for_Claude\review\`
