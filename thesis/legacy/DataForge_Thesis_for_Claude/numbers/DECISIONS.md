# Decisions — live-only path (24 Oct 2026)

## Data

| Item | Value |
|------|--------|
| Live pull | 11,445 jobs from Jobs API |
| Snapshot | 120 jobs with **complete** JDs (ATS/HTML backfill; 15 unrecoverable EURES/Himalayas/dead links replaced) |
| Description cap | Gold soft-cap **50 000** chars; snapshot avg ~7.2k chars; second-rater shows full scrollable text |
| Queries | 50 new |
| Labels | `author_confirmed_rules_v3_live` (rule-based on live text) |
| Forbidden for main table | Old `sample_jobs.json` / pilot nDCG 0.1462 / 0.1258 / 0.1531 |

## Methods

- wizard 60/20/20  
- TF-IDF  
- semantic = OpenAI `text-embedding-3-small` when `OPENAI_API_KEY` is set  

## Second-rater instrument (DF-SR-2026-10)

- Independent rater **Vinayak Kumbhr** (v2.0 pack): exact agreement 70%, κ≈0.50 vs primary same-pack grades (`evals/results/second_rater_agreement_kumbhr_v20.json`).
- Rater feedback (26 Oct 2026): many ads omit **visa / Blue Card** and **remote / onsite / hybrid** in the JD; employers often ask only on the application form. That drove visa/location disagreements (primary treated silence as fail; second rater sometimes inferred a pass).
- Protocol **v2.2** coding rule: judge only from JD text; if sponsorship or work mode (remote/onsite/hybrid) cannot be verified → **Unclear + grade 0** on the hard constraint (do not assume).

## Current numbers file

`evals/results/final_matching_eval.md` — wizard/TF-IDF are valid on live labels; “semantic” column is **local smoke** until OpenAI key is available.
