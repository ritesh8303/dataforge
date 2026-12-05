# Eval — live data only (from 24 Oct 2026)

## Done

- Live export: **11,445** jobs from Jobs API  
- Frozen snapshot: **120** jobs (`evals/data/final/jobs_snapshot.json`)  
- **Not** using old pilot `sample_jobs.json`  
- 50 new queries + suggested labels (need your check)

## You

1. Read `evals/data/final/PLAIN_ENGLISH.md`  
2. Check `label_review.csv`  
3. Say labels OK  

## Commands

```bash
python evals/export_live_jobs_snapshot.py   # re-pull live if needed
python evals/suggest_final_labels.py
python evals/run_final_matching_eval.py
python evals/run_final_matching_eval.py --live-embeddings
```
