# Status (24 Oct 2026) — LIVE OpenAI done

## Done

1. Live jobs: 11,445 pulled → **120** frozen for the test  
2. **50** new queries + rule labels  
3. Compared wizard · TF-IDF · **OpenAI text-embedding-3-small** (real credits)

## Main scores (NEW live set only)

| Method | nDCG@10 |
|--------|--------:|
| Keyword wizard | 0.632 |
| TF-IDF | **0.776** |
| OpenAI semantic | 0.478 |

Overall: TF-IDF > wizard > semantic (differences significant).  
By type (descriptive): semantic closest on skills/seniority/language; weakest on location/visa.

File: `evals/results/final_matching_eval_live.md`

## RQ2 (done)

When semantic loses (46/50 queries), constraint problems explain most cases:

- **97%** of constraint-category losses show constraint-linked misses  
- Often: jobs that **break** city/language/seniority/visa still enter semantic top-10 (skills look similar)  
- Or: good constraint-OK jobs stay **buried**, while wizard/TF-IDF keep them higher  

File: `evals/results/rq2_miss_review.md`

## RQ3 (done)

- 40 jobs: LLM fields vs human reading  
- Format often OK, but fields are not always correct (H4)  
- Filtering by correct fields then ranking can change the short list  

File: `evals/results/rq3_field_check.md`
