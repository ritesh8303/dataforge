# Supervisor set (359 pairs): agreement and method scores

Run 2026-12-09T22:39:47 UTC. Graded: A 359, B 359, LLM 359, reference 359 of 359.

## Agreement (pairs graded 0-3 by both; query-bootstrap 95% CI)

| Pair | n | Quadratic kappa [CI] | Linear kappa | Exact | Within 1 |
|---|---|---|---|---|---|
| A_vs_B | 359 | 0.364 [0.2977, 0.4284] | 0.356 | 77.2% | 79.1% |
| A_vs_LLM | 359 | 0.302 [0.1912, 0.4142] | 0.232 | 54.9% | 79.4% |
| B_vs_LLM | 359 | 0.245 [0.1178, 0.3768] | 0.168 | 60.2% | 85.5% |
| REF_vs_LLM | 359 | 0.280 [0.145, 0.4224] | 0.185 | 62.4% | 90.0% |

Flagged pairs (unknown or implicit-language flag by either human, or German ad without a language line):

| Group / pair | n | Quadratic kappa [CI] | Linear kappa | Exact | Within 1 |
|---|---|---|---|---|---|
| flagged: A_vs_B | 48 | 0.723 [0.4811, 0.9573] | 0.660 | 85.4% | 91.7% |
| flagged: REF_vs_LLM | 48 | 0.505 [0.1978, 0.7947] | 0.327 | 58.3% | 91.7% |
| not_flagged: A_vs_B | 311 | 0.323 [0.2484, 0.3816] | 0.319 | 75.9% | 77.2% |
| not_flagged: REF_vs_LLM | 311 | 0.240 [0.0744, 0.3949] | 0.157 | 63.0% | 89.7% |

Confusion matrices (rows = first rater, columns = second, grades 0-3) are in supervisor_analysis.json.

A-B disagreements: 82 (disagreements_A_vs_B.csv).

## Method scores (unblinded; human and LLM labels kept apart)

### Human reference (lower of A and B)

Queries scored: 11; incomplete (skipped): 0; nothing relevant (excluded): 4

| Metric | wizard | tfidf | semantic |
|---|---|---|---|
| ndcg10 | 0.351 [0.21, 0.50] | 0.352 [0.22, 0.49] | 0.521 [0.35, 0.68] |
| p5 | 0.182 [0.05, 0.31] | 0.182 [0.11, 0.27] | 0.255 [0.13, 0.38] |
| p10 | 0.127 [0.07, 0.18] | 0.154 [0.08, 0.23] | 0.191 [0.12, 0.26] |
| mean_grade10 | 0.391 [0.23, 0.55] | 0.473 [0.26, 0.69] | 0.564 [0.35, 0.77] |

| Metric | Comparison | Mean diff [95% CI] | Randomization p (Bonferroni x3) | Wilcoxon p | W/L/T |
|---|---|---|---|---|---|
| ndcg10 | semantic-wizard | +0.170 [-0.10, +0.44] | 0.26596 (0.79787) | 0.41309 | 7/4/0 |
| ndcg10 | semantic-tfidf | +0.169 [-0.02, +0.38] | 0.16025 (0.48075) | 0.12305 | 8/3/0 |
| ndcg10 | wizard-tfidf | -0.001 [-0.16, +0.16] | 1.0 (1.0) | 1.0 | 4/3/4 |
| p5 | semantic-wizard | +0.073 [-0.11, +0.24] | 0.55626 (1.0) | 0.35938 | 6/2/3 |
| p5 | semantic-tfidf | +0.073 [-0.02, +0.16] | 0.31268 (0.93803) | 0.3125 | 4/1/6 |
| p5 | wizard-tfidf | -0.000 [-0.09, +0.11] | 1.0 (1.0) | 1.0 | 2/3/6 |
| p10 | semantic-wizard | +0.064 [-0.03, +0.15] | 0.24159 (0.72476) | 0.21094 | 6/2/3 |
| p10 | semantic-tfidf | +0.036 [-0.03, +0.11] | 0.50035 (1.0) | 0.5625 | 4/2/5 |
| p10 | wizard-tfidf | -0.027 [-0.10, +0.04] | 0.65491 (1.0) | 0.65625 | 2/4/5 |
| mean_grade10 | semantic-wizard | +0.173 [-0.08, +0.42] | 0.24159 (0.72476) | 0.25781 | 6/3/2 |
| mean_grade10 | semantic-tfidf | +0.091 [-0.08, +0.31] | 0.50035 (1.0) | 0.5625 | 4/3/4 |
| mean_grade10 | wizard-tfidf | -0.082 [-0.30, +0.11] | 0.65491 (1.0) | 0.53125 | 2/4/5 |

### LLM judge labels

Queries scored: 14; incomplete (skipped): 0; nothing relevant (excluded): 1

| Metric | wizard | tfidf | semantic |
|---|---|---|---|
| ndcg10 | 0.413 [0.28, 0.56] | 0.374 [0.29, 0.46] | 0.468 [0.35, 0.58] |
| p5 | 0.100 [0.00, 0.23] | 0.143 [0.04, 0.27] | 0.100 [0.04, 0.17] |
| p10 | 0.079 [0.03, 0.14] | 0.093 [0.03, 0.18] | 0.086 [0.04, 0.14] |
| mean_grade10 | 0.514 [0.33, 0.72] | 0.464 [0.31, 0.65] | 0.550 [0.37, 0.73] |

| Metric | Comparison | Mean diff [95% CI] | Randomization p (Bonferroni x3) | Wilcoxon p | W/L/T |
|---|---|---|---|---|---|
| ndcg10 | semantic-wizard | +0.055 [-0.13, +0.21] | 0.54094 (1.0) | 0.53006 | 7/7/0 |
| ndcg10 | semantic-tfidf | +0.095 [-0.03, +0.21] | 0.15279 (0.45837) | 0.15308 | 8/6/0 |
| ndcg10 | wizard-tfidf | +0.040 [-0.06, +0.13] | 0.42687 (1.0) | 0.45483 | 8/5/1 |
| p5 | semantic-wizard | +0.000 [-0.10, +0.09] | 1.0 (1.0) | 1.0 | 4/3/7 |
| p5 | semantic-tfidf | -0.043 [-0.16, +0.04] | 0.6864 (1.0) | 0.8125 | 2/3/9 |
| p5 | wizard-tfidf | -0.043 [-0.13, +0.03] | 0.53439 (1.0) | 0.65625 | 2/4/8 |
| p10 | semantic-wizard | +0.007 [-0.04, +0.06] | 1.0 (1.0) | 1.0 | 2/3/9 |
| p10 | semantic-tfidf | -0.007 [-0.06, +0.04] | 1.0 (1.0) | 0.8125 | 3/3/8 |
| p10 | wizard-tfidf | -0.014 [-0.06, +0.03] | 0.76689 (1.0) | 1.0 | 3/4/7 |
| mean_grade10 | semantic-wizard | +0.036 [-0.13, +0.22] | 0.78128 (1.0) | 1.0 | 6/6/2 |
| mean_grade10 | semantic-tfidf | +0.086 [-0.06, +0.22] | 0.31834 (0.95501) | 0.25 | 5/4/5 |
| mean_grade10 | wizard-tfidf | +0.050 [-0.04, +0.14] | 0.3608 (1.0) | 0.26758 | 7/3/4 |

### Sensitivity: grader A alone

Queries scored: 15; incomplete (skipped): 0; nothing relevant (excluded): 0

| Metric | wizard | tfidf | semantic |
|---|---|---|---|
| ndcg10 | 0.371 [0.27, 0.48] | 0.408 [0.26, 0.55] | 0.424 [0.31, 0.53] |
| p5 | 0.320 [0.15, 0.51] | 0.427 [0.27, 0.59] | 0.347 [0.21, 0.49] |
| p10 | 0.247 [0.15, 0.35] | 0.327 [0.19, 0.47] | 0.327 [0.21, 0.44] |
| mean_grade10 | 0.747 [0.46, 1.05] | 0.993 [0.60, 1.41] | 0.993 [0.67, 1.31] |

| Metric | Comparison | Mean diff [95% CI] | Randomization p (Bonferroni x3) | Wilcoxon p | W/L/T |
|---|---|---|---|---|---|
| ndcg10 | semantic-wizard | +0.053 [-0.10, +0.22] | 0.53771 (1.0) | 0.63867 | 8/7/0 |
| ndcg10 | semantic-tfidf | +0.016 [-0.09, +0.12] | 0.77979 (1.0) | 0.90967 | 5/7/3 |
| ndcg10 | wizard-tfidf | -0.037 [-0.17, +0.09] | 0.60952 (1.0) | 0.58301 | 5/9/1 |
| p5 | semantic-wizard | +0.027 [-0.11, +0.16] | 0.86088 (1.0) | 0.58203 | 5/5/5 |
| p5 | semantic-tfidf | -0.080 [-0.17, +0.01] | 0.18709 (0.56126) | 0.1875 | 2/6/7 |
| p5 | wizard-tfidf | -0.107 [-0.24, +0.01] | 0.19209 (0.57626) | 0.14062 | 4/7/4 |
| p10 | semantic-wizard | +0.080 [-0.01, +0.18] | 0.19436 (0.58307) | 0.16992 | 7/4/4 |
| p10 | semantic-tfidf | +0.000 [-0.07, +0.09] | 1.0 (1.0) | 0.85254 | 4/7/4 |
| p10 | wizard-tfidf | -0.080 [-0.14, -0.01] | 0.06361 (0.19083) | 0.09229 | 3/10/2 |
| mean_grade10 | semantic-wizard | +0.247 [-0.01, +0.53] | 0.14861 (0.44583) | 0.20895 | 9/5/1 |
| mean_grade10 | semantic-tfidf | -0.000 [-0.23, +0.27] | 1.0 (1.0) | 0.91797 | 4/7/4 |
| mean_grade10 | wizard-tfidf | -0.247 [-0.43, -0.04] | 0.04452 (0.13356) | 0.02996 | 4/10/1 |

### Sensitivity: grader B alone

Queries scored: 11; incomplete (skipped): 0; nothing relevant (excluded): 4

| Metric | wizard | tfidf | semantic |
|---|---|---|---|
| ndcg10 | 0.379 [0.22, 0.55] | 0.395 [0.23, 0.57] | 0.585 [0.43, 0.72] |
| p5 | 0.273 [0.14, 0.42] | 0.255 [0.16, 0.35] | 0.364 [0.24, 0.51] |
| p10 | 0.182 [0.12, 0.25] | 0.209 [0.13, 0.29] | 0.273 [0.18, 0.35] |
| mean_grade10 | 0.545 [0.35, 0.74] | 0.627 [0.38, 0.87] | 0.818 [0.55, 1.06] |

| Metric | Comparison | Mean diff [95% CI] | Randomization p (Bonferroni x3) | Wilcoxon p | W/L/T |
|---|---|---|---|---|---|
| ndcg10 | semantic-wizard | +0.205 [-0.10, +0.47] | 0.19902 (0.59705) | 0.10156 | 8/3/0 |
| ndcg10 | semantic-tfidf | +0.190 [-0.10, +0.44] | 0.22127 (0.6638) | 0.10156 | 9/2/0 |
| ndcg10 | wizard-tfidf | -0.015 [-0.18, +0.13] | 0.87216 (1.0) | 0.9375 | 5/2/4 |
| p5 | semantic-wizard | +0.091 [-0.09, +0.25] | 0.45819 (1.0) | 0.48438 | 7/3/1 |
| p5 | semantic-tfidf | +0.109 [-0.02, +0.24] | 0.21778 (0.65333) | 0.23438 | 6/1/4 |
| p5 | wizard-tfidf | +0.018 [-0.09, +0.15] | 1.0 (1.0) | 1.0 | 3/2/6 |
| p10 | semantic-wizard | +0.091 [-0.02, +0.20] | 0.20295 (0.60884) | 0.20898 | 7/3/1 |
| p10 | semantic-tfidf | +0.064 [-0.05, +0.17] | 0.35531 (1.0) | 0.37109 | 6/3/2 |
| p10 | wizard-tfidf | -0.027 [-0.12, +0.05] | 0.81378 (1.0) | 1.0 | 3/3/5 |
| mean_grade10 | semantic-wizard | +0.273 [-0.05, +0.60] | 0.20295 (0.60884) | 0.16797 | 7/3/1 |
| mean_grade10 | semantic-tfidf | +0.191 [-0.14, +0.52] | 0.35531 (1.0) | 0.37109 | 6/3/2 |
| mean_grade10 | wizard-tfidf | -0.082 [-0.35, +0.14] | 0.81378 (1.0) | 0.5625 | 3/3/5 |

## RQ2: not met vs not mentioned in each method's top 10 (human labels, constraint queries)

Rule: not_met = reference grade 0 and >=1 human blocker; not_mentioned = otherwise unknown/implicit flag by either human or script flag german_no_language_line. Queries counted: 12.

| Queries | n | Method | graded | not met | not mentioned | other |
|---|---|---|---|---|---|---|
| all | 12 | wizard | 120 | 8 | 11 | 101 |
| all | 12 | tfidf | 120 | 5 | 12 | 103 |
| all | 12 | semantic | 120 | 5 | 17 | 98 |
| semantic_loses | 2 | wizard | 20 | 2 | 1 | 17 |
| semantic_loses | 2 | tfidf | 20 | 0 | 1 | 19 |
| semantic_loses | 2 | semantic | 20 | 0 | 1 | 19 |
| semantic_does_not_lose | 6 | wizard | 60 | 3 | 6 | 51 |
| semantic_does_not_lose | 6 | tfidf | 60 | 2 | 4 | 54 |
| semantic_does_not_lose | 6 | semantic | 60 | 3 | 10 | 47 |

Choices: ungradable pairs are removed from rankings (condensed lists); the reference is ungradable if either human said so; only complete queries are scored. 15 queries, so intervals are wide.
