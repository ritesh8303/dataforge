# Statistics

## Locked v2 results (50 queries, 120 jobs)
| Method | nDCG@10 | P@5 | R@20 |
|---|---:|---:|---:|
| Wizard | 0.2821 | 0.2800 | 0.3472 |
| TF-IDF | 0.4963 | 0.5080 | 0.4876 |
| Semantic | 0.4028 | 0.4280 | 0.3669 |

## Tests and why
- **Primary: paired randomization (sign-flip) test**, 100,000 resamples, seed 42. Reason: Smucker, Allan & Carterette (2007) find that the randomization, bootstrap and t-tests agree, while the Wilcoxon and sign tests can mislead; they recommend not using Wilcoxon for IR.
- **Bootstrap 95% CI** on the mean difference (B = 2,000, seed 42).
- **Wilcoxon signed-rank**: secondary only, because the proposal named it.
- **Bonferroni ×3** for the three overall comparisons; **Holm** over five categories (exploratory).

## Computed values (4 Dec 2026, from `numbers/final_matching_eval_live.json`)
| Comparison | Mean diff | Randomization p | Bonferroni | Wilcoxon p (locked) |
|---|---:|---:|---:|---:|
| Semantic − wizard | +0.1207 | 0.0001 | 0.0004 | ≈ 0.0002 |
| Semantic − TF-IDF | −0.0935 | 0.0025 | 0.0076 | ≈ 0.0034 |
| Wizard − TF-IDF | −0.2143 | < 0.001 | < 0.001 | < 0.001 |

Sensitivity (42 informative queries; 8 all-zero removed): means wizard 0.3358, TF-IDF 0.5909, semantic 0.4795. Order and significance unchanged.

Per category, semantic vs TF-IDF (randomization, Holm):
| Category | Diff | Semantic wins/losses | Holm p |
|---|---:|---|---:|
| Skills | −0.015 | 3/7 | 1.000 |
| Seniority | −0.054 | 3/7 | 1.000 |
| **Language** | **−0.210** | **0/10** | **0.009** |
| Location | −0.037 | 4/5 | 1.000 |
| Visa | −0.153 | 0/3 | 1.000 |

RQ2 control: constraint patterns in 25/26 semantic losses, but also in 7/14 non-losing constraint queries.

**Caveat:** all v2 values rest on rule-generated labels (F1–F3). The v3 evaluation replaces them.

Scripts: `D:\DataForge_Thesis_for_Claude\review\supplementary_stats.py`; `evals/v3/v3_evaluate.py`.
