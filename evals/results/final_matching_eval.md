# Final matching eval (Proposal 2.0)

- Queries scored: 50
- Jobs: 120
- Semantic embedder: local-tfidf (smoke; not main semantic claim)
- Labels unconfirmed: False

| Method | nDCG@10 | P@5 | Recall@20 |
|---|---:|---:|---:|
| wizard | 0.2821 | 0.2800 | 0.3472 |
| tfidf | 0.4963 | 0.5080 | 0.4876 |
| semantic | 0.1741 | 0.1720 | 0.1821 |

## Overall paired tests

- **semantic_minus_wizard**: mean=-0.108, CI=[-0.186, -0.0291], Wilcoxon p≈0.0065
- **semantic_minus_tfidf**: mean=-0.3222, CI=[-0.3963, -0.2463], Wilcoxon p≈0.0
- **wizard_minus_tfidf**: mean=-0.2143, CI=[-0.2698, -0.1615], Wilcoxon p≈0.0

## Category nDCG@10 (descriptive)

- **language**: wizard=0.2008, tfidf=0.4989, semantic=0.1106
- **location**: wizard=0.4052, tfidf=0.5251, semantic=0.2609
- **seniority**: wizard=0.4597, tfidf=0.6680, semantic=0.3073
- **skills**: wizard=0.3291, tfidf=0.6213, semantic=0.1245
- **visa**: wizard=0.0157, tfidf=0.1685, semantic=0.0673
