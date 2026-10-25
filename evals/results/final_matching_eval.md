# Final matching eval (Proposal 2.0)

- Queries scored: 50
- Jobs: 120
- Semantic embedder: local-tfidf (smoke; not main semantic claim)
- Labels unconfirmed: False

| Method | nDCG@10 | P@5 | Recall@20 |
|---|---:|---:|---:|
| wizard | 0.6318 | 0.5880 | 0.5738 |
| tfidf | 0.7758 | 0.7040 | 0.7537 |
| semantic | 0.2148 | 0.2240 | 0.2326 |

## Overall paired tests

- **semantic_minus_wizard**: mean=-0.417, CI=[-0.5082, -0.3213], Wilcoxon p≈0.0
- **semantic_minus_tfidf**: mean=-0.5611, CI=[-0.6351, -0.4852], Wilcoxon p≈0.0
- **wizard_minus_tfidf**: mean=-0.144, CI=[-0.234, -0.0637], Wilcoxon p≈0.0068

## Category nDCG@10 (descriptive)

- **language**: wizard=0.6183, tfidf=0.8420, semantic=0.1655
- **location**: wizard=0.7731, tfidf=0.8189, semantic=0.1364
- **seniority**: wizard=0.6532, tfidf=0.7511, semantic=0.3899
- **skills**: wizard=0.8345, tfidf=0.7942, semantic=0.2965
- **visa**: wizard=0.2799, tfidf=0.6729, semantic=0.0855
