# Final matching eval (Proposal 2.0)

- Queries scored: 50
- Jobs: 120
- Semantic embedder: openai:text-embedding-3-small
- Labels unconfirmed: False

| Method | nDCG@10 | P@5 | Recall@20 |
|---|---:|---:|---:|
| wizard | 0.6318 | 0.5880 | 0.5738 |
| tfidf | 0.7758 | 0.7040 | 0.7537 |
| semantic | 0.4784 | 0.4640 | 0.4958 |

## Overall paired tests

- **semantic_minus_wizard**: mean=-0.1534, CI=[-0.2425, -0.0634], Wilcoxon p≈0.0037
- **semantic_minus_tfidf**: mean=-0.2974, CI=[-0.3752, -0.218], Wilcoxon p≈0.0
- **wizard_minus_tfidf**: mean=-0.144, CI=[-0.234, -0.0637], Wilcoxon p≈0.0068

## Category nDCG@10 (descriptive)

- **language**: wizard=0.6183, tfidf=0.8420, semantic=0.5834
- **location**: wizard=0.7731, tfidf=0.8189, semantic=0.3215
- **seniority**: wizard=0.6532, tfidf=0.7511, semantic=0.5977
- **skills**: wizard=0.8345, tfidf=0.7942, semantic=0.6234
- **visa**: wizard=0.2799, tfidf=0.6729, semantic=0.2662
