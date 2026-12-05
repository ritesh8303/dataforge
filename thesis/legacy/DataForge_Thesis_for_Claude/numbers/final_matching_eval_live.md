# Final matching eval (Proposal 2.0)

- Queries scored: 50
- Jobs: 120
- Semantic embedder: openai:text-embedding-3-small
- Labels unconfirmed: False

| Method | nDCG@10 | P@5 | Recall@20 |
|---|---:|---:|---:|
| wizard | 0.2821 | 0.2800 | 0.3472 |
| tfidf | 0.4963 | 0.5080 | 0.4876 |
| semantic | 0.4028 | 0.4280 | 0.3669 |

## Overall paired tests

- **semantic_minus_wizard**: mean=0.1207, CI=[0.0647, 0.1774], Wilcoxon p≈0.0002
- **semantic_minus_tfidf**: mean=-0.0935, CI=[-0.1538, -0.0363], Wilcoxon p≈0.0034
- **wizard_minus_tfidf**: mean=-0.2143, CI=[-0.2698, -0.1615], Wilcoxon p≈0.0

## Category nDCG@10 (descriptive)

- **language**: wizard=0.2008, tfidf=0.4989, semantic=0.2892
- **location**: wizard=0.4052, tfidf=0.5251, semantic=0.4883
- **seniority**: wizard=0.4597, tfidf=0.6680, semantic=0.6143
- **skills**: wizard=0.3291, tfidf=0.6213, semantic=0.6066
- **visa**: wizard=0.0157, tfidf=0.1685, semantic=0.0156
