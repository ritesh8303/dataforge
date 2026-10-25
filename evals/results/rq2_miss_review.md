# RQ2 miss review (live final set)

- Queries: 50
- Semantic loses to wizard and/or TF-IDF: **46**
- Live OpenAI embeddings: True

## Plain answer (RQ2)

When semantic loses on constraint queries, a large share of cases show either constraint-failing jobs in the semantic top-10 (skills look similar) or constraint-OK relevant jobs buried below keyword/TF-IDF. Among 38 constraint-category losses, 97% show at least one of those constraint-linked patterns.

## Miss tags (on loser queries)

- `buried_constraint_ok`: 36
- `constraint_miss`: 20
- `skills_ranking_weak`: 8
- `other_relevance_miss`: 1

- Losers with skill-OK but constraint-fail in semantic top-10: **20**
- Losers with constraint-OK relevants buried (in wizard/TF-IDF top-10, not semantic): **36**

## Losers by category

- **language**: 10
- **location**: 10
- **seniority**: 8
- **skills**: 8
- **visa**: 10

## Example loser queries

- `final_location_04` (location): sem=0.000, wiz=1.000, tfidf=1.000; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=10
- `final_location_07` (location): sem=0.000, wiz=0.431, tfidf=1.000; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=9
- `final_location_03` (location): sem=0.000, wiz=0.995, tfidf=0.976; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=9
- `final_seniority_06` (seniority): sem=0.385, wiz=0.437, tfidf=1.000; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=3
- `final_seniority_04` (seniority): sem=0.311, wiz=0.752, tfidf=0.815; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=7
- `final_language_07` (language): sem=0.468, wiz=0.535, tfidf=0.930; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=3
- `final_location_05` (location): sem=0.428, wiz=0.247, tfidf=0.854; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=5
- `final_location_02` (location): sem=0.488, wiz=0.855, tfidf=0.890; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=5
- `final_location_10` (location): sem=0.496, wiz=0.960, tfidf=0.894; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=5
- `final_seniority_03` (seniority): sem=0.592, wiz=1.000, tfidf=0.890; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=3
- `final_location_06` (location): sem=0.431, wiz=0.915, tfidf=0.698; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=4
- `final_location_09` (location): sem=0.672, wiz=0.848, tfidf=0.826; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=2
