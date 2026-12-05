# RQ2 miss review (live final set)

- Queries: 50
- Semantic loses to wizard and/or TF-IDF: **33**
- Live OpenAI embeddings: True

## Plain answer (RQ2)

When semantic loses on constraint queries, a large share of cases show either constraint-failing jobs in the semantic top-10 (skills look similar) or constraint-OK relevant jobs buried below keyword/TF-IDF. Among 26 constraint-category losses, 96% show at least one of those constraint-linked patterns.

## Miss tags (on loser queries)

- `buried_constraint_ok`: 24
- `constraint_miss`: 16
- `skills_ranking_weak`: 7
- `other_relevance_miss`: 1

- Losers with skill-OK but constraint-fail in semantic top-10: **16**
- Losers with constraint-OK relevants buried (in wizard/TF-IDF top-10, not semantic): **24**

## Losers by category

- **language**: 10
- **location**: 6
- **seniority**: 7
- **skills**: 7
- **visa**: 3

## Example loser queries

- `final_language_05` (language): sem=0.000, wiz=0.042, tfidf=0.544; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=3
- `final_seniority_04` (seniority): sem=0.215, wiz=0.649, tfidf=0.683; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=5
- `final_location_03` (location): sem=0.500, wiz=0.839, tfidf=0.923; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=4
- `final_language_07` (language): sem=0.034, wiz=0.000, tfidf=0.419; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=6
- `final_location_07` (location): sem=0.000, wiz=0.000, tfidf=0.356; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=7
- `final_seniority_03` (seniority): sem=0.400, wiz=0.529, tfidf=0.701; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=6
- `final_seniority_06` (seniority): sem=0.267, wiz=0.152, tfidf=0.425; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=7
- `final_seniority_10` (seniority): sem=0.885, wiz=0.339, tfidf=0.956; tags=constraint_miss; constraint_fail_in_top10=2
- `final_seniority_08` (seniority): sem=0.778, wiz=0.553, tfidf=0.848; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=3
- `final_seniority_02` (seniority): sem=0.762, wiz=0.638, tfidf=0.810; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=2
- `final_location_02` (location): sem=0.668, wiz=0.289, tfidf=0.716; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=4
- `final_language_03` (language): sem=0.373, wiz=0.170, tfidf=0.419; tags=constraint_miss,buried_constraint_ok; constraint_fail_in_top10=4
