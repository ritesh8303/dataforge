# Decision: Grader B's file is accepted as it is (made BEFORE unblinding)

Recorded: 2026-12-09T22:33:27Z (UTC). Method scores had not been computed for, or shown to, the author at this time.

- Decision by the author (Ritesh), 9 Dec 2026 22:33 UTC: "no regrade". Grader B's export is used unchanged.
- Grader A file: grades_A_ritesh_2026-12-09.csv, sha256 9e8772b62395ca624c03f4f3f6f44416f53cc6b4224b58045a550fa825c9c771
- Grader B file: grades_B_2026-12-09.csv, sha256 300ccb3d6db67e5707745a7078c79e276220fb3e068df65d89ca2c68a4c2858b
- Known before the decision (agreement only, no method results): A vs B quadratic weighted kappa 0.36 (95% query-bootstrap CI 0.30 to 0.43), exact agreement 77%, 82 disagreements.

## Limitations to report about Grader B
- All 359 pairs graded in 29 minutes (22:01 to 22:30 UTC, 9 Dec 2026), median 2.8 s per pair, against ads of about 5,800 characters on average; the criteria planned 1 to 2 minutes per pair.
- Only grades 0 and 3 were used (310 and 49); no blocker, unknown flag, implicit-language flag or reason was entered, although the criteria require a reason for every 1, 2 and blocker 0.
- Grader A also used the scale almost binarily (258 x 0, 90 x 3, 7 x 1, 4 x 2).
- Consequence: the human reference (lower of A and B) is strongly pulled towards 0 by B; results are also reported on A alone and on B alone as sensitivity checks.
