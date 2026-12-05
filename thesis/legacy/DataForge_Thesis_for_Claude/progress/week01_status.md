# Week 1 status — DataForge thesis (Proposal 2.0)

**Student:** Ritesh Rakesh Jadhav  
**Supervisors:** Prof. Dr. Iftikhar Ahmed · Chandrakar  
**Working period (official):** 1 Nov 2026 → 7 Mar 2027  
**Matriculation ends:** 28 Feb 2027 → **practical hand-in ≤ 28 Feb 2027**  
**Internal target:** complete full draft **from our side by 30 Jan 2027**, then supervisor review  
**Status date:** 28 Oct 2026 (pre-start / Week 1 kickoff)

---

## Goal this cycle

Finish a review-ready thesis PDF by **30 January 2027**, leave February for supervisor feedback and formal submission before matriculation ends.

## Achieved (empirical work — largely complete before official start)

| Proposal 2.0 item | Status |
|-------------------|--------|
| New final labelled set (live jobs only) | Done — 50 queries, 120 full JDs |
| Compare keyword wizard · TF-IDF · semantic embeddings | Done — OpenAI `text-embedding-3-small` |
| Main scores (nDCG@10) | wizard 0.632 · TF-IDF **0.776** · semantic 0.478 |
| Overall significance (paired bootstrap + Wilcoxon) | Done |
| RQ2 miss review (when semantic loses) | Done — constraint-linked pattern on most constraint losses |
| RQ3 field check + filter short-list example | Done — ~76% field accuracy vs human reading |
| Independent second rater (~10 query pack / 40 judgments) | Done — agreement κ ≈ 0.50–0.60 vs primary same-pack grades |
| Coding rule for silent visa / remote / hybrid in JDs | Documented (instrument v2.2) |
| Thesis registration approved | Done |

Artifacts: `evals/results/final_matching_eval_live.md`, `rq2_miss_review.md`, `rq3_field_check.md`, `second_rater_agreement_*.json`.

## Pending (writing + process — now the critical path)

1. Literature review (large share of grade) — draft in own words  
2. Full thesis chapters in Overleaf (methods, results, discussion, implications, conclusion)  
3. Figures/tables from eval into thesis  
4. Short research paper draft (same RQs)  
5. Weekly Thursday updates to Prof. Ahmed  
6. Declarations (authorship + AI) · hardcover plan · send review PDF by **30 Jan 2027**

## Plan to 30 Jan 2027 (compressed)

| Block | When | Focus |
|-------|------|--------|
| W1–W2 | 1–14 Nov | Methods chapter skeleton + lit outline; freeze claim line (pilot vs final) |
| W3–W6 | mid Nov – mid Dec | Literature chapters drafted; results tables/figures in LaTeX |
| W7–W9 | mid Dec – early Jan | Results + discussion + RQ2/RQ3 write-up |
| W10–W12 | Jan | Implications, conclusion, polish; PDF to supervisors **by 30 Jan** |
| Feb | Feb | Address review feedback; formal digital + hardcover submit ≤ **28 Feb** |

## Week 1 focus (1–7 Nov 2026)

- Confirm Jan 30 review target with supervisors  
- Methods chapter: dataset, three methods kept distinct, labelling + second-rater protocol  
- Literature outline (job matching, IR metrics, constraints, embeddings)  
- Insert main nDCG table + category table into Overleaf  

## Risks

- Writing volume (literature) is the bottleneck, not more experiments  
- Silent visa/remote in JDs affects second-rater agreement — already documented as limitation  
- Hard deadline is matriculation **28 Feb**, not the office date 7 Mar  

## Ask to supervisors (if needed)

- Confirm review window starting ~30 Jan is acceptable  
- Confirm number of hardcover copies required  
