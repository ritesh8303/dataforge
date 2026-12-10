# Reference verification (4 Dec 2026)

**Method:** every reference was resolved at its registry with the Claude Science literature helpers. Crossref was used for DOIs, including retraction and correction notices; arXiv for preprints. Claims the thesis relies on were then compared with the papers (full text where it could be opened, otherwise the abstract; marked as such). Copy of `D:\DataForge_Thesis_for_Claude\review\REFERENCE_CHECK.md`.

Each reference was checked against its registry: Crossref for DOIs (including retraction and correction notices), and arXiv for preprints. The claims the thesis builds on were then compared with the papers.

## 1. Existence check (all 42 entries)

**All 42 entries are real works and match their bibliography entry. None is retracted, corrected or under an expression of concern** (according to Crossref's records).

| Key | Registry | Verdict |
|---|---|---|
| abel2017recsys | 10.1145/3109859.3109954 | matches (Crossref title is "RecSys Challenge 2017"; pp. 372–373) |
| alotaibi2012survey | 10.5897/ijps12.482 | matches (IJPS 7(29)) |
| armbrust2021lakehouse | CIDR 2021 (no DOI) | matches (paper read) |
| bruch2024fusion | 10.1145/3596512 | matches (TOIS 42(1), 1–35; online 2023) |
| cohen1960kappa | 10.1177/001316446002000104 | matches (20(1), 37–46) |
| cormack2009rrf | 10.1145/1571941.1572114 | matches (758–759) |
| decorte2021jobbert | arXiv 2109.09605 | matches (FEAST @ ECML-PKDD 2021) |
| deruijt2021jrs | arXiv 2111.13576 | matches (preprint) |
| devlin2019bert | 10.18653/v1/N19-1423 | matches |
| du2024lgir | 10.1609/aaai.v38i8.28678 | matches |
| elsafty2018dense | 10.18653/v1/N18-3027 | matches |
| eu2016gdpr / eu2024aiact | EUR-Lex | official texts, no DOI |
| feng2022labse | 10.18653/v1/2022.acl-long.62 | matches |
| geyik2019fairness | 10.1145/3292500.3330691 | matches |
| hevner2004dsr | 10.2307/25148625 | matches (Crossref gives pp. 75–106; the bib has 75–105) |
| jarvelin2002ndcg | 10.1145/582415.582418 | matches |
| karpukhin2020dpr | 10.18653/v1/2020.emnlp-main.550 | matches |
| lavi2021consultantbert | arXiv 2109.06501 | matches (RecSys in HR 2021, CEUR vol. 2967) |
| landis1977kappa | 10.2307/2529310 | matches (33(1), 159–174) |
| malinowski2006matching | 10.1109/HICSS.2006.266 | matches, **but the thesis cites "pp. 309–316"; the record says p. 137c** |
| manning2008ir | 10.1017/CBO9780511809071 | matches |
| mikolov2013word2vec | arXiv 1301.3781 | matches |
| nogueira2019bert | arXiv 1901.04085 | matches |
| openai2024embeddings | OpenAI blog | vendor page, no DOI |
| peffers2007dsrm | 10.2753/MIS0742-1222240302 | matches |
| qin2018personjob | 10.1145/3209978.3210025 | matches |
| reimers2019sbert | 10.18653/v1/D19-1410 | matches (Crossref pages differ from the bib's 3982–3992; the ACL Anthology lists 3982–3992, so keep them) |
| robertson2009bm25 | 10.1561/1500000019 | matches (pp. 1–174) |
| salton1988termweighting | 10.1016/0306-4573(88)90021-0 | matches |
| smucker2007significance | 10.1145/1321440.1321528 | matches (623–632) |
| thakur2021beir | arXiv 2104.08663 | matches (NeurIPS 2021 Datasets & Benchmarks) |
| vaswani2017attention | arXiv 1706.03762 / NeurIPS 2017 | matches |
| veale2021aiact | 10.9785/cri-2021-220402 | matches (CRi 22(4), 97–112). Add this DOI to the bib |
| voorhees2001philosophy | 10.1007/3-540-45691-0_34 | matches (LNCS 2406, published 2002) |
| wang2023instructuie | arXiv 2304.08085 | matches (preprint) |
| wilcoxon1945 | 10.2307/3001968 | matches |
| wu2024glrec | 10.1609/aaai.v38i8.28769 | matches |
| yin2018case | SAGE book, 6th ed. (no DOI) | book: check edition and chapter yourself |
| zhang2022skillspan | 10.18653/v1/2022.naacl-main.366 | matches |
| zheng2023girl | arXiv 2307.02157 | matches (preprint) |
| zhu2018personjob | 10.1145/3234465 | matches (TOIS-MIS 9(3), 1–17) |

## 2. Does each paper support what the thesis says? (claim check)

### Must fix
1. **Smucker et al. (2007) is cited to justify the Wilcoxon test, but the paper recommends against it.** The authors find that the Wilcoxon and sign tests give p-values that differ from the randomization, bootstrap and t-tests (which agree with each other). They recommend that IR researchers stop using the Wilcoxon and sign tests.
   - Fix: make a **paired randomization (permutation) test** the primary test, alongside the bootstrap CI. Report Wilcoxon only as a secondary check, or drop it. Cite Smucker for the randomization test.
   - Also add the randomization test to `v3_evaluate.py`.
2. **The nDCG formula is not Järvelin & Kekäläinen's.** Their gain is the raw grade (0–3) with a log-base-b discount applied from rank b. The thesis equation (gain 2^rel − 1, discount log2(i+1)) is the later variant from **Burges et al. 2005** (10.1145/1102351.1102363, ICML, pp. 89–96).
   - Fix: say "nDCG (Järvelin & Kekäläinen 2002) in the common exponential-gain form (Burges et al. 2005)" and add Burges to the bib.
3. **The Malinowski et al. page range is wrong.** The thesis cites pp. 309–316, but the HICSS'06 paper is p. 137c. Cite it without a page range.
4. **Manning et al. pages are wrong for the evaluation claims.** pp. 117–126 is Chapter 6 (tf-idf and the vector space model), which is correct for the TF-IDF claims. The claims about test collections and P@k/R@k belong to Chapter 8, *Evaluation in information retrieval*, pp. 151–175.
5. **Armbrust et al. (2021) do not use "Bronze / Silver / Gold".** The paper defines the lakehouse (warehouse features on cheap open storage) but not the medallion layers. Cite Armbrust for "lakehouse" only. Describe Bronze/Silver/Gold as DataForge's own layer naming, or cite Databricks documentation if you want a source.
6. **DPR uses the dot product, not cosine.** The thesis says bi-encoders like DPR "rank by cosine similarity". DPR defines similarity as the dot product of the two vectors. Change it to "rank by vector similarity (dot product in DPR, cosine in SBERT)".

### Should fix
7. **Abel et al. (2017) is cited 4 times for "offline and online results can disagree".** The available abstract only describes the challenge adding an online evaluation (18 teams, more than 900,000 XING users). It does not state that the two disagreed, and I could not open the full paper.
   - Either confirm the claim in the full paper, or cite **Garcin et al. 2014** (10.1145/2645710.2645745). It found a major difference between offline and online accuracy, with the most-popular recommender best offline but worst online.
   - Keep Abel only as an example of a job-recommendation challenge with both kinds of evaluation.
8. **De Ruijt & Bhulai is cited for "the ethical and legal picture changes when ranking candidates".** Their abstract covers fairness and the reciprocal nature of job recommendation, not legal aspects. Rephrase to "fairness and reciprocity", and keep Veale & Borgesius / the AI Act for the legal point.
9. **Yin 2018, ch. 2** is cited for "chain of evidence". Check the chapter: chain of evidence is usually covered in the data-collection chapter, not in case-study design.

### New references the v3 design needs (DOIs verified)
- LLM-as-judge (needed for the gpt-4o labelling + human validation sample):
  - Faggioli et al. 2023, *Perspectives on Large Language Models for Relevance Judgment*, ICTIR, 10.1145/3578337.3605136
  - Thomas et al. 2024, *Large Language Models can Accurately Predict Searcher Preferences*, SIGIR, 10.1145/3626772.3657707
  - Upadhyay et al. 2024, *A Large-Scale Study of Relevance Assessments with Large Language Models: An Initial Look*, arXiv 2411.08275
  - Clarke & Dietz 2024, *LLM-based relevance assessment still can't replace human relevance assessment*, arXiv 2412.17156
- Pooling bias (unjudged documents counted as non-relevant): Zobel 1998, SIGIR, 10.1145/290941.291014
- Offline vs online: Garcin et al. 2014 (above)
- Exponential-gain nDCG: Burges et al. 2005 (above)

### Fine as used
SBERT, BERT, Transformer, word2vec, BEIR, conSultantBERT, JobBERT, SkillSpan, Wu 2024, Du 2024, Zheng 2023, LaBSE, InstructUIE, BM25, TF-IDF (Salton), RRF, fusion (Bruch), BERT re-ranking, Qin, Zhu, Elsafty, Geyik, Cohen, Landis & Koch (p. 165 bands), Wilcoxon 1945 (as the origin of the test), Hevner, Peffers, Voorhees, GDPR, AI Act, Veale & Borgesius, OpenAI note.

### Coverage
The claim checks used a fetch tool's account of each paper's full text (Smucker, Järvelin & Kekäläinen, DPR, Armbrust) or only the abstract (Abel, de Ruijt, Garcin). Check exact wording against the papers before quoting. The "fine as used" group was checked against registry records and abstracts, not read in full.


## Status (4 Dec 2026)
All fixes 1–8 have been applied to final_submission/main.tex, ref.bib and paper/ieee_paper.tex. The randomization test is now primary in the thesis and in v3_evaluate.py. The 7 new references were added. Backups: *_before_refcheck.*

## Addendum (10 Dec 2026, v4)
- v4 cites 51 keys: the 49 above (incl. the 7 added 4 Dec) plus two new ones.
- cohen1968weighted: checked on PubMed 19673146 (Psychol Bull 70(4):213–220, doi 10.1037/h0026256); title corrected ("agreement *with* provision"). Full text only via APA PsycNET; exact page of the formula still to be confirmed by the author.
- efron1993bootstrap: Routledge ISBN 978-0-412-04231-7; Ch. 13 "Confidence intervals based on bootstrap percentiles", pp. 168–177 (from the book's table of contents and course notes citing those pages). Not read in full; the author is to check.
- Crossref could not be reached from this session on 10 Dec, so the 49 earlier entries were not re-resolved; they are unchanged since the 4 Dec check (same keys and fields).
- Open: hevner2004dsr pages 75–105 vs Crossref 75–106; yin2018case edition/chapter.
