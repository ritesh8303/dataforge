# External sources and searches

Everything consulted outside the project's own files, with what it established.

## Registry checks (4–5 Dec 2026)
- **Crossref API** (via the Claude Science `verify_dois` / `crossref_lookup` helpers): all DOIs in `ref.bib`. Matched title, first author, year, venue, pages, and checked retraction/correction notices (none found).
- **arXiv API** (`arxiv_papers`): 2111.13576, 1301.3781, 1706.03762, 1901.04085, 2304.08085, 2104.08663, 2109.06501, 2109.09605, 2307.02157, 2411.08275, 2412.17156.

## Papers opened to check specific claims
| Source | URL | Established |
|---|---|---|
| Smucker, Allan & Carterette 2007 | https://ciir-publications.cs.umass.edu/getpdf.php?id=744 | Recommends discontinuing Wilcoxon and sign tests in IR → primary test changed (D8) |
| Järvelin & Kekäläinen 2002 | https://faculty.cc.gatech.edu/~zha/CS8803WST/dcg.pdf | Gain = raw grade, log-base-b discount → the thesis formula is the Burges et al. 2005 variant |
| Armbrust et al. 2021 (CIDR) | https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf | No Bronze/Silver/Gold terms → cited for "lakehouse" only |
| Karpukhin et al. 2020 (DPR) | https://aclanthology.org/2020.emnlp-main.550.pdf | Dot-product similarity; beats BM25 by 9–19 points top-20 on 4 of 5 datasets |
| Manning et al. 2008 | https://nlp.stanford.edu/IR-book/pdf/irbookonlinereading.pdf | Ch. 6 starts p. 109 (tf-idf p. 117, VSM p. 120); Ch. 8 Evaluation p. 151 |
| Abel et al. 2017 (record) | https://api.openalex.org/works/doi:10.1145/3109859.3109954 | Abstract only: challenge added an online evaluation; disagreement claim not confirmed |
| Garcin et al. 2014 (record) | https://api.openalex.org/works/doi:10.1145/2645710.2645745 | Offline and online accuracy differ (most-popular best offline, worst online) |
| de Ruijt & Bhulai 2021 | https://arxiv.org/abs/2111.13576 | Covers fairness and reciprocity, not legal aspects |

## Web searches (2–5 Dec 2026)
| Purpose | Query (short) | Result used |
|---|---|---|
| Zero-shot retrieval | BEIR heterogeneous benchmark | Thakur et al. 2021, arXiv 2104.08663 |
| Domain encoders | conSultantBERT Siamese SBERT person-job | Lavi et al. 2021, arXiv 2109.06501 |
| Skill extraction | SkillSpan job postings | Zhang et al. 2022, 10.18653/v1/2022.naacl-main.366 |
| LLM job recommendation | LLM job recommendation AAAI 2024 | Wu et al. 2024, Du et al. 2024, Zheng et al. 2023 |
| Hybrid fusion | Bruch fusion functions hybrid retrieval | 10.1145/3596512 |
| Job titles | JobBERT Decorte | arXiv 2109.09605 |
| Embedding providers | Claude API embeddings (docs.claude.com / platform.claude.com) | Anthropic has no embedding model; Voyage AI recommended → D5 |
| LLM as relevance judge | LLM relevance judgments replace human assessors | Upadhyay et al. 2024 (arXiv 2411.08275); Clarke & Dietz 2024 (arXiv 2412.17156) → D7 |

## Supplied by the author (5 Dec 2026)
- GDPR: https://eur-lex.europa.eu/eli/reg/2016/679/oj/eng
- EU AI Act: https://eur-lex.europa.eu/eli/reg/2024/1689/oj/eng
- Yin 2018, 6th ed., SAGE, Thousand Oaks, ISBN 978-1-5063-3616-9
- OpenAI, "New embedding models and API updates", published 25 Jan 2024, accessed 5 Dec 2026

## 10 Dec 2026 (v4 citations)
- Web search "Cohen 1968 Weighted kappa … Psychological Bulletin 70 213" → https://pubmed.ncbi.nlm.nih.gov/19673146
- Web search "Efron Tibshirani 1993 An Introduction to the Bootstrap percentile interval" → https://www.routledge.com/An-Introduction-to-the-Bootstrap/Efron-Tibshirani/p/book/9780412042317 ; table of contents https://search.mnlink.org/Record/be2cf329-bd62-4141-bf17-6ab743ddf82a/TOC ; course notes on Ch. 13 (pages 168, 175, 177) https://mason.gmu.edu/~csutton/ch13789bs.html
- Web search for DOI 10.1007/978-1-4899-4541-9: not confirmed, so the DOI was dropped.
