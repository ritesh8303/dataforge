# Guideline audit, DataForge thesis (4 Dec 2026). Nothing changed yet

Sources checked:
- Handreichung (UE / BiTS)
- Kouatly Lecture 01 (colloquium)
- Kouatly Lecture 02 (good thesis)
- Thesis_Structure.txt
- control/RULES.md and control/STYLE.md (Prof. Ahmed's rules)
- the approved proposal

Measured on the current compiled PDF (79 pages).

## A. Hard requirements currently NOT met
| # | Requirement (source) | Current state |
|---|---|---|
| A1 | Length 72,000–82,000 characters without spaces (Lecture 02, RULES) | **82,549**, about 550 over. The v3 rewrite will change it anyway |
| A2 | Online sources: full link + access date; DOI preferred (Handreichung 3.4.6.2, Lecture 02 p.33) | No access dates. The bibliography style prints `url` but not `doi`, so no DOI appears in the PDF |
| A3 | Content overview page when the TOC is longer than 3 pages (Handreichung 2.2) | TOC is 4 pages; no content overview |
| A4 | Every figure/table referred to in the text (Handreichung 5.4, Lecture 02 p.34) | Never referenced: Fig. RQ3 fields, Table relevance rubric, Table RQ2 tags |
| A5 | Abbreviation list complete (Handreichung 5.3) | Missing: IR (used 12×), BERT, BEIR. Listed but unused: CRM, RCT, UI |
| A6 | A 2.1 needs a 2.2 (DIN 1421 rule, Handreichung 2.2, Lecture 02 p.22) | Section "Significance tests" has only one subsection |
| A7 | Page numbers in references: the page cited, "f."/"ff." for longer passages (Handreichung 3.3.2) | About 20 citations give whole-article ranges (e.g. pp. 5127–5142) |
| A8 | Bibliography: up to 3 authors separated by ";", more than 3 → first author + "et al." (Handreichung 3.4.1, Lecture 02 p.32) | The agsm style lists all authors with "and" |
| A9 | Research methodology critically discussed: why this and not another, pros/cons, cited (Lecture 02 p.10) | Thin: no explicit comparison with alternatives (user study, A/B test, crowd labels, literature-only) |
| A10 | Colloquium: 10-min presentation + 10-min Q&A; attend all 3 periods: 16 Dec, 6 Jan, 13 Jan (Lecture 01) | **No slides exist.** The first period is in 12 days |
| A11 | AI share: "Do not use AI in writing"; fail above 20% (Kouatly) / 25% (Ahmed) | Text is AI-drafted; it must be rewritten by you |
| A12 | AI declaration must be true | "Marked the passages" is ticked but nothing is marked; tool use is understated |

## B. Conflicts between the supervisor template and the guidelines (Prof. Ahmed decides)
| # | Topic | Template (uethesis.cls) | Handreichung / Lecture 02 |
|---|---|---|---|
| B1 | Margins | 3 / 3 / 2.5 / 2.5 cm | left 2, right 4, top 2.5, bottom 3 cm |
| B2 | Font | Computer Modern (renders as bitmap Type 3 locally) | Arial, Times New Roman or Cambria, 12 pt |
| B3 | Paragraph | 1.25 spacing, default indent, no space between paragraphs | justified, 6 pt spacing, 1 cm indent |
| B4 | Table captions | above the table | "right underneath each figure/table" |
| B5 | Link colour | blue links and citations | standard font colour black |
| B6 | Front-matter order | AI declaration, abstract, TOC, indices | Lecture 02: cover, (content overview), statutory declaration, TOC, indices, abstract |
| B7 | Declaration | Handreichung affidavit text, last page, "Potsdam" | Lecture 02 gives a different "Statutory Declaration" text, after the cover, "Berlin, Place, Date" |
| B8 | Chapter weights | Thesis_Structure: literature 50% | Lecture 02: introduction 2%, literature 15%, discussion 15%, conclusion 5%. Current: literature 44%, method 20%, results 13%, discussion 9%, implications 5% |
| B9 | Citation layout | (cf. Author Year, pp. x–y) | Handreichung example: "Cf. Author 2009: 253". Consistency is what counts |
| B10 | Appendices | A, B, C | Roman numerals advisable |
| B11 | IEEE paper | Ahmed: core requirement | Kouatly: optional, 4–8 pages (length not yet checked; needs an Overleaf compile) |
| B12 | Labelling method | proposal: author labels + second rater | v3: gpt-4o judge + 350 human-graded validation pairs, needs his OK |
| B13 | Evaluation dates | official period from 1 Nov 2026 | v2 run 24–31 Oct; v3 runs in Dec (inside the period) |

## C. Already compliant
- Harvard name-date citations with "cf." for paraphrases
- one alphabetical reference list; only cited works are listed
- DIN 1421 numbering, maximum 3 levels, TOC with dotted page numbers
- cover sheet: logo, title, type, supervisors with degrees, matriculation, programme, processing period
- lists of tables and figures (more than 3 of each)
- equations numbered and punctuated, "where" lowercase
- sources-quality hierarchy discussed
- Overleaf + Ahmed template
- hyphenation on

## D. Links I could not verify (please supply)
1. GDPR, Regulation (EU) 2016/679: official EUR-Lex link
2. EU AI Act, Regulation (EU) 2024/1689: official EUR-Lex link
3. Yin (2018), Case Study Research and Applications, 6th ed.: ISBN, place, chapter/pages you use
4. OpenAI (2024), "New embedding models and API updates": confirm the page opens (and the date you accessed it)

## E. Phased rollout (nothing applied until you approve each phase)
- **Phase 0, decisions (this week).** Email Prof. Ahmed about B1–B13, and send me the four links (D).
- **Phase 1, colloquium slides (by 14 Dec).** A 10-minute deck plus Q&A preparation for 16 Dec. You present.
- **Phase 2, formatting (after Phase 0 answers, about 1 day of my work).**
  - apply B1–B7 and B10 as decided
  - A3 content overview, A4 figure/table references, A5 abbreviations, A6 heading structure
  - A2 + A8 bibliography (DOI/links, access dates, ";" and "et al.")
- **Phase 3, v3 results (after your grading).**
  - rerun the evaluation
  - rewrite Chapters 4–7 and the abstract around v3
  - add the LLM-judge deviation and the A9 methodology discussion
  - bring the length back to 72–82k (A1)
- **Phase 4, sources (you, with my help).** Read the key papers and replace whole-article page ranges with the pages used (A7). Confirm the claims marked as unread.
- **Phase 5, your rewrite (January).**
  - rewrite in your own words (A11) and make the AI declaration true (A12)
  - finish the IEEE paper (4–8 pages)
  - send the full draft to Prof. Ahmed by 30 Jan (at least 2 weeks before hand-in)
- **Phase 6, submission (by 28 Feb).**
  - final character count, link check, Turnitin if available
  - print single-sided on 80 g paper, sign the declarations
  - keep backups

## Status update (5 Dec 2026)
- **Decision:** Prof. Ahmed's template governs every format conflict (B1–B10), so those stay as the template has them. A1 (length) is left for now; A11 (rewrite) is the author's, at the end.
- **Applied:**
  - A2: links for all 48 online references, DOIs as https://doi.org/..., "Available through:" wording, access dates on online-only sources; Yin with ISBN, publisher and place
  - A4: figure/table references
  - A5: abbreviations
  - A6: heading rule
  - A9: new section 4.2 "Choice of method and alternatives"
- **Length after the changes:** about 84,900 characters without spaces (limit 82,000). To fix in Phase 3.
- **Backups:** main_before_phase2.tex, ref_before_links.bib
