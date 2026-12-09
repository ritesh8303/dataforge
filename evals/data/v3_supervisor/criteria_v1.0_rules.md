## Relevance scale

Grade each pair on four ordered levels. The question behind every level is: **would this candidate reasonably apply to this job, and could they be hired for it?**

| Grade | Label | Definition | Example (candidate: junior data analyst in Berlin; SQL, Python, Power BI; English C1, German A2; unrestricted work permit for Germany) |
|---|---|---|---|
| 3 | Highly relevant | Same role and seniority. The candidate meets every must-have the ad states. No blocker. They would apply without hesitation. | Junior Data Analyst, Berlin. Requires SQL and Power BI, English working language. |
| 2 | Relevant | Same or closely related role. Exactly one must-have is missing or only partly met, or the seniority is one step off. They would probably apply. | Data Analyst, Berlin, asks for 3 years of experience (candidate has 1), otherwise a full match. |
| 1 | Marginally relevant | Related field or shared skills, but a different role focus, seniority two or more steps off, or two or more must-haves missing. They would apply only if nothing better came up. | Senior BI Engineer building data pipelines in Spark and Airflow, Berlin, English. |
| 0 | Not relevant | A different occupation, or a hard requirement the candidate clearly does not meet (see the next section). They should not apply. | Data Analyst, Berlin, "fluent German (C1) required". Or: Sales Manager whose ad mentions Excel and SQL. |

The gaps between levels are equal on purpose, so weighted Cohen's kappa can treat a 3-vs-2 disagreement as smaller than a 3-vs-0 one. For binary metrics such as precision@k, a pair counts as relevant when its grade is 2 or 3. Graded metrics such as nDCG use the grade itself as the gain.

**Must-have** means the ad marks it as required: "required", "must", "you have", "mandatory", "erforderlich", "zwingend", or a plain list of requirements with no softer wording. Anything marked "preferred", "a plus", "nice to have", "ideally", "wünschenswert" or "von Vorteil" is a nice-to-have and never lowers a grade by itself.

## Requirements not mentioned vs requirements not met

A requirement only counts against a pair when **both** sides state it: the ad says it is required, and the query says the candidate does not have it. Silence on either side is never a mismatch.

| Job ad says | Query says | Status | Effect on grade |
|---|---|---|---|
| Required | Candidate has it | Met | None |
| Required | Candidate clearly lacks it | **Not met** | Hard requirement: grade 0. Other must-have: counts as one missing must-have. |
| Nice to have | Candidate lacks it | Not met (soft) | None by itself. May decide a tie (see tie-break rules). |
| Nothing | Anything | **Not mentioned** | None. Treat as met. |
| Required | Nothing | Unknown | None. Treat as met, and tick the "unknown" flag. |

**Hard requirements** are the ones that make hiring impossible rather than harder. Only these four can force a 0 on their own:

1. **Language.** The ad requires a level the candidate clearly does not reach. Compare CEFR levels when given. "Fluent", "verhandlungssicher" or "native" means C1 or above; "very good" or "sehr gut" means B2 or above; "good" or "gut" means B1 or above. A gap of one CEFR level or less counts as one missing must-have, not a blocker.
2. **Work authorisation and visa.** The ad says "EU citizens only", "valid work permit required" or "no visa sponsorship", and the query says the candidate needs sponsorship. "Sponsorship available" or silence on visas never lowers a grade.
3. **Legally required licence or degree.** For example, a state licence, security clearance or a protected professional title the candidate clearly lacks.
4. **Location with no flexibility.** The ad requires on-site work in a city the candidate cannot reach, and the query rules out relocation. If the query is silent on relocation, treat location as a normal must-have.

**Signals that do not count as a statement.** The language the ad is written in, the company's country, and the job title alone do not state a requirement. A German-language ad with no language line is "not mentioned" for German. Graders tick the "implicit language signal" flag for these pairs so they can be analysed separately later.

**Example pair, same job, different queries.** Ad: "Data Analyst (m/w/d), Berlin. Deutsch fließend erforderlich. No visa sponsorship."

- Candidate with German C1 and an EU passport: German met, visa met. Grade on role fit.
- Candidate with German A2: German clearly not met (C1 required, two levels short). Grade 0, blocker = language.
- Candidate whose query says nothing about German: not mentioned on the candidate side. Grade on role fit, tick "unknown".
- Candidate from outside the EU who needs sponsorship: visa clearly not met. Grade 0, blocker = visa.

## Grading steps and tie-break rules

Grade every pair in the same order, so that borderline cases are settled by rules and not by feel.

1. **Check hard requirements first.** If one is clearly not met, the grade is 0. Record which one and stop.
2. **Judge role fit from the duties.** Start at 3 for the same role, 2 for a closely related role, 1 for a related field, 0 for a different occupation. When the title and the duties disagree, the duties win.
3. **Count missing must-haves.** None missing: no change. One missing: the grade can be at most 2. Two or more missing: at most 1.
4. **Check seniority.** One step off (for example junior vs mid): at most 2. Two or more steps off (junior vs lead): at most 1. Years of experience within one year of the ad's number count as met.
5. **Take the lowest cap** from steps 2 to 4 as the grade.

When a case still sits between two adjacent grades:

- **Pick the lower grade.** Every grader applies the same direction, which keeps disagreements small and consistent.
- **Unclear wording is a nice-to-have.** If you cannot tell whether a requirement is required or preferred, treat it as preferred.
- **Keyword overlap alone earns nothing.** A sales role that lists SQL is still a different occupation.
- **Nice-to-haves break ties upward only for 2 vs 3.** If the candidate meets most of the ad's nice-to-haves, a borderline 2 may become 3. They never lift a 0 or 1.
- **Grade each pair on its own.** The same job may appear for several queries. Do not copy a grade from another pair, and do not compare jobs within a query.
- **Unreadable ads.** If the ad is empty, cut off before the requirements, or not a job ad, mark it "ungradable" instead of giving a grade. These pairs are logged and left out of every metric.

Write one short sentence of reasoning for every grade of 1 or 2, and for every 0 caused by a blocker. This is what the disagreement analysis reads later.
