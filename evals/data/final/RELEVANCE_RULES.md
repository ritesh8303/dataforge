# Relevance rules (lock before labelling)

Proposal Revised 2.0.  
A job is relevant only if **both** hold: (1) skills fit the profile, and (2) the category rule holds when the ad states that rule.  
If the ad is **unclear** on the category rule → mark **unclear** for that rule (do not force a label).

## Grade scale (same idea as pilot)

| Grade | Meaning |
|------:|---------|
| 0 | Not relevant |
| 1 | Weak / stretch |
| 2 | Good fit |
| 3 | Excellent fit |

Use **unclear** as a separate flag on the category constraint when the ad does not say enough (do not invent visa/language/seniority).

## Shared skill rule (all categories)

- Profile is early-career **data / AI / analytics / data engineering** style unless the query says otherwise.
- Job should be in a related field (data, ML, analytics, BI, data eng, applied AI).
- Pure unrelated roles (e.g. only sales with no data, only pure nursing) → grade **0** for skills.

## Category rules (each query has exactly one category)

### 1. Skills (`category: skills`)

- Query = skill / role profile only.
- **No** extra rule for seniority, language, place, or visa.
- Grade mainly on skill and role fit.

### 2. Seniority (`category: seniority`)

- Same kind of skill profile **plus one** seniority rule (examples: intern, working student / Werkstudent, junior, working student only).
- If the ad clearly requires mid/senior / 5+ years and the query wants intern/WS/junior → grade **0** (or very low) even if skills match.
- If the ad matches the asked seniority → can be 2–3 when skills also fit.
- If seniority is not stated → **unclear** on constraint; grade skills softly and note unclear.

### 3. Language (`category: language`)

- Profile **plus one** language rule (e.g. English required, or German required).
- If the ad clearly demands a language the seeker does **not** have → **0** (constraint fail).
- If the ad matches the language rule → grade on skills + fit.
- If language not stated → **unclear**.

### 4. Location (`category: location`)

- Profile **plus one** place rule (e.g. Berlin, or remote in the EU).
- Clear mismatch (e.g. on-site Munich only vs Berlin-only seeker) → **0**.
- Match or compatible remote → grade on skills + fit.
- Unclear place → **unclear**.

### 5. Visa (`category: visa`)

- Profile **plus one** visa / work-permit rule (e.g. needs visa sponsorship / EU Blue Card help).
- Ad clearly says no sponsorship / EU citizens only and seeker needs visa → **0**.
- Ad offers sponsorship / welcomes international → can be 2–3 with skills.
- Visa not mentioned → **unclear** (do not assume yes).

## What raters must not do

- Do not look at model rankings while labelling.
- Do not change rules mid-way without writing a dated note.
- Do not use LLM enrichment fields as ground truth (those are for RQ3 later).
- Author labels the full set; second rater uses **this same file**, blind to author grades.

## Second-person sample

- About **10** queries (about **2 per category**).
- Same rules; report percent agreement; keep disagreements (do not delete them).
- Main results table uses **author** labels.
