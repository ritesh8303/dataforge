# Relevance rubric v3 (DF-SR-2026-12)

You grade one seeker query against one job advert. Read the **whole** advert.
You do not see which method found the job.

## Step 1: skill fit (every query), 0–3
- **0 = not relevant**: different field. For example, a data query matched to a legal, marketing, sales or recipe role.
- **1 = weak**: adjacent field, or only a small part of the work matches.
- **2 = good fit**: the main tasks and tools match the query.
- **3 = excellent fit**: role, tasks and tools match closely.

## Step 2: hard constraint (seniority, language, location and visa queries only)
- **met**: the advert clearly satisfies the constraint (for example "Werkstudent", "Deutsch C1", the city, "visa sponsorship").
- **not met**: the advert clearly contradicts it (for example a senior role, German required for an English-only seeker, a different city, "EU citizens only").
- **not stated**: the advert says nothing either way.

## Final grade (computed automatically, do not enter)
- Skills queries: final grade = skill fit.
- Constraint queries, primary rule (protocol v2.2 kept): **met** gives final grade = skill fit; **not met** or **not stated** gives 0.
- Sensitivity rule (reported separately): **not stated** gives min(skill fit, 1).

## Tips
- Judge only from the advert text. Do not search the web.
- Do not let the company name or salary influence the grade.
- Aim for about 30–40 seconds per pair. Take breaks every 100 pairs.
