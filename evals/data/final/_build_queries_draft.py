"""Build 50 final queries tuned to LIVE DataForge job language (not pilot fixtures)."""
from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).with_name("queries_draft.json")

SKILLS = [
    ("01", "Data Analyst Python SQL", "Early career. Python, SQL, dashboards.", "EU"),
    ("02", "Data Engineer Python AWS SQL", "Data engineering interest. Python, SQL, cloud basics.", "EU"),
    ("03", "Machine Learning Engineer Python", "ML interest. Python, model training basics.", "EU"),
    ("04", "Business Intelligence Analyst SQL", "BI interest. SQL, reporting, Excel/Power BI.", "EU"),
    ("05", "Analytics Engineer SQL dbt", "Analytics engineering. SQL, transformation, Git.", "EU"),
    ("06", "Software Engineer Python backend", "Backend/Python engineer early career.", "EU"),
    ("07", "Data Scientist Python pandas", "Data science. Python, pandas, statistics.", "EU"),
    ("08", "Platform Engineer cloud CI", "Platform/SRE interest. Cloud, CI, monitoring.", "EU"),
    ("09", "Full Stack Engineer JavaScript", "Full-stack interest. JavaScript/TypeScript.", "EU"),
    ("10", "Data Analyst Tableau SQL", "Analyst. Tableau or similar BI + SQL.", "EU"),
]

SENIORITY = [
    ("01", "Werkstudent Data Analytics", "Needs Werkstudent / working-student role.", "working student", "Berlin"),
    ("02", "Internship Data Engineering", "Needs internship / Praktikum.", "intern", "Germany"),
    ("03", "Junior Data Analyst", "Junior / entry-level analyst.", "junior", "EU"),
    ("04", "Werkstudent Machine Learning", "Werkstudent ML / AI.", "working student", "Germany"),
    ("05", "Praktikum Business Intelligence", "BI internship / Praktikum.", "intern", "Germany"),
    ("06", "Junior Data Engineer", "Junior data engineer 0-2 years.", "junior", "EU"),
    ("07", "Werkstudent IT Data", "Werkstudent IT with data tasks.", "working student", "Berlin"),
    ("08", "Graduate Intern Analytics", "Graduate internship analytics.", "intern", "EU"),
    ("09", "Junior Software Engineer", "Junior software engineer.", "junior", "EU"),
    ("10", "Werkstudent Business Intelligence", "Werkstudent BI / reporting.", "working student", "Germany"),
]

LANGUAGE = [
    ("01", "Data role English working language", "Needs English as working language.", "English", "EU"),
    ("02", "Data role German required", "Needs German (Deutsch) in the job.", "German", "Germany"),
    ("03", "Analyst English OK", "English is enough.", "English", "Berlin"),
    ("04", "Support analytics German C1", "German C1 / Deutsch required.", "German", "Berlin"),
    ("05", "Engineer English remote", "English-first remote team.", "English", "Remote"),
    ("06", "Data scientist German stakeholders", "German with clients/stakeholders.", "German", "Germany"),
    ("07", "Junior engineer English docs", "English documentation / standups.", "English", "EU"),
    ("08", "Werkstudent German office", "German needed on site.", "German", "Berlin"),
    ("09", "ML role English", "English research / code OK.", "English", "EU"),
    ("10", "Customer analytics German", "German for customer contact.", "German", "Germany"),
]

LOCATION = [
    ("01", "Data Analyst Berlin", "Must be Berlin.", "Berlin", "Berlin"),
    ("02", "Data Engineer Remote", "Remote role.", "remote", "Remote"),
    ("03", "ML Engineer Munich", "Munich / München.", "Munich", "Munich"),
    ("04", "Analyst Hamburg", "Hamburg.", "Hamburg", "Hamburg"),
    ("05", "Data Analyst London", "London.", "London", "London"),
    ("06", "Data Scientist Berlin", "Berlin hybrid/onsite.", "Berlin", "Berlin"),
    ("07", "Engineer Frankfurt", "Frankfurt.", "Frankfurt", "Frankfurt"),
    ("08", "Werkstudent Berlin", "Berlin working student style role.", "Berlin", "Berlin"),
    ("09", "Remote Germany data", "Remote with Germany.", "remote Germany", "Remote"),
    ("10", "Analytics Berlin Python", "Berlin analytics.", "Berlin", "Berlin"),
]

VISA = [
    ("01", "Data analyst visa sponsorship", "Needs visa sponsorship.", "visa sponsorship", "Germany"),
    ("02", "Engineer Blue Card path", "Needs Blue Card / sponsorship path.", "Blue Card", "Germany"),
    ("03", "Intern international student", "Visa-friendly intern role.", "visa intern", "Germany"),
    ("04", "Analyst sponsorship welcome", "Sponsorship welcome.", "sponsorship", "EU"),
    ("05", "Junior work permit help", "Needs work permit help.", "work permit", "Germany"),
    ("06", "Data scientist visa Berlin", "Visa support in Berlin.", "visa support", "Berlin"),
    ("07", "International hire data", "Open to sponsored hire.", "sponsorship", "EU"),
    ("08", "Werkstudent non-EU possible", "Working student with visa possible.", "visa working student", "Germany"),
    ("09", "Relocation visa engineer", "Relocation + visa.", "relocation visa", "Germany"),
    ("10", "No EU passport data role", "Sponsorship required.", "sponsorship required", "Germany"),
]


def item(category, sid, dream, resume, location, constraint):
    parts = [dream, resume]
    if constraint:
        parts.append(f"Constraint: {constraint}.")
    parts.append(f"Location context: {location}.")
    return {
        "query_id": f"final_{category}_{sid}",
        "category": category,
        "constraint": constraint,
        "dream_role": dream,
        "resume_excerpt": resume,
        "location": location,
        "query_text": " ".join(parts),
        "notes_for_labeller": f"Category={category}. Live DataForge snapshot.",
        "relevance_grades": {},
        "unclear_job_ids": [],
        "label_status": "draft",
    }


def main() -> None:
    rows = []
    for sid, dream, resume, loc in SKILLS:
        rows.append(item("skills", sid, dream, resume, loc, None))
    for sid, dream, resume, constraint, loc in SENIORITY:
        rows.append(item("seniority", sid, dream, resume, loc, constraint))
    for sid, dream, resume, constraint, loc in LANGUAGE:
        rows.append(item("language", sid, dream, resume, loc, constraint))
    for sid, dream, resume, constraint, loc in LOCATION:
        rows.append(item("location", sid, dream, resume, loc, constraint))
    for sid, dream, resume, constraint, loc in VISA:
        rows.append(item("visa", sid, dream, resume, loc, constraint))
    assert len(rows) == 50
    OUT.write_text(json.dumps(rows, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Wrote {OUT} ({len(rows)})")


if __name__ == "__main__":
    main()
