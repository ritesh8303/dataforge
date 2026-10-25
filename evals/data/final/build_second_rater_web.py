"""Build professional second-rater research instrument + copy to GitHub Pages (docs/)."""

from __future__ import annotations

import html as html_lib
import json
import random
import re
from pathlib import Path

FINAL = Path(__file__).resolve().parent
REPO = FINAL.parents[2]
SEED = 20261024
JOBS_PER_QUERY = 10
PROTOCOL_ID = "DF-SR-2026-10"
PROTOCOL_VERSION = "1.2"
SUBMIT_EMAIL = "riteshjadhav359@gmail.com"
_TAG_RE = re.compile(r"<[^>]+>")
_SPACE_RE = re.compile(r"\s+")


_ROLE_MARKERS = re.compile(
    r"(?i)\b("
    r"about the role|the role|responsibilities|requirements|qualifications|"
    r"what you.?ll|you will|your profile|job description|what we (?:look|expect)|"
    r"must[- ]have|nice[- ]to[- ]have|deine rolle|aufgaben|anforderungen|"
    r"voraussetzungen|wir erwarten|wir suchen|dein profil"
    r")\b"
)
_ABOUT_MARKERS = re.compile(
    r"(?i)\b(about us|who we are|about (?:the )?company|our mission|about \w+)\b"
)


def clean_job_text(raw: str, limit: int = 1100) -> str:
    """Plain text for raters; prefer role/requirements over company intro."""
    text = raw or ""
    for _ in range(3):
        nxt = html_lib.unescape(text)
        if nxt == text:
            break
        text = nxt
    text = _TAG_RE.sub(" ", text)
    text = re.sub(r"<[^>]*$", " ", text)
    text = re.sub(r"<[^>\s][^<\s]{0,120}", " ", text)
    text = html_lib.unescape(text)
    text = _SPACE_RE.sub(" ", text).strip()
    if not text:
        return "No description provided."

    # If a role/requirements section exists, start there.
    m = _ROLE_MARKERS.search(text)
    if m and m.start() > 40:
        text = text[m.start() :]
    elif len(text) > limit and _ABOUT_MARKERS.search(text[:280]):
        # Skip early company blurb when no clear section header.
        cut_at = min(280, len(text) // 3)
        text = text[cut_at:].lstrip(" -–—|:")

    if len(text) > limit:
        cut = text[: limit - 1]
        text = (cut.rsplit(" ", 1)[0] if " " in cut else cut) + "…"
    return text or "No description provided."


def pick_pack() -> list[dict]:
    labels = json.loads((FINAL / "labels_author.json").read_text(encoding="utf-8"))
    jobs = {
        str(j["job_id"]): j
        for j in json.loads((FINAL / "jobs_snapshot.json").read_text(encoding="utf-8"))
    }
    by: dict[str, list] = {}
    for r in labels:
        by.setdefault(r["category"], []).append(r)

    picked = []
    for cat in ("skills", "seniority", "language", "location", "visa"):
        picked.extend(by[cat][:2])

    rng = random.Random(SEED)
    pack = []
    for q in picked:
        grades = q.get("relevance_grades") or {}
        pos_ids = list(grades.keys())
        neg_ids = [jid for jid in jobs if jid not in grades]
        rng.shuffle(pos_ids)
        rng.shuffle(neg_ids)
        half = JOBS_PER_QUERY // 2
        chosen = pos_ids[:half] + neg_ids[: JOBS_PER_QUERY - min(len(pos_ids), half)]
        chosen = chosen[:JOBS_PER_QUERY]
        rng.shuffle(chosen)

        job_cards = []
        for jid in chosen:
            j = jobs[jid]
            tags = j.get("tags") or ""
            if isinstance(tags, list):
                tags = ", ".join(str(t) for t in tags if t)
            job_types = j.get("job_types") or ""
            if isinstance(job_types, list):
                job_types = ", ".join(str(t) for t in job_types if t)
            job_cards.append(
                {
                    "job_id": jid,
                    "title": j.get("title") or "Untitled role",
                    "company": j.get("company") or "Company",
                    "location": j.get("location") or "—",
                    "tags": str(tags).strip(),
                    "job_types": str(job_types).strip(),
                    "job_url": (j.get("job_url") or "").strip(),
                    "text": clean_job_text(j.get("description") or ""),
                }
            )

        rule = q.get("constraint")
        tip = {
            "skills": "Focus: skills and role fit only (ignore location/visa unless they block the role entirely).",
            "seniority": f"Hard rule: seniority / contract level must match “{rule}”. Fail → grade 0.",
            "language": f"Hard rule: working language must fit “{rule}”. Fail → grade 0.",
            "location": f"Hard rule: place of work must fit “{rule}”. Fail → grade 0.",
            "visa": f"Hard rule: visa / work authorization must fit “{rule}”. Fail → grade 0.",
        }.get(q["category"], "")

        pack.append(
            {
                "query_id": q["query_id"],
                "category": q["category"],
                "profile": q.get("dream_role") or "",
                "notes": q.get("resume_excerpt") or "",
                "rule": rule,
                "tip": tip,
                "jobs": job_cards,
            }
        )
    return pack


def build_html(pack: list[dict]) -> str:
    pack_json = json.dumps(pack, ensure_ascii=False)
    n_items = len(pack) * JOBS_PER_QUERY
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<meta name="robots" content="noindex" />
<title>DataForge Second-Rater Instrument ({PROTOCOL_ID})</title>
<link rel="preconnect" href="https://fonts.googleapis.com" />
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
<link href="https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:wght@400;500;600;700&family=IBM+Plex+Serif:wght@600;700&display=swap" rel="stylesheet" />
<style>
:root {{
  --bg: #eef1f4;
  --ink: #15202b;
  --muted: #5a6a78;
  --line: #c9d2db;
  --card: #ffffff;
  --accent: #1b4f72;
  --accent-soft: #e8f0f6;
  --warn: #8a4b08;
  --ok: #1b5e3b;
  --err: #8b1e2d;
}}
* {{ box-sizing: border-box; }}
html, body {{ margin: 0; min-height: 100%; }}
body {{
  font-family: "IBM Plex Sans", system-ui, sans-serif;
  color: var(--ink);
  background:
    linear-gradient(180deg, #d9e2ec 0%, var(--bg) 180px, var(--bg) 100%);
}}
.shell {{ max-width: 820px; margin: 0 auto; padding: 28px 16px 72px; }}
.brand {{ margin-bottom: 16px; }}
.brand .kicker {{
  font-size: .72rem; font-weight: 700; letter-spacing: .08em; text-transform: uppercase;
  color: var(--accent); margin: 0 0 4px;
}}
.brand h1 {{
  font-family: "IBM Plex Serif", Georgia, serif;
  font-size: 1.55rem; margin: 0; letter-spacing: -0.02em;
}}
.brand p {{ margin: 4px 0 0; color: var(--muted); font-size: .95rem; }}
.meta-bar {{
  display:flex; flex-wrap:wrap; gap:8px 14px; margin-top:10px;
  font-size:.8rem; color:var(--muted);
}}
.meta-bar code {{
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  background:#fff; border:1px solid var(--line); padding:2px 6px; border-radius:4px;
}}
.panel {{
  background: var(--card);
  border: 1px solid var(--line);
  border-radius: 6px;
  padding: 22px 22px 24px;
  box-shadow: 0 1px 2px rgba(21,32,43,.04);
}}
.screen {{ display: none; }}
.screen.on {{ display: block; }}
.steps {{
  display:flex; gap:6px; margin-bottom:18px; flex-wrap:wrap;
}}
.steps span {{
  font-size:.7rem; font-weight:700; letter-spacing:.04em; text-transform:uppercase;
  padding:5px 9px; border-radius:3px; background:#eef2f6; color:var(--muted);
  border:1px solid transparent;
}}
.steps span.active {{ background: var(--accent); color:#fff; }}
.steps span.done {{ background: var(--accent-soft); color: var(--accent); border-color:#b7cde0; }}
label.field {{ display:block; margin: 14px 0 6px; font-weight:600; font-size:.92rem; }}
input[type=text], input[type=email] {{
  width:100%; padding:12px 12px; border-radius:4px; border:1px solid var(--line);
  font: inherit; background:#fcfdfe;
}}
input:focus {{ outline: 2px solid #9bb8d1; border-color: var(--accent); }}
.lead {{ color: var(--muted); line-height: 1.55; margin: 0 0 10px; }}
.hero-title {{
  font-family: "IBM Plex Serif", Georgia, serif;
  font-size: clamp(1.35rem, 3.5vw, 1.75rem);
  margin: 0 0 10px; letter-spacing: -0.02em;
}}
.box {{
  border: 1px solid var(--line); background: #f7f9fb; border-radius: 4px;
  padding: 12px 14px; margin: 12px 0; font-size: .92rem; line-height: 1.5;
}}
.box h3 {{ margin: 0 0 8px; font-size: .95rem; }}
.box ul {{ margin: 0; padding-left: 1.15rem; }}
.box li {{ margin: 4px 0; }}
.scale {{
  display:grid; grid-template-columns: repeat(4, 1fr); gap:8px; margin: 12px 0;
}}
.scale div {{
  border:1px solid var(--line); border-radius:4px; padding:10px; background:#fff; font-size:.85rem;
}}
.scale b {{ display:block; font-size:1rem; margin-bottom:4px; }}
.consent {{
  display:flex; gap:10px; align-items:flex-start; margin-top:14px;
  padding:12px; border:1px solid var(--line); border-radius:4px; background:#fff;
  font-size:.92rem; line-height:1.45;
}}
.consent input {{ margin-top:3px; }}
.btnrow {{ display:flex; gap:10px; flex-wrap:wrap; margin-top:18px; }}
button {{
  font: inherit; font-weight:600; border:0; border-radius:4px;
  padding: 11px 16px; cursor: pointer;
}}
.btn-primary {{ background: var(--accent); color: #fff; }}
.btn-primary:disabled {{ opacity:.45; cursor:not-allowed; }}
.btn-ghost {{ background:#fff; border:1px solid var(--line); color:var(--ink); }}
.progress {{
  height: 6px; background: #e4eaf0; border-radius: 2px; overflow:hidden; margin: 10px 0 14px;
}}
.progress > i {{
  display:block; height:100%; width:0%; background: var(--accent);
  transition: width .25s ease;
}}
.meta {{ display:flex; justify-content:space-between; gap:10px; color:var(--muted); font-size:.88rem; }}
.pill {{
  display:inline-block; font-size:.68rem; font-weight:700; letter-spacing:.05em;
  text-transform:uppercase; padding:4px 8px; border-radius:3px;
  background: var(--accent-soft); color: var(--accent); border:1px solid #b7cde0;
}}
.seeker {{
  background: #f7f9fb; border: 1px solid var(--line); border-radius: 4px; padding: 14px; margin-bottom: 12px;
}}
.seeker strong {{ display:block; font-size:1.08rem; margin-top:6px; }}
.tip {{ color: var(--warn); font-weight:600; font-size:.9rem; margin:8px 0 0; }}
.job {{
  border: 1px solid var(--line); border-radius: 4px; padding: 16px; background:#fff;
}}
.job h3 {{ margin:0 0 4px; font-size:1.1rem; }}
.job .sub {{ color:var(--muted); margin:0 0 10px; }}
.job-text {{ line-height:1.55; margin:0; white-space:pre-wrap; }}
.grades {{
  display:grid; grid-template-columns: repeat(4,1fr); gap:8px; margin-top:14px;
}}
.grades button {{
  background:#fff; border:1.5px solid var(--line); padding:12px 6px; border-radius:4px;
}}
.grades button:hover {{ border-color: var(--accent); }}
.grades button.sel {{
  background: var(--accent); color:#fff; border-color: var(--accent);
}}
.grades small {{ display:block; font-weight:600; font-size:.68rem; opacity:.95; margin-top:4px; }}
.chk {{ display:flex; gap:8px; align-items:center; color:var(--muted); margin-top:12px; font-size:.9rem; }}
.flash {{
  margin-top:12px; padding:10px 12px; border-radius:4px; font-size:.92rem;
  background:#e8f5ee; color:var(--ok); display:none; border:1px solid #b7e0c8;
}}
.flash.on {{ display:block; }}
.flash.err {{ background:#fdecee; color:var(--err); border-color:#f0b7c0; }}
.scoreboard {{
  display:grid; grid-template-columns:repeat(3,1fr); gap:8px; margin:14px 0;
}}
.scoreboard div {{
  background:#f7f9fb; border:1px solid var(--line); border-radius:4px; padding:12px;
}}
.scoreboard b {{ font-size:1.2rem; display:block; }}
.review-wrap {{
  max-height: 320px; overflow:auto; border:1px solid var(--line); border-radius:4px; margin:12px 0;
}}
table.review {{
  width:100%; border-collapse: collapse; font-size:.82rem;
}}
table.review th, table.review td {{
  text-align:left; padding:8px 10px; border-bottom:1px solid var(--line); vertical-align:top;
}}
table.review th {{ background:#f0f4f8; position:sticky; top:0; }}
.footnote {{ font-size:.8rem; color:var(--muted); margin-top:16px; line-height:1.45; }}
@media (max-width:560px) {{
  .grades, .scale, .scoreboard {{ grid-template-columns: 1fr 1fr; }}
}}
</style>
</head>
<body>
<div class="shell">
  <header class="brand">
    <p class="kicker">University research instrument</p>
    <h1>DataForge Second-Rater Labeling</h1>
    <p>Independent relevance judgments for a master’s thesis evaluation study</p>
    <div class="meta-bar">
      <span>Protocol <code>{PROTOCOL_ID}</code></span>
      <span>Version <code>{PROTOCOL_VERSION}</code></span>
      <span>{n_items} judgments · ~25–40 min</span>
    </div>
  </header>

  <!-- 0 Consent -->
  <section id="consent" class="screen on">
    <div class="panel">
      <div class="steps">
        <span class="active">1 · Consent</span>
        <span>2 · Rater</span>
        <span>3 · Label</span>
        <span>4 · Review</span>
      </div>
      <h2 class="hero-title">Information for participants</h2>
      <p class="lead">You are invited to provide independent relevance labels for job–seeker pairs. These labels support inter-rater agreement analysis in a design-science thesis on semantic vs keyword job matching (DataForge).</p>

      <div class="box">
        <h3>Purpose</h3>
        <ul>
          <li>Compare ranking methods under hard constraints (skills, seniority, language, location, visa).</li>
          <li>Your grades are compared with the primary author’s labels (agreement / disagreement).</li>
        </ul>
      </div>
      <div class="box">
        <h3>What you will do</h3>
        <ul>
          <li>Read a short seeker profile and the job card (title, location, tags, stored excerpt).</li>
          <li>Assign a relevance grade 0–3 for each pair ({n_items} items total).</li>
          <li>When the excerpt is only company text, use title/tags and open the original posting link if provided.</li>
          <li>Mark “evidence unclear” when available text still does not support a confident rule check.</li>
        </ul>
      </div>
      <div class="box">
        <h3>Coding scale</h3>
        <div class="scale">
          <div><b>0 — No fit</b> Clear mismatch, or hard constraint fails.</div>
          <div><b>1 — Weak</b> Partial overlap; major gaps remain.</div>
          <div><b>2 — Good</b> Plausible match with minor gaps.</div>
          <div><b>3 — Excellent</b> Strong match on role and applicable rules.</div>
        </div>
        <p style="margin:8px 0 0">Hard constraints (seniority, language, location, visa): if the ad clearly fails the stated rule, assign <b>0</b> even if skills look related.</p>
      </div>
      <div class="box">
        <h3>Data use &amp; privacy</h3>
        <ul>
          <li>Collected: your name, optional email, timestamps, and grades.</li>
          <li>Use: thesis appendix / methods section (rater attribution) and agreement statistics.</li>
          <li>Job excerpts are taken from enriched public postings (role/requirements preferred). Open the original posting if you need more context.</li>
          <li>Participation is voluntary; you may stop at any time. Progress is stored only in this browser until you submit.</li>
          <li>On submit, answers are emailed to the researcher and a JSON copy is downloaded to your device.</li>
        </ul>
      </div>

      <label class="consent">
        <input type="checkbox" id="consentCheck" />
        <span>I have read the information above. I am 18 or older and agree to participate as an independent second rater under protocol {PROTOCOL_ID}.</span>
      </label>
      <div class="btnrow">
        <button class="btn-primary" type="button" id="consentBtn" disabled>Continue to rater details</button>
      </div>
      <p class="footnote">Investigator: Ritesh Jadhav · M.Sc. Data Science thesis · DataForge case study. Contact via the email you may optionally leave, or the invitation message.</p>
    </div>
  </section>

  <!-- 1 Identity -->
  <section id="welcome" class="screen">
    <div class="panel">
      <div class="steps">
        <span class="done">1 · Consent</span>
        <span class="active">2 · Rater</span>
        <span>3 · Label</span>
        <span>4 · Review</span>
      </div>
      <h2 class="hero-title">Rater identification</h2>
      <p class="lead">Name is required so labels can be attributed in the study record. Email is optional.</p>
      <form id="idForm">
        <label class="field" for="firstName">First name</label>
        <input id="firstName" name="firstName" type="text" required autocomplete="given-name" />
        <label class="field" for="lastName">Last name</label>
        <input id="lastName" name="lastName" type="text" required autocomplete="family-name" />
        <label class="field" for="email">Email (optional)</label>
        <input id="email" name="email" type="email" autocomplete="email" placeholder="optional" />
        <div class="btnrow">
          <button class="btn-ghost" type="button" id="backConsent">Back</button>
          <button class="btn-primary" type="submit">Begin labeling</button>
        </div>
      </form>
    </div>
  </section>

  <!-- 2 Labeling -->
  <section id="label" class="screen">
    <div class="panel">
      <div class="steps">
        <span class="done">1 · Consent</span>
        <span class="done">2 · Rater</span>
        <span class="active">3 · Label</span>
        <span>4 · Review</span>
      </div>
      <div class="meta">
        <span id="stepLabel">Profile 1</span>
        <span id="hiName"></span>
      </div>
      <div class="progress"><i id="bar"></i></div>

      <div class="seeker">
        <span class="pill" id="catPill">skills</span>
        <strong id="profileText"></strong>
        <div id="notesText" style="color:var(--muted);margin-top:4px"></div>
        <p class="tip" id="tipText"></p>
      </div>

      <div class="job">
        <h3 id="jobTitle"></h3>
        <p class="sub" id="jobSub"></p>
        <p class="sub" id="jobMeta" style="margin-top:-4px"></p>
        <p class="job-text" id="jobText"></p>
        <p class="lead" id="excerptNote" style="margin-top:8px;font-size:.82rem"></p>
        <p id="jobLinkWrap" style="margin:8px 0 0;font-size:.9rem"></p>
        <div class="grades" id="gradeBtns">
          <button type="button" data-g="0">0<small>No fit</small></button>
          <button type="button" data-g="1">1<small>Weak</small></button>
          <button type="button" data-g="2">2<small>Good</small></button>
          <button type="button" data-g="3">3<small>Excellent</small></button>
        </div>
        <label class="chk"><input type="checkbox" id="unclear" /> Evidence for the rule is unclear in this excerpt</label>
        <div class="btnrow">
          <button class="btn-ghost" type="button" id="backBtn">Previous</button>
          <button class="btn-primary" type="button" id="nextBtn" disabled>Save &amp; next</button>
        </div>
        <p class="lead" style="margin-top:12px;font-size:.8rem">Keyboard: 0–3 grade · U unclear · Enter next</p>
      </div>
    </div>
  </section>

  <!-- 3 Review + submit -->
  <section id="submit" class="screen">
    <div class="panel">
      <div class="steps">
        <span class="done">1 · Consent</span>
        <span class="done">2 · Rater</span>
        <span class="done">3 · Label</span>
        <span class="active">4 · Review</span>
      </div>
      <h2 class="hero-title">Review and submit</h2>
      <p class="lead" id="submitLead">Confirm completeness, then submit. A JSON archive downloads automatically; the researcher also receives the payload by email.</p>
      <div class="scoreboard">
        <div><b id="statTotal">0</b> labeled</div>
        <div><b id="statExpected">{n_items}</b> expected</div>
        <div><b id="statName">—</b> rater</div>
      </div>
      <div class="review-wrap">
        <table class="review" id="reviewTable">
          <thead><tr><th>#</th><th>Category</th><th>Job</th><th>Grade</th><th>Unclear</th></tr></thead>
          <tbody></tbody>
        </table>
      </div>
      <div class="btnrow">
        <button class="btn-ghost" type="button" id="editBtn">Return to labels</button>
        <button class="btn-ghost" type="button" id="dlBtn">Download JSON</button>
        <button class="btn-primary" type="button" id="submitBtn">Submit instrument</button>
      </div>
      <div class="flash" id="flash"></div>
      <p class="footnote">Submission includes protocol id, version, consent time, duration, and all grades. Incomplete sets can still be submitted if you must stop early; note this to the researcher.</p>
    </div>
  </section>

  <section id="thanks" class="screen">
    <div class="panel">
      <h2 class="hero-title">Submission recorded</h2>
      <p class="lead">Thank you. Your independent labels have been transmitted and a local JSON copy was saved. You may close this page.</p>
      <div class="btnrow">
        <button class="btn-ghost" type="button" id="dlBtn2">Download JSON again</button>
      </div>
      <p class="footnote">Protocol {PROTOCOL_ID} v{PROTOCOL_VERSION}</p>
    </div>
  </section>
</div>

<script>
const PACK = {pack_json};
const PROTOCOL = {{ id: "{PROTOCOL_ID}", version: "{PROTOCOL_VERSION}" }};
const SUBMIT_TO = "https://formsubmit.co/ajax/{SUBMIT_EMAIL}";
const EXPECTED = {n_items};
const answers = {{}};
const rater = {{ firstName: "", lastName: "", email: "", consentedAt: "" }};
const state = {{ qi: 0, ji: 0, grade: null, started: Date.now() }};
const storageKey = "df_second_rater_v3";

function plainText(s) {{
  if (!s) return "";
  let t = String(s);
  const ta = document.createElement("textarea");
  for (let i = 0; i < 3; i++) {{
    ta.innerHTML = t;
    const next = ta.value;
    if (next === t) break;
    t = next;
  }}
  t = t.replace(/<[^>]+>/g, " ").replace(/<[^>]*$/g, " ").replace(/<[^>\\s][^<\\s]{{0,120}}/g, " ");
  return t.replace(/\\s+/g, " ").trim();
}}
function loadLocal() {{
  try {{
    const raw = localStorage.getItem(storageKey);
    if (!raw) return;
    const o = JSON.parse(raw);
    Object.assign(answers, o.answers || {{}});
    Object.assign(rater, o.rater || {{}});
    if (typeof o.qi === "number") state.qi = o.qi;
    if (typeof o.ji === "number") state.ji = o.ji;
    if (o.started) state.started = o.started;
  }} catch (e) {{}}
}}
function saveLocal() {{
  localStorage.setItem(storageKey, JSON.stringify({{
    answers, rater, qi: state.qi, ji: state.ji, started: state.started
  }}));
}}
function show(id) {{
  document.querySelectorAll(".screen").forEach(s => s.classList.remove("on"));
  document.getElementById(id).classList.add("on");
  window.scrollTo({{ top: 0, behavior: "smooth" }});
}}
function totalItems() {{ return PACK.reduce((n,q) => n + q.jobs.length, 0); }}
function answeredCount() {{ return Object.keys(answers).length; }}
function keyNow() {{
  const q = PACK[state.qi]; const j = q.jobs[state.ji];
  return q.query_id + "::" + j.job_id;
}}
function payload() {{
  return {{
    instrument: "DataForge Second-Rater Labeling",
    protocol_id: PROTOCOL.id,
    protocol_version: PROTOCOL.version,
    first_name: rater.firstName,
    last_name: rater.lastName,
    email: rater.email || "",
    full_name: (rater.firstName + " " + rater.lastName).trim(),
    consented_at: rater.consentedAt || "",
    n_answers: answeredCount(),
    n_expected: EXPECTED,
    complete: answeredCount() >= EXPECTED,
    duration_min: Math.max(1, Math.round((Date.now() - state.started) / 60000)),
    created: new Date().toISOString(),
    answers: Object.values(answers),
  }};
}}
function downloadBackup() {{
  const p = payload();
  const blob = new Blob([JSON.stringify(p, null, 2)], {{ type: "application/json" }});
  const a = document.createElement("a");
  const safe = (rater.lastName || rater.firstName || "rater").replace(/[^a-z0-9_-]/gi, "_");
  a.href = URL.createObjectURL(blob);
  a.download = `second_rater_${{PROTOCOL.id}}_{{safe}}.json`;
  a.click();
}}

function render() {{
  if (state.qi >= PACK.length) {{ show("submit"); prepSubmit(); return; }}
  const q = PACK[state.qi];
  const j = q.jobs[state.ji];
  const done = answeredCount();
  const tot = totalItems();
  document.getElementById("bar").style.width = Math.round((done/tot)*100) + "%";
  document.getElementById("stepLabel").textContent = `Profile ${{state.qi+1}}/${{PACK.length}} · Item ${{state.ji+1}}/${{q.jobs.length}} · ${{done}}/${{tot}} saved`;
  document.getElementById("hiName").textContent = rater.firstName ? `Rater: ${{rater.firstName}} ${{rater.lastName}}` : "";
  document.getElementById("catPill").textContent = q.category;
  document.getElementById("profileText").textContent = q.profile;
  document.getElementById("notesText").textContent = q.notes || "";
  document.getElementById("tipText").textContent = q.tip || "";
  document.getElementById("jobTitle").textContent = j.title;
  document.getElementById("jobSub").textContent = `${{j.company}} · ${{j.location}}`;
  const metaBits = [];
  if (j.job_types) metaBits.push("Type: " + j.job_types);
  if (j.tags) metaBits.push("Tags: " + j.tags);
  document.getElementById("jobMeta").textContent = metaBits.join(" · ");
  document.getElementById("jobText").textContent = plainText(j.text);
  document.getElementById("excerptNote").textContent =
    "Excerpt prioritizes role/requirements text from the posting. Open the original link if evidence is still thin.";
  const linkWrap = document.getElementById("jobLinkWrap");
  linkWrap.textContent = "";
  if (j.job_url) {{
    const a = document.createElement("a");
    a.href = j.job_url;
    a.target = "_blank";
    a.rel = "noopener noreferrer";
    a.textContent = "Open original job posting";
    linkWrap.appendChild(a);
  }}
  const prev = answers[keyNow()];
  state.grade = prev ? prev.grade : null;
  document.getElementById("unclear").checked = !!(prev && prev.unclear);
  document.querySelectorAll("#gradeBtns button").forEach(btn => {{
    btn.classList.toggle("sel", prev && String(prev.grade) === btn.dataset.g);
  }});
  document.getElementById("nextBtn").disabled = state.grade === null && !prev;
}}

function setGrade(g) {{
  state.grade = g;
  document.querySelectorAll("#gradeBtns button").forEach(btn => {{
    btn.classList.toggle("sel", Number(btn.dataset.g) === g);
  }});
  const q = PACK[state.qi]; const j = q.jobs[state.ji];
  answers[keyNow()] = {{
    query_id: q.query_id, category: q.category, job_id: j.job_id,
    job_title: j.title, grade: g,
    unclear: document.getElementById("unclear").checked,
    ts: new Date().toISOString(),
  }};
  document.getElementById("nextBtn").disabled = false;
  saveLocal();
}}
function next() {{
  if (state.grade === null && !answers[keyNow()]) return;
  if (answers[keyNow()]) answers[keyNow()].unclear = document.getElementById("unclear").checked;
  const q = PACK[state.qi];
  if (state.ji + 1 < q.jobs.length) state.ji += 1;
  else {{ state.qi += 1; state.ji = 0; }}
  state.grade = null; saveLocal(); render();
}}
function back() {{
  if (state.qi === 0 && state.ji === 0) return;
  if (state.ji > 0) state.ji -= 1;
  else {{ state.qi -= 1; state.ji = PACK[state.qi].jobs.length - 1; }}
  state.grade = null; saveLocal(); render();
}}
function prepSubmit() {{
  document.getElementById("statTotal").textContent = answeredCount();
  document.getElementById("statName").textContent = (rater.firstName + " " + rater.lastName).trim() || "—";
  const tb = document.querySelector("#reviewTable tbody");
  tb.innerHTML = "";
  const rows = Object.values(answers).slice().sort((a,b) => (a.query_id+a.job_id).localeCompare(b.query_id+b.job_id));
  rows.forEach((a, i) => {{
    const tr = document.createElement("tr");
    tr.innerHTML = `<td>${{i+1}}</td><td>${{a.category||""}}</td><td>${{(a.job_title||a.job_id||"").slice(0,48)}}</td><td>${{a.grade}}</td><td>${{a.unclear ? "yes" : ""}}</td>`;
    tb.appendChild(tr);
  }});
}}

async function submitForm() {{
  const flash = document.getElementById("flash");
  const btn = document.getElementById("submitBtn");
  btn.disabled = true;
  flash.className = "flash on";
  flash.textContent = "Submitting…";
  const p = payload();
  downloadBackup();
  try {{
    const body = {{
      _subject: `Second-rater ${{PROTOCOL.id}} — ${{p.full_name}} (${{p.n_answers}}/${{p.n_expected}})`,
      _template: "table",
      name: p.full_name,
      email: p.email || "no-reply@dataforge.local",
      protocol_id: p.protocol_id,
      protocol_version: p.protocol_version,
      n_answers: p.n_answers,
      n_expected: p.n_expected,
      complete: p.complete,
      duration_min: p.duration_min,
      consented_at: p.consented_at,
      message: JSON.stringify(p),
    }};
    const res = await fetch(SUBMIT_TO, {{
      method: "POST",
      headers: {{ "Content-Type": "application/json", "Accept": "application/json" }},
      body: JSON.stringify(body),
    }});
    const data = await res.json().catch(() => ({{}}));
    if (!res.ok) throw new Error(data.message || ("HTTP " + res.status));
    flash.textContent = "Submission received. JSON archive downloaded to your device.";
    setTimeout(() => show("thanks"), 600);
  }} catch (err) {{
    flash.className = "flash on err";
    flash.textContent = "Email delivery failed (" + err.message + "). Your JSON file still downloaded — please send that file to the researcher.";
    btn.disabled = false;
  }}
}}

document.getElementById("consentCheck").addEventListener("change", (e) => {{
  document.getElementById("consentBtn").disabled = !e.target.checked;
}});
document.getElementById("consentBtn").onclick = () => {{
  if (!document.getElementById("consentCheck").checked) return;
  rater.consentedAt = new Date().toISOString();
  saveLocal();
  show("welcome");
}};
document.getElementById("backConsent").onclick = () => show("consent");
document.getElementById("idForm").addEventListener("submit", (e) => {{
  e.preventDefault();
  rater.firstName = document.getElementById("firstName").value.trim();
  rater.lastName = document.getElementById("lastName").value.trim();
  rater.email = document.getElementById("email").value.trim();
  if (!rater.firstName || !rater.lastName) return;
  if (!rater.consentedAt) rater.consentedAt = new Date().toISOString();
  state.started = Date.now();
  saveLocal();
  show("label");
  render();
}});
document.getElementById("nextBtn").onclick = next;
document.getElementById("backBtn").onclick = back;
document.getElementById("submitBtn").onclick = submitForm;
document.getElementById("dlBtn").onclick = downloadBackup;
document.getElementById("dlBtn2").onclick = downloadBackup;
document.getElementById("editBtn").onclick = () => {{
  if (state.qi >= PACK.length) {{ state.qi = PACK.length - 1; state.ji = PACK[state.qi].jobs.length - 1; }}
  show("label"); render();
}};
document.getElementById("unclear").onchange = () => {{
  if (answers[keyNow()]) {{ answers[keyNow()].unclear = document.getElementById("unclear").checked; saveLocal(); }}
}};
document.querySelectorAll("#gradeBtns button").forEach(btn => {{
  btn.addEventListener("click", () => setGrade(Number(btn.dataset.g)));
}});
document.addEventListener("keydown", (e) => {{
  if (!document.getElementById("label").classList.contains("on")) return;
  if (["0","1","2","3"].includes(e.key)) setGrade(Number(e.key));
  if (e.key.toLowerCase() === "u") {{
    const el = document.getElementById("unclear");
    el.checked = !el.checked; el.dispatchEvent(new Event("change"));
  }}
  if (e.key === "Enter") next();
}});

loadLocal();
if (rater.consentedAt) document.getElementById("consentCheck").checked = true;
if (rater.firstName) {{
  document.getElementById("firstName").value = rater.firstName;
  document.getElementById("lastName").value = rater.lastName;
  document.getElementById("email").value = rater.email || "";
  document.getElementById("consentBtn").disabled = !document.getElementById("consentCheck").checked;
  if (answeredCount() > 0 || state.qi > 0 || state.ji > 0) {{
    show("label");
    render();
  }} else if (rater.consentedAt) {{
    show("welcome");
  }}
}}
</script>
</body>
</html>
"""


def main() -> None:
    pack = pick_pack()
    html = build_html(pack)
    local = FINAL / "second_rater.html"
    pages = REPO / "docs" / "second_rater.html"
    local.write_text(html, encoding="utf-8")
    pages.write_text(html, encoding="utf-8")

    (FINAL / "SECOND_RATER_EMAIL.txt").write_text(
        "\n".join(
            [
                "Subject: Request for independent second-rater labels (DataForge thesis)",
                "",
                "Dear [Name],",
                "",
                "I am collecting an independent set of relevance labels for my M.Sc. Data Science thesis",
                "(DataForge: semantic vs keyword job matching under hard constraints).",
                "",
                "Instrument (protocol DF-SR-2026-10):",
                "https://ritesh8303.github.io/dataforge/second_rater.html",
                "",
                "Please: (1) read the consent page, (2) enter your name, (3) grade each job–seeker pair 0–3,",
                "(4) review the table and submit. About 25–40 minutes. A JSON copy downloads for your records.",
                "",
                "Thank you for supporting this evaluation.",
                "",
                "Best regards,",
                "Ritesh Jadhav",
                "",
            ]
        ),
        encoding="utf-8",
    )
    (FINAL / "SECOND_RATER_PACK.md").write_text(
        "\n".join(
            [
                "# DataForge Second-Rater Instrument",
                "",
                f"**Protocol:** `{PROTOCOL_ID}` v{PROTOCOL_VERSION}",
                f"**Live URL:** https://ritesh8303.github.io/dataforge/second_rater.html",
                "",
                "Formal instrument: consent → rater ID → labeling → review table → submit.",
                f"Submissions email `{SUBMIT_EMAIL}` (FormSubmit) + local JSON archive.",
                "",
                f"Size: {len(pack)} profiles × {JOBS_PER_QUERY} jobs = {len(pack)*JOBS_PER_QUERY} judgments.",
                "",
            ]
        ),
        encoding="utf-8",
    )
    print(
        json.dumps(
            {
                "url": "https://ritesh8303.github.io/dataforge/second_rater.html",
                "protocol": PROTOCOL_ID,
                "version": PROTOCOL_VERSION,
                "taps": len(pack) * JOBS_PER_QUERY,
                "submit_email": SUBMIT_EMAIL,
                "wrote": [str(local), str(pages)],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
