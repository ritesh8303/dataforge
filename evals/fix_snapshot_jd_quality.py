"""Repair junk / board-chrome job descriptions in the frozen snapshot."""

from __future__ import annotations

import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path

from enrich_snapshot_descriptions import extract_full, plain_from_html

FINAL = Path(__file__).resolve().parent / "data" / "final"
SNAPSHOT = FINAL / "jobs_snapshot.json"
META = FINAL / "jobs_snapshot_jd_fix_meta.json"

_JUNK_RE = re.compile(
    r"(?i)("
    r"Current openings at Wolt|WoltSearch\d*|PRO highlights your strongest|"
    r"Arbeitnow is now in the UK|Dismiss Close menu|Close menu Popular Locations|"
    r"Popular Locations Categories|Search\d+ jobs|Jobs by Locations Locations|"
    r"Rate us on Google Privacy Terms Imprint"
    r")"
)
_CHROME_HEAD_RE = re.compile(
    r"(?i)(Close menu|Popular Locations|Popular Jobs|Categories Blog|All rights reserved|"
    r"Cookie Settings|Skip to main content)"
)
_ROLE_START_RE = re.compile(
    r"(?i)\b("
    r"about the role|the role|responsibilities|requirements|qualifications|"
    r"what you.?ll|you will|we are (?:looking|seeking|hiring)|is seeking|"
    r"your profile|job description|aufgaben|anforderungen|voraussetzungen|"
    r"wir (?:suchen|erwarten)|dein profil|deine rolle"
    r")\b"
)


def looks_junk(text: str) -> bool:
    if not text or len(text) < 400:
        return True
    if _JUNK_RE.search(text[:2500]):
        # board chrome at start / middle of listing pages
        if _ROLE_START_RE.search(text) and len(text) > 2500:
            # maybe salvageable — still junk if chrome dominates head
            head = text[:900]
            if _JUNK_RE.search(head) or _CHROME_HEAD_RE.search(head):
                return True
        else:
            return True
    # high glue density often means broken scrape
    glue = len(re.findall(r"[a-zäöüß][A-ZÄÖÜ]", text))
    if glue >= 80 and len(text) < 8000:
        return True
    return False


def salvage_text(text: str) -> str:
    """Drop job-board chrome wrappers when a real role body follows."""
    if not text:
        return ""
    # Prefer cutting at first solid role marker after chrome.
    if _CHROME_HEAD_RE.search(text[:1200]) or _JUNK_RE.search(text[:1200]):
        for m in _ROLE_START_RE.finditer(text):
            if m.start() > 80:
                cand = text[m.start() :].strip()
                if len(cand) >= 400 and not _JUNK_RE.search(cand[:400]):
                    text = cand
                    break
        # Title-ish salvage: "... Junior Business Data Analyst PIX4D is seeking"
        m2 = re.search(
            r"(?i)((?:PIX4D|SumUp|Wolt|HelloFresh|Doctolib|Raisin|Twilio|Datafold|"
            r"Palantir|Affirm|Grafana|Figma|Nebius|Jupus).{0,80}(?:is seeking|is hiring|"
            r"we are looking|about the role|the role))",
            text,
        )
        if m2 and m2.start() > 40:
            cand = text[m2.start() :].strip()
            if len(cand) >= 400:
                text = cand
    # Space repairs for glued tokens from HTML stripping
    text = re.sub(r"([a-zäöüß])([A-ZÄÖÜ])", r"\1 \2", text)
    text = re.sub(r"([.!?;:])([A-Za-zÄÖÜäöüß])", r"\1 \2", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def main() -> int:
    jobs = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
    stats = {
        "started": datetime.now(tz=timezone.utc).isoformat(),
        "n": len(jobs),
        "refetched": 0,
        "salvaged": 0,
        "still_junk": 0,
        "ok_already": 0,
        "details": [],
    }

    for i, job in enumerate(jobs, 1):
        old = job.get("description") or ""
        title = (job.get("title") or "")[:48]
        if not looks_junk(old):
            # still apply light space salvage for display quality
            fixed = salvage_text(old)
            if fixed != old and len(fixed) >= 400:
                job["description"] = fixed
                job["description_source"] = (job.get("description_source") or "") + "+space_fix"
                stats["salvaged"] += 1
            else:
                stats["ok_already"] += 1
            continue

        url = (job.get("job_url") or "").strip()
        new_text = None
        source = None
        if url:
            print(f"[{i}/{len(jobs)}] REFETCH junk → {title}")
            try:
                new_text, source = extract_full(url)
            except Exception as e:
                new_text, source = None, f"err_{type(e).__name__}"
            time.sleep(0.35)

        if new_text and len(new_text) >= 400 and not looks_junk(new_text):
            job["description"] = salvage_text(new_text)
            job["description_source"] = f"jd_fix_{source}"
            stats["refetched"] += 1
            stats["details"].append({"job_id": job.get("job_id"), "action": "refetch", "source": source, "len": len(job["description"])})
            print(f"  OK refetch len={len(job['description'])} via {source}")
            continue

        salvaged = salvage_text(old)
        if salvaged and len(salvaged) >= 400 and not looks_junk(salvaged):
            job["description"] = salvaged
            job["description_source"] = "jd_fix_salvage"
            stats["salvaged"] += 1
            stats["details"].append({"job_id": job.get("job_id"), "action": "salvage", "len": len(salvaged)})
            print(f"  OK salvage len={len(salvaged)} {title}")
            continue

        # Mark unusable for pack builders
        job["jd_unusable"] = True
        stats["still_junk"] += 1
        stats["details"].append({"job_id": job.get("job_id"), "action": "unusable", "title": title})
        print(f"  STILL JUNK {title}")

    SNAPSHOT.write_text(json.dumps(jobs, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    stats["finished"] = datetime.now(tz=timezone.utc).isoformat()
    META.write_text(json.dumps(stats, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: stats[k] for k in ("n", "refetched", "salvaged", "still_junk", "ok_already")}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
