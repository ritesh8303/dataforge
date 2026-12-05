"""v3 step 1b: clean the frozen snapshot before ranking.

    python -m evals.v3.v3_fix_snapshot --clean      # offline: strip HTML, keep paragraphs/bullets
    python -m evals.v3.v3_fix_snapshot --refetch    # online: replace adverts cut at 5,000 chars

Himalayas, Jobicy and Remotive ingest store only description[:5000]; those texts end
mid-sentence. --refetch fetches the full advert or swaps in a complete job from the same
bucket. The original file is kept as jobs_snapshot_v3_before_fix.json.
"""
from __future__ import annotations

import argparse
import json
import random
import re
import sys
from html import unescape
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
V3 = ROOT / "evals" / "data" / "v3"
SNAP = V3 / "jobs_snapshot_v3.json"
CAPS = {300, 4000, 5000}

_BLOCK = re.compile(r"<\s*(br|/p|p|/div|div|/li|/ul|/ol|/h\d|h\d|/tr|tr)\b[^>]*>", re.I)
_LI = re.compile(r"<\s*li\b[^>]*>", re.I)
_TAG = re.compile(r"<[^>]+>")
_SCRIPT = re.compile(r"<(script|style)\b.*?</\1>", re.I | re.S)


def clean_text(s: str) -> str:
    """HTML -> readable plain text with paragraphs and bullets kept."""
    if not s:
        return s
    t = unescape(s) if re.search(r"&(#\d+|[a-z]+);", s) else s
    if re.search(r"<[a-z/][^>]*>", t, re.I):
        t = _SCRIPT.sub(" ", t)
        t = _LI.sub("\n• ", t)
        t = _BLOCK.sub("\n", t)
        t = _TAG.sub(" ", t)
        t = unescape(t)
    t = t.replace("\xa0", " ")
    lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in t.splitlines()]
    out, blank = [], 0
    for ln in lines:
        if ln in ("", "•"):
            blank += 1
            if blank == 1 and out:
                out.append("")
            continue
        blank = 0
        out.append(ln)
    return "\n".join(out).strip()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--clean", action="store_true")
    ap.add_argument("--refetch", action="store_true")
    args = ap.parse_args()
    jobs = json.loads(SNAP.read_text(encoding="utf-8"))
    backup = V3 / "jobs_snapshot_v3_before_fix.json"
    if not backup.exists():
        backup.write_text(SNAP.read_text(encoding="utf-8"), encoding="utf-8")
    log = {}

    if args.refetch:
        from evals.v3.v3_build_snapshot import BUCKETS, DATA_RE, blob, complete
        from evals.enrich_snapshot_descriptions import extract_full

        raw = json.loads((V3 / "live_all_jobs_raw_v3.json").read_text(encoding="utf-8"))
        in_snap = {j["job_id"] for j in jobs}
        rng = random.Random(20261206)
        fixed, swapped = [], []
        for k, j in enumerate(jobs):
            if len(j["description"]) not in CAPS:
                continue
            text, how = (None, "")
            try:
                text, how = extract_full(j["job_url"]) if j["job_url"] else (None, "")
            except Exception:
                pass
            if text and len(text) > len(j["description"]) and len(text) not in CAPS:
                jobs[k] = {**j, "description": text, "description_source": f"refetch_{how}", "description_len": len(text)}
                fixed.append(j["job_id"])
                continue
            pat = dict((n, p) for n, p, _ in BUCKETS).get(j["bucket"], r".")
            cands = [c for c in raw if c["job_id"] not in in_snap and DATA_RE.search(blob(c)) and re.search(pat, blob(c), re.I)
                     and c.get("source") not in ("himalayas", "jobicy", "remotive")]
            rng.shuffle(cands)
            for c in cands[:40]:
                res = complete(c)
                if res and len(res["description"]) not in CAPS:
                    jobs[k] = {**res, "bucket": j["bucket"], "replaced": j["job_id"]}
                    in_snap.add(res["job_id"])
                    swapped.append((j["job_id"], res["job_id"]))
                    break
        log["refetched"] = fixed
        log["swapped"] = swapped
        log["still_capped"] = [j["job_id"] for j in jobs if len(j["description"]) in CAPS]

    if args.clean or args.refetch:
        n = 0
        for j in jobs:
            new = clean_text(j["description"])
            if new != j["description"]:
                n += 1
            j["description"] = new
            j["description_len"] = len(new)
            j["title"] = clean_text(j["title"])
        log["cleaned"] = n
        log["with_tags_left"] = sum(1 for j in jobs if re.search(r"<(p|li|ul|br|div|strong|span)[ >/]", j["description"], re.I))
        log["shorter_than_800"] = sum(1 for j in jobs if len(j["description"]) < 800)

    SNAP.write_text(json.dumps(jobs, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    meta_p = V3 / "jobs_snapshot_v3_meta.json"
    meta = json.loads(meta_p.read_text(encoding="utf-8"))
    meta.setdefault("fixes", []).append(log)
    meta_p.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps(log, indent=2))
    return 0 if not log.get("still_capped") else 1


if __name__ == "__main__":
    raise SystemExit(main())
