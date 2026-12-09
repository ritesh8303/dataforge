"""LLM judge for the 359-pair supervisor set, using the FROZEN v1.0 grading criteria.

    python -m evals.v3.v3_sup_judge --test                 # one tiny call: proves key + model work
    python -m evals.v3.v3_sup_judge --estimate             # token count and cost estimate, no grading
    python -m evals.v3.v3_sup_judge --limit 5              # pilot: grade the first 5 items only
    python -m evals.v3.v3_sup_judge                        # grade all 359 (resumable; rerun retries failures)

Provider: --provider openai    (default, as in the frozen criteria; OPENAI_API_KEY; model gpt-4o-2024-08-06)
          --provider anthropic (ANTHROPIC_API_KEY; model claude-opus-5-5)
          --model overrides the model id. Whatever runs is recorded in llm_judge_meta.json.

Design, as fixed in the criteria doc (section "LLM judge prompt"):
- System message = the three rule sections, word for word (criteria_v1.0_rules.md).
- User message = "CANDIDATE QUERY:\\n{query_text}\\n\\nJOB AD:\\n{job_text}"; the job text is the same
  title / company / location / ad text the human graders see. No truncation.
- One pair per call; JSON enforced with structured outputs; "reason" is the first field.
- Pinned model id. Temperature 0 where the model allows it (OpenAI); Claude Opus 5.5 does not accept
  temperature, so it runs at its default reasoning setting (effort not set = default), as the doc allows.
- Blind: the judge sees no method, rank, score, query id or job id.

Output goes to evals/data/v3_supervisor/llm_hidden/ (kept apart from human grades):
  grades_llm.csv   same columns as the grading-page export, grader = "llm:<model>"
  llm_raw.jsonl    one line per call (raw JSON, usage), the cache that makes reruns resume
  llm_judge_meta.json  model, provider, settings, date range, tokens, cost
Do not open grades_llm.csv until both human exports exist.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
SUP = ROOT / "evals" / "data" / "v3_supervisor"
OUT = SUP / "llm_hidden"
RULES = SUP / "criteria_v1.0_rules.md"
SHEET = SUP / "grading_sheet_blind.csv"

DEFAULT_MODEL = {"anthropic": "claude-opus-5-5", "openai": "gpt-4o-2024-08-06"}
# USD per 1M tokens (input, output, cache read). Check the provider pricing page before reporting.
PRICES = {
    "claude-opus-5-5": (4.00, 20.00, 0.40),
    "claude-sonnet-5-5": (2.00, 10.00, 0.10),
    "gpt-4o-2024-08-06": (2.50, 10.00, 1.25),
}

SYSTEM_HEAD = ("You grade how relevant a job ad is for a job seeker. Use only the rules below and only the text "
               "you are given. Do not assume facts that are not stated.\n\n")
SYSTEM_TAIL = ("\n\nFollow the grading steps in order. Check hard requirements before role fit. When a case sits "
               "between two adjacent grades, choose the lower one.\n\nReturn only JSON that matches the schema.")

GRADES = ["0", "1", "2", "3", "ungradable"]
BLOCKERS = ["none", "language", "visa", "licence", "location"]
SCHEMA = {
    "type": "object",
    "properties": {
        "reason": {"type": "string", "description": "one sentence, written before the grade"},
        "blocker": {"type": "string", "enum": BLOCKERS},
        "unknown_flag": {"type": "boolean"},
        "implicit_language": {"type": "boolean"},
        "grade": {"type": "string", "enum": GRADES},
    },
    "required": ["reason", "blocker", "unknown_flag", "implicit_language", "grade"],
    "additionalProperties": False,
}
COLS = ["item", "query_label", "grader", "grade", "blocker", "unknown_flag", "implicit_language", "reason", "graded_at"]


def system_prompt() -> str:
    return SYSTEM_HEAD + RULES.read_text(encoding="utf-8").strip() + SYSTEM_TAIL


def user_prompt(row: dict) -> str:
    job = (f"Title: {row['job_title']}\nCompany: {row['company']}\nLocation: {row['location']}\n\n"
           f"{row['job_ad_text']}")
    return f"CANDIDATE QUERY:\n{row['query_text']}\n\nJOB AD:\n{job}"


def validate(obj: dict) -> dict:
    g = str(obj["grade"]).strip().lower()
    assert g in GRADES, g
    b = str(obj["blocker"]).strip().lower()
    assert b in BLOCKERS, b
    if b != "none" and g != "0":  # a blocker forces 0 under step 1; keep the model's answer but note it
        obj["_note"] = "blocker_without_zero"
    return {"reason": str(obj["reason"]).strip(), "blocker": b, "unknown_flag": bool(obj["unknown_flag"]),
            "implicit_language": bool(obj["implicit_language"]), "grade": g, **({"_note": obj["_note"]} if "_note" in obj else {})}


# ---------------------------------------------------------------- providers
class Anthropic:
    def __init__(self, model: str):
        import anthropic

        self.mod = anthropic
        self.client = anthropic.Anthropic(max_retries=6)
        self.model = model
        self.settings = {"thinking": "adaptive (model default)", "effort": "default (not set)",
                         "temperature": "not accepted by this model", "structured_output": "output_config.format json_schema",
                         "fallbacks": "off (one pinned judge model)"}

    def _req(self, sys_text: str, user: str) -> dict:
        return dict(model=self.model, max_tokens=16000,
                    system=[{"type": "text", "text": sys_text, "cache_control": {"type": "ephemeral"}}],
                    messages=[{"role": "user", "content": user}],
                    output_config={"format": {"type": "json_schema", "schema": SCHEMA}})

    def call(self, sys_text: str, user: str) -> tuple[dict | None, dict, str]:
        try:
            r = self.client.messages.create(**self._req(sys_text, user))
        except self.mod.AuthenticationError:
            raise SystemExit("Anthropic rejected the key (401). Check ANTHROPIC_API_KEY in .env. Stopping.")
        except self.mod.PermissionDeniedError as e:
            raise SystemExit(f"Anthropic permission error (403): {e.message}. Stopping.")
        u = r.usage
        usage = {"in": u.input_tokens, "out": u.output_tokens,
                 "cache_read": u.cache_read_input_tokens or 0, "cache_write": u.cache_creation_input_tokens or 0,
                 "model_served": r.model, "stop": r.stop_reason, "request_id": r._request_id}
        if r.stop_reason != "end_turn":
            return None, usage, f"stop_reason={r.stop_reason}"
        text = next((b.text for b in r.content if b.type == "text"), "")
        return json.loads(text), usage, ""

    def count(self, sys_text: str, user: str) -> int:
        req = self._req(sys_text, user)
        req.pop("max_tokens")
        return self.client.messages.count_tokens(**req).input_tokens

    def test(self) -> str:
        r = self.client.messages.create(model=self.model, max_tokens=200, output_config={"effort": "low"},
                                        messages=[{"role": "user", "content": "Reply with the word ok."}])
        return f"HTTP 200, served by {r.model}"


class OpenAI:
    def __init__(self, model: str):
        import requests

        self.rq = requests
        self.key = os.environ["OPENAI_API_KEY"]
        self.model = model
        self.settings = {"temperature": 0, "structured_output": "response_format json_schema strict"}

    def _post(self, body: dict) -> dict:
        for attempt in range(6):
            r = self.rq.post("https://api.openai.com/v1/chat/completions",
                             headers={"Authorization": f"Bearer {self.key}"}, json=body, timeout=180)
            if r.status_code in (401, 403):
                raise SystemExit(f"OpenAI auth error {r.status_code}: check OPENAI_API_KEY in .env. Stopping.")
            if r.status_code == 200:
                return r.json()
            time.sleep(3 * (attempt + 1))
        raise RuntimeError(f"OpenAI HTTP {r.status_code}")

    def call(self, sys_text: str, user: str):
        d = self._post({"model": self.model, "temperature": 0,
                        "response_format": {"type": "json_schema", "json_schema": {"name": "grade", "strict": True, "schema": SCHEMA}},
                        "messages": [{"role": "system", "content": sys_text}, {"role": "user", "content": user}]})
        u = d.get("usage", {})
        usage = {"in": u.get("prompt_tokens", 0), "out": u.get("completion_tokens", 0),
                 "cache_read": (u.get("prompt_tokens_details") or {}).get("cached_tokens", 0), "cache_write": 0,
                 "model_served": d.get("model"), "stop": d["choices"][0].get("finish_reason")}
        return json.loads(d["choices"][0]["message"]["content"]), usage, ""

    def count(self, sys_text: str, user: str) -> int:
        return (len(sys_text) + len(user)) // 4  # rough; OpenAI has no free count endpoint here

    def test(self) -> str:
        d = self._post({"model": self.model, "max_tokens": 5, "messages": [{"role": "user", "content": "Reply with the word ok."}]})
        return f"HTTP 200, served by {d.get('model')}"


# ---------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--provider", choices=["anthropic", "openai"], default="openai")
    ap.add_argument("--model")
    ap.add_argument("--test", action="store_true")
    ap.add_argument("--estimate", action="store_true")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--workers", type=int, default=4)
    a = ap.parse_args()

    from evals.v3.v3_rankings import _load_dotenv

    _load_dotenv()
    keyvar = "ANTHROPIC_API_KEY" if a.provider == "anthropic" else "OPENAI_API_KEY"
    if not os.environ.get(keyvar):
        raise SystemExit(f"{keyvar} missing in .env")
    model = a.model or DEFAULT_MODEL[a.provider]
    prov = Anthropic(model) if a.provider == "anthropic" else OpenAI(model)
    if a.test:
        print(f"Key test, {a.provider} {model}: {prov.test()}")
        return 0

    sys_text = system_prompt()
    rows = list(csv.DictReader(SHEET.open(encoding="utf-8-sig")))
    assert len(rows) == 359, len(rows)
    if a.limit:
        rows = rows[: a.limit]

    if a.estimate:
        n_sys = prov.count(sys_text, "x")
        tin = sum(prov.count(sys_text, user_prompt(r)) for r in rows)
        pin, pout, pcache = PRICES.get(model, (None, None, None))
        out_guess = 900 * len(rows)  # JSON + adaptive thinking; replaced by measured numbers after a pilot
        print(f"{len(rows)} pairs, input {tin:,} tokens (system part {n_sys:,} per call), output guess {out_guess:,}")
        if pin:
            hi = tin / 1e6 * pin + out_guess / 1e6 * pout
            lo = (tin - n_sys * (len(rows) - 1)) / 1e6 * pin + n_sys * (len(rows) - 1) / 1e6 * pcache + out_guess / 1e6 * pout
            print(f"Estimated cost {model}: ${lo:.2f} (system prompt cached) to ${hi:.2f} (no cache hits)")
        return 0

    OUT.mkdir(exist_ok=True)
    raw_p = OUT / "llm_raw.jsonl"
    done: dict[str, dict] = {}
    if raw_p.exists():
        for line in raw_p.read_text(encoding="utf-8").splitlines():
            rec = json.loads(line)
            if rec.get("model") == model and rec.get("parsed"):
                done[rec["item"]] = rec
    other = {json.loads(l).get("model") for l in raw_p.read_text(encoding="utf-8").splitlines()} - {model} if raw_p.exists() else set()
    if other:
        print(f"Note: llm_raw.jsonl also holds calls from {sorted(other)}; only {model} calls are used.")
    todo = [r for r in rows if r["item"] not in done]
    print(f"{len(rows)} pairs, {len(todo)} to grade with {a.provider} {model}")
    lock = threading.Lock()

    def one(r: dict):
        t0 = datetime.now(timezone.utc).isoformat()
        try:
            obj, usage, err = prov.call(sys_text, user_prompt(r))
            parsed = validate(obj) if obj else None
        except SystemExit:
            raise
        except Exception as e:  # noqa: BLE001
            obj, usage, err, parsed = None, {}, f"{type(e).__name__}: {e}", None
        rec = {"item": r["item"], "model": model, "provider": a.provider, "at": t0, "raw": obj,
               "parsed": parsed, "usage": usage, "error": err}
        with lock:
            with raw_p.open("a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        return rec

    n = 0
    with ThreadPoolExecutor(a.workers) as ex:
        for rec in ex.map(one, todo):
            n += 1
            if rec["parsed"]:
                done[rec["item"]] = rec
            else:
                print(f"  {rec['item']} failed: {rec['error']}")
            if n % 25 == 0:
                print(f"  {n}/{len(todo)}")

    # write grades in page-export format, sheet order
    with (OUT / "grades_llm.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, COLS)
        w.writeheader()
        for r in rows:
            rec = done.get(r["item"])
            if not rec:
                continue
            p = rec["parsed"]
            w.writerow({"item": r["item"], "query_label": r["query_label"], "grader": f"llm:{model}",
                        "grade": p["grade"], "blocker": p["blocker"], "unknown_flag": "yes" if p["unknown_flag"] else "no",
                        "implicit_language": "yes" if p["implicit_language"] else "no", "reason": p["reason"],
                        "graded_at": rec["at"]})
    recs = [done[r["item"]] for r in rows if r["item"] in done]
    tot = {k: sum(x["usage"].get(k, 0) for x in recs) for k in ("in", "out", "cache_read", "cache_write")}
    pin, pout, pcache = PRICES.get(model, (None, None, None))
    cost = None
    if pin:
        uncached = tot["in"] - (tot["cache_read"] if a.provider == "openai" else 0)  # OpenAI prompt_tokens include cached
        cost = round(uncached / 1e6 * pin + tot["cache_write"] / 1e6 * pin * 1.25 + tot["cache_read"] / 1e6 * pcache
                     + tot["out"] / 1e6 * pout, 2)
    meta = {
        "criteria": "v1.0 (frozen 6 Dec 2026)", "rules_sha256": hashlib.sha256(RULES.read_bytes()).hexdigest(),
        "system_prompt_sha256": hashlib.sha256(sys_text.encode()).hexdigest(),
        "sheet_sha256": hashlib.sha256(SHEET.read_bytes()).hexdigest(),
        "provider": a.provider, "model": model, "models_served": sorted({x["usage"].get("model_served") or "" for x in recs}),
        "settings": prov.settings, "one_pair_per_call": True, "pairs": len(rows), "graded": len(recs),
        "failed": len(rows) - len(recs), "notes_blocker_without_zero": sum(1 for x in recs if x["parsed"].get("_note")),
        "date_range_utc": [min(x["at"] for x in recs), max(x["at"] for x in recs)] if recs else None,
        "tokens": tot, "cost_usd_estimate": cost,
    }
    (OUT / "llm_judge_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps({k: meta[k] for k in ("model", "graded", "failed", "tokens", "cost_usd_estimate")}))
    print("Grades are in llm_hidden/. Do not open them before both human exports exist. Rerun to retry failures.")
    return 0 if meta["failed"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
