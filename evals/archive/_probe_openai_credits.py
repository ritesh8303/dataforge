"""Probe OpenAI keys for credits without printing secrets."""
from __future__ import annotations

from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]


def load(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def main() -> int:
    files = [ROOT / "aws-keys-do-not-commit.txt", ROOT / ".env", ROOT / ".env.local"]
    pairs: list[tuple[str, str]] = []
    for f in files:
        d = load(f)
        if d.get("OPENAI_API_KEY"):
            pairs.append((f.name, d["OPENAI_API_KEY"]))
            print(f"found_in={f.name} len={len(d['OPENAI_API_KEY'])} prefix={d['OPENAI_API_KEY'][:8]}...")

    if not pairs:
        print("NO_KEYS_FOUND")
        return 2

    seen: set[str] = set()
    for src, key in pairs:
        if key in seen:
            print(f"skip_duplicate={src}")
            continue
        seen.add(key)
        r = requests.get(
            "https://api.openai.com/v1/models",
            headers={"Authorization": f"Bearer {key}"},
            timeout=30,
        )
        if r.status_code == 200:
            print(f"models_ok src={src} n={len(r.json().get('data', []))}")
        else:
            print(f"models_fail src={src} status={r.status_code} body={r.text[:200]}")
            continue
        er = requests.post(
            "https://api.openai.com/v1/embeddings",
            headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
            json={"model": "text-embedding-3-small", "input": "ping"},
            timeout=30,
        )
        print(f"embed_status={er.status_code} body={er.text[:250]}")
        if er.status_code == 200:
            dim = len(er.json()["data"][0]["embedding"])
            print(f"EMBED_OK dim={dim}")
            return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
