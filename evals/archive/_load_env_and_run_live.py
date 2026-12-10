"""Load API key from common local files and run live final matching eval."""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _parse_env_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key:
            out[key] = val
    return out


def main() -> int:
    candidates = [
        ROOT / ".env",
        ROOT / ".env.local",
        ROOT / "aws-keys-do-not-commit.txt",
    ]
    loaded_from = None
    for path in candidates:
        data = _parse_env_file(path)
        if not data:
            continue
        for k, v in data.items():
            if v and k not in os.environ:
                os.environ[k] = v
        # common aliases
        if "OPENAI_API_KEY" not in os.environ:
            for alt in ("OPENAI_KEY", "openai_api_key", "OPENAI_TOKEN"):
                if data.get(alt):
                    os.environ["OPENAI_API_KEY"] = data[alt]
                    break
        if os.environ.get("OPENAI_API_KEY"):
            loaded_from = str(path.name)
            break

    key = os.environ.get("OPENAI_API_KEY", "")
    print(f"key_present={bool(key)} key_len={len(key)} loaded_from={loaded_from}")
    if not key:
        print("ERROR: OPENAI_API_KEY still not found. Checked:", [p.name for p in candidates if p.exists()])
        return 2

    out = ROOT / "evals" / "results" / "final_matching_eval_live.json"
    cmd = [
        sys.executable,
        str(ROOT / "evals" / "run_final_matching_eval.py"),
        "--live-embeddings",
        "--out",
        str(out),
    ]
    return subprocess.call(cmd, cwd=str(ROOT), env=os.environ.copy())


if __name__ == "__main__":
    raise SystemExit(main())
