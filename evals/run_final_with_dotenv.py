"""Load .env if present (without printing secrets) and run final eval live."""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


def main() -> int:
    load_dotenv(ROOT / ".env")
    load_dotenv(ROOT / "aws-keys-do-not-commit.txt")
    has_openai = bool(os.environ.get("OPENAI_API_KEY"))
    print(f"OPENAI_API_KEY set: {has_openai}")
    cmd = [sys.executable, str(ROOT / "evals" / "run_final_matching_eval.py")]
    if has_openai:
        cmd.append("--live-embeddings")
        out = ROOT / "evals" / "results" / "final_matching_eval_live.json"
        cmd.extend(["--out", str(out)])
    else:
        print("No OpenAI key — writing offline smoke only.")
    # Pass env so child process sees loaded keys
    return subprocess.call(cmd, cwd=str(ROOT), env=os.environ.copy())


if __name__ == "__main__":
    raise SystemExit(main())
