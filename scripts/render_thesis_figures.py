"""Render thesis figures from eval JSON (requires matplotlib)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIG_DIR = ROOT / "thesis" / "legacy" / "latex" / "figures"
PACKAGING_PATH = ROOT / "evals" / "results" / "matching_eval_packaging.json"
CI_PATH = ROOT / "evals" / "results" / "matching_eval.json"


def _load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def render_rq3_bars(data: Path, out_path: Path, title_suffix: str = "") -> None:
    try:
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed; skip PNG render", file=sys.stderr)
        return

    payload = _load(data)
    av = payload["averages"]
    methods = ["bm25", "dense", "hybrid", "heuristic"]
    labels = ["BM25", "Dense", "Hybrid", "Heuristic"]
    values = [av[m]["ndcg@10"] for m in methods]
    colors = ["#94a3b8", "#2563eb", "#7c3aed", "#059669"]
    embedder = payload.get("embedder", "unknown")

    fig, ax = plt.subplots(figsize=(6.2, 4.2))
    bars = ax.bar(labels, values, color=colors, edgecolor="#333", linewidth=0.5)
    ax.set_ylabel("nDCG@10")
    ax.set_ylim(0, max(0.20, max(values) * 1.35))
    title = (
        f"RQ3 nDCG@10 ({payload['n_queries']}×{payload['n_jobs']}"
        f"{title_suffix})"
    )
    ax.set_title(title)
    ax.text(
        0.5,
        -0.14,
        f"Source: {data.name} · embedder: {embedder}",
        transform=ax.transAxes,
        ha="center",
        fontsize=8,
        color="#555",
    )
    for bar, val in zip(bars, values):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + 0.004,
            f"{val:.4f}",
            ha="center",
            va="bottom",
            fontsize=9,
        )
    fig.tight_layout()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=160, bbox_inches="tight")
    plt.close(fig)
    print(f"Wrote {out_path}")


def render_rq3_svg(data: Path, out_path: Path) -> None:
    """Lightweight SVG that does not require matplotlib."""
    payload = _load(data)
    av = payload["averages"]
    methods = [
        ("BM25", av["bm25"]["ndcg@10"], "#94a3b8"),
        ("Dense", av["dense"]["ndcg@10"], "#2563eb"),
        ("Hybrid", av["hybrid"]["ndcg@10"], "#7c3aed"),
        ("Heuristic", av["heuristic"]["ndcg@10"], "#059669"),
    ]
    y_max = 0.20
    axis_top, axis_bottom = 60, 260
    scale = (axis_bottom - axis_top) / y_max
    xs = [110, 200, 290, 380]
    embedder = payload.get("embedder", "unknown")
    subtitle = (
        f"{payload['n_queries']} queries × {payload['n_jobs']} jobs "
        f"({data.name}, {embedder})"
    )

    parts = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 520 320" '
        'font-family="Segoe UI, Arial, sans-serif" font-size="13">',
        '  <text x="260" y="28" text-anchor="middle" font-weight="600" font-size="15">'
        "RQ3: nDCG@10 by retrieval method</text>",
        f'  <text x="260" y="48" text-anchor="middle" fill="#555" font-size="11">{subtitle}</text>',
        '  <line x1="70" y1="260" x2="480" y2="260" stroke="#333" stroke-width="1"/>',
        '  <line x1="70" y1="60" x2="70" y2="260" stroke="#333" stroke-width="1"/>',
        '  <text x="40" y="165" text-anchor="middle" transform="rotate(-90 40 165)" fill="#444">nDCG@10</text>',
        '  <g fill="#666" font-size="10">',
    ]
    for i, tick in enumerate([0.00, 0.05, 0.10, 0.15, 0.20]):
        y = axis_bottom - tick * scale
        parts.append(f'    <line x1="68" y1="{y:.1f}" x2="480" y2="{y:.1f}" stroke="#eee"/>')
        parts.append(f'    <text x="62" y="{y + 4:.1f}" text-anchor="end">{tick:.2f}</text>')
    parts.append("  </g>")

    for x, (label, val, color) in zip(xs, methods):
        h = val * scale
        y = axis_bottom - h
        weight = ' font-weight="600"' if label == "Dense" else ""
        parts.append(f'  <rect x="{x}" y="{y:.1f}" width="60" height="{h:.1f}" fill="{color}"/>')
        parts.append(
            f'  <text x="{x + 30}" y="{y - 6:.1f}" text-anchor="middle" font-size="11"{weight}>'
            f"{val:.4f}</text>"
        )
        parts.append(f'  <text x="{x + 30}" y="278" text-anchor="middle">{label}</text>')

    parts.append("</svg>")
    out_path.write_text("\n".join(parts) + "\n", encoding="utf-8")
    print(f"Wrote {out_path}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--source",
        choices=["packaging", "ci"],
        default="packaging",
        help="Which matching JSON to plot (default: live packaging)",
    )
    args = parser.parse_args()
    src = PACKAGING_PATH if args.source == "packaging" else CI_PATH
    if not src.exists():
        print(f"Missing {src}; run matching eval first", file=sys.stderr)
        return 1

    suffix = ", live OpenAI embed" if args.source == "packaging" else ", CI local tf-idf"
    render_rq3_bars(src, FIG_DIR / "rq3_bars.png", title_suffix=suffix)
    render_rq3_svg(src, FIG_DIR / "rq3_comparison.svg")

    # Keep Overleaf pack copies in sync when present
    for alt in (
        ROOT / "thesis" / "legacy" / "_archive" / "overleaf_pack" / "figures",
        ROOT / "thesis" / "legacy" / "dist" / "ue_thesis_overleaf" / "figures",
    ):
        if alt.exists() or (alt.parent.exists()):
            alt.mkdir(parents=True, exist_ok=True)
            for name in ("rq3_bars.png", "rq3_comparison.svg"):
                src_f = FIG_DIR / name
                if src_f.exists():
                    (alt / name).write_bytes(src_f.read_bytes())
                    print(f"Synced {alt / name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
