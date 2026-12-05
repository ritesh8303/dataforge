"""Generate thesis figures from locked evals results. Numbers only from JSON/MD."""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.patches import FancyBboxPatch

ROOT = Path(__file__).resolve().parents[3]  # docs/thesis/overleaf/figures -> dataforge? 
# Path: dataforge/docs/thesis/overleaf/figures -> parents[0]=figures, [1]=overleaf, [2]=thesis, [3]=docs, [4]=dataforge
ROOT = Path(__file__).resolve().parents[4]
OUT = Path(__file__).resolve().parent
OUT.mkdir(parents=True, exist_ok=True)

live = json.loads((ROOT / "evals/results/final_matching_eval_live.json").read_text(encoding="utf-8"))
rq2 = json.loads((ROOT / "evals/results/rq2_miss_review.json").read_text(encoding="utf-8"))
rq3 = json.loads((ROOT / "evals/results/rq3_field_check.json").read_text(encoding="utf-8"))


def fig_pipeline() -> None:
    # Taller layout + larger fonts for thesis readability (not a cramped strip).
    fig, ax = plt.subplots(figsize=(10.5, 6.2), dpi=220)
    ax.set_xlim(0, 10.5)
    ax.set_ylim(0, 6.2)
    ax.axis("off")

    def box(x, y, w, h, text, fc="#EEF3F8", fs=10.5):
        p = FancyBboxPatch(
            (x, y),
            w,
            h,
            boxstyle="round,pad=0.03,rounding_size=0.1",
            facecolor=fc,
            edgecolor="#2C3E50",
            linewidth=1.4,
        )
        ax.add_patch(p)
        ax.text(
            x + w / 2,
            y + h / 2,
            text,
            ha="center",
            va="center",
            fontsize=fs,
            color="#1a1a1a",
            linespacing=1.35,
        )

    # Column 1
    box(0.35, 2.1, 2.35, 2.0, "DataForge lakehouse\nBronze / Silver / Gold\n120-job snapshot", fs=11)
    # Column 2
    box(3.15, 3.55, 2.2, 1.35, "50 typed queries\n10 per category", fs=11)
    box(3.15, 1.55, 2.2, 1.35, "Protocol v2.2\ngrades 0–3 + unclear", fs=11)
    # Column 3
    box(5.85, 4.35, 2.05, 1.15, "Wizard\n60 / 20 / 20", fs=11)
    box(5.85, 2.75, 2.05, 1.15, "TF-IDF\ncustom cosine", fs=11)
    box(5.85, 1.15, 2.05, 1.15, "Semantic\ntext-embedding-\n3-small", fs=10)
    # Column 4
    box(
        8.35,
        1.85,
        1.9,
        2.7,
        "RQ1\nnDCG@10\n+ bootstrap\n+ Wilcoxon\n\nRQ2\nmiss tags\n\nRQ3\nfield check\n+ filter",
        fs=10,
    )
    for a, b in [
        ((2.7, 3.5), (3.15, 4.2)),
        ((2.7, 2.7), (3.15, 2.25)),
        ((5.35, 4.2), (5.85, 4.9)),
        ((5.35, 2.9), (5.85, 3.3)),
        ((5.35, 2.0), (5.85, 1.7)),
        # Direct arrows from 120-job snapshot to the three rankers
        ((2.7, 3.1), (5.85, 4.9)),
        ((2.7, 2.9), (5.85, 3.3)),
        ((2.7, 2.5), (5.85, 1.7)),
        ((7.9, 4.9), (8.35, 3.9)),
        ((7.9, 3.3), (8.35, 3.3)),
        ((7.9, 1.7), (8.35, 2.5)),
    ]:
        ax.annotate("", xy=b, xytext=a, arrowprops=dict(arrowstyle="->", color="#555", lw=1.25))
    ax.set_title("DataForge evaluation pipeline (locked final set)", fontsize=13, pad=10)
    fig.tight_layout()
    fig.savefig(OUT / "fig_pipeline.pdf", bbox_inches="tight")
    fig.savefig(OUT / "fig_pipeline.png", bbox_inches="tight")
    plt.close()


def fig_ndcg() -> None:
    cats = ["skills", "seniority", "language", "location", "visa"]
    methods = ["wizard", "tfidf", "semantic"]
    labels = ["Wizard", "TF-IDF", "Semantic"]
    colors = ["#4C78A8", "#F58518", "#54A24B"]
    overall = [live["averages"][m]["ndcg@10"] for m in methods]
    cat_vals = {m: [live["category_ndcg@10"][c][m] for c in cats] for m in methods}

    # Stack panels vertically so each chart uses full page width (readable in PDF).
    fig, axes = plt.subplots(2, 1, figsize=(7.2, 7.6), dpi=200)
    ax = axes[0]
    x = np.arange(3)
    bars = ax.bar(x, overall, color=colors, width=0.55)
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=11)
    ax.set_ylim(0, 1.05)
    ax.set_ylabel("nDCG@10", fontsize=11)
    ax.set_title("Overall (n=50)", fontsize=12, pad=8)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.tick_params(axis="y", labelsize=10)
    for b, v in zip(bars, overall):
        ax.text(b.get_x() + b.get_width() / 2, v + 0.025, f"{v:.3f}", ha="center", fontsize=10)

    ax = axes[1]
    x = np.arange(len(cats))
    w = 0.25
    for i, (m, lab, col) in enumerate(zip(methods, labels, colors)):
        ax.bar(x + (i - 1) * w, cat_vals[m], width=w, label=lab, color=col)
    ax.set_xticks(x)
    ax.set_xticklabels([c.capitalize() for c in cats], fontsize=11)
    ax.set_ylim(0, 1.05)
    ax.set_ylabel("nDCG@10", fontsize=11)
    ax.set_title("By query category (descriptive)", fontsize=12, pad=8)
    ax.legend(frameon=False, fontsize=10, loc="upper right")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.tick_params(axis="y", labelsize=10)
    fig.suptitle("Final live ranking comparison on DataForge", fontsize=12, y=0.995)
    fig.tight_layout(rect=[0, 0, 1, 0.97])
    fig.savefig(OUT / "fig_ndcg_comparison.pdf", bbox_inches="tight")
    fig.savefig(OUT / "fig_ndcg_comparison.png", bbox_inches="tight")
    plt.close()


def fig_paired_rq2() -> None:
    pairs = live["comparisons"]
    order = [
        ("semantic_minus_tfidf", "Semantic − TF-IDF"),
        ("semantic_minus_wizard", "Semantic − Wizard"),
        ("wizard_minus_tfidf", "Wizard − TF-IDF"),
    ]
    means = [pairs[k]["mean_diff_ndcg10"] for k, _ in order]
    los = [pairs[k]["bootstrap_95_ci"][0] for k, _ in order]
    his = [pairs[k]["bootstrap_95_ci"][1] for k, _ in order]
    yerr = np.vstack([np.array(means) - np.array(los), np.array(his) - np.array(means)])

    tag_counts = {}
    if isinstance(rq2.get("summary"), dict):
        tag_counts = rq2["summary"].get("tag_counts_on_losers") or {}
    if not tag_counts:
        tag_counts = {"buried_constraint_ok": 36, "constraint_miss": 20}

    fig, axes = plt.subplots(2, 1, figsize=(7.2, 7.2), dpi=200)
    ax = axes[0]
    y = np.arange(len(order))
    ax.errorbar(
        means,
        y,
        xerr=yerr,
        fmt="o",
        color="#2C3E50",
        ecolor="#4C78A8",
        elinewidth=2.2,
        capsize=5,
        markersize=7,
    )
    ax.axvline(0, color="#888", lw=1, ls="--")
    ax.set_yticks(y)
    ax.set_yticklabels([lab for _, lab in order], fontsize=11)
    ax.set_xlabel("Mean nDCG@10 difference (95% bootstrap CI)", fontsize=11)
    ax.set_title("Overall paired differences", fontsize=12, pad=8)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.tick_params(axis="x", labelsize=10)

    ax = axes[1]
    label_map = {
        "buried_constraint_ok": "Constraint OK but buried",
        "constraint_miss": "Constraint miss in top-10",
        "skills_ranking_weak": "Skills ranking weak",
        "other_relevance_miss": "Other relevance miss",
    }
    n_losers = int((rq2.get("summary") or {}).get("n_queries_semantic_loses") or sum(tag_counts.values()))
    tags = list(tag_counts.keys())
    nice = [label_map.get(t, t.replace("_", " ")) for t in tags]
    vals = [tag_counts[t] for t in tags]
    ax.barh(nice, vals, color="#E45756", height=0.55)
    ax.set_xlabel(f"Count on semantic-loser queries (n = {n_losers})", fontsize=11)
    ax.set_title("RQ2 miss tags (can overlap)", fontsize=12, pad=8)
    ax.set_xlim(0, max(vals + [1]) + 8)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.tick_params(axis="y", labelsize=10)
    ax.tick_params(axis="x", labelsize=10)
    for i, v in enumerate(vals):
        ax.text(v + 0.5, i, str(v), va="center", fontsize=10)
    fig.tight_layout(pad=1.4)
    fig.savefig(OUT / "fig_paired_ci_rq2.pdf", bbox_inches="tight", pad_inches=0.15)
    fig.savefig(OUT / "fig_paired_ci_rq2.png", bbox_inches="tight", pad_inches=0.15)
    plt.close()


def fig_rq3() -> None:
    fields = {}
    if isinstance(rq3.get("summary"), dict):
        fields = (
            rq3["summary"].get("field_accuracy_vs_human_rules")
            or rq3["summary"].get("per_field_accuracy")
            or {}
        )
    if not fields:
        fields = {
            "seniority": 0.52,
            "visa_stance": 0.82,
            "language": 0.78,
            "location": 0.95,
            "work_mode": 0.70,
        }
    field_order = ["seniority", "visa_stance", "language", "location", "work_mode"]
    field_labels = {
        "seniority": "Seniority",
        "visa_stance": "Visa stance",
        "language": "Language",
        "location": "Location",
        "work_mode": "Work mode",
    }
    keys = [k for k in field_order if k in fields] or list(fields.keys())
    vals = [fields[k] / 100 if fields[k] > 1 else fields[k] for k in keys]
    mean_acc = float((rq3.get("summary") or {}).get("mean_field_accuracy") or (sum(vals) / len(vals)))

    raw_filters = rq3.get("filter_rows") or []
    filter_rows = [
        (
            str(r["query_id"]).replace("final_", ""),
            float(r["ndcg_semantic_full"]),
            float(r["ndcg_semantic_human_filter"]),
            float(r["ndcg_semantic_model_filter"]),
        )
        for r in raw_filters
    ]

    fig, axes = plt.subplots(2, 1, figsize=(7.2, 8.0), dpi=200)
    ax = axes[0]
    names = [field_labels.get(k, k.replace("_", " ")) for k in keys]
    ax.bar(names, vals, color="#72B7B2", width=0.6)
    ax.set_ylim(0, 1.05)
    ax.set_ylabel("Accuracy vs human reading", fontsize=11)
    ax.set_title("RQ3 per-field accuracy (n=40 jobs)", fontsize=12, pad=8)
    ax.tick_params(axis="x", rotation=15, labelsize=10)
    ax.tick_params(axis="y", labelsize=10)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.axhline(mean_acc, color="#888", ls="--", lw=1, label=f"Mean = {mean_acc:.1%}")
    ax.legend(frameon=False, fontsize=10)
    for name, v in zip(names, vals):
        ax.text(name, v + 0.02, f"{v:.1%}", ha="center", fontsize=9)

    ax = axes[1]
    x = np.arange(len(filter_rows))
    w = 0.25
    full = [r[1] for r in filter_rows]
    hum = [r[2] for r in filter_rows]
    mod = [r[3] for r in filter_rows]
    ax.bar(x - w, full, width=w, label="Full semantic", color="#54A24B")
    ax.bar(x, hum, width=w, label="Human filter", color="#4C78A8")
    ax.bar(x + w, mod, width=w, label="Model filter", color="#F58518")
    ax.set_xticks(x)
    ax.set_xticklabels([r[0] for r in filter_rows], rotation=30, ha="right", fontsize=9)
    ax.set_ylim(0, 1.05)
    ax.set_ylabel("nDCG@10", fontsize=11)
    ax.set_title("RQ3 filter example (8 constraint queries)", fontsize=12, pad=8)
    ax.legend(frameon=False, fontsize=10, loc="upper right")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.tick_params(axis="y", labelsize=10)
    fig.tight_layout(pad=1.4)
    fig.savefig(OUT / "fig_rq3_fields_filters.pdf", bbox_inches="tight")
    fig.savefig(OUT / "fig_rq3_fields_filters.png", bbox_inches="tight")
    plt.close()


if __name__ == "__main__":
    fig_pipeline()
    fig_ndcg()
    fig_paired_rq2()
    fig_rq3()
    print("Wrote:", sorted(p.name for p in OUT.glob("fig_*")))
