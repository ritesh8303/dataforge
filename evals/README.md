# Evaluation harness

## Map of this folder

| Group | Files | Status |
|---|---|---|
| **v3: final thesis evaluation** | `v3/` (runbook `v3/RUN_V3.md`), data in `data/v3/` | **Current.** Data frozen 3 Dec 2026 (`data/v3/freeze_manifest.json`) |
| Shared ranking & metrics library | `final_ranking.py`, `metrics.py`, `suggest_final_labels.py` (constraint rules) | Used by v2 **and** v3; do not change |
| v2 thesis evaluation (superseded) | `run_final_matching_eval.py`, `run_final_with_dotenv.py`, `run_rq2_miss_review.py`, `run_rq3_field_check.py`, `export_live_jobs_snapshot.py`, `rebuild_live_snapshot.py`, `enrich_snapshot_*.py`, `fix_snapshot_jd_quality.py`, `replace_incomplete_snapshot_jobs.py`; data in `data/final/`; results `results/final_*` | Locked. Kept so the audit findings in `thesis/process/03_code_audit_findings.md` can be checked |
| CI quality gate (product) | `run_matching_eval.py`, `run_enrichment_rules_eval.py`, `check_ndcg_regression.py`, `run_faithfulness_spotcheck.py`, `generate_phase_a_fixtures.py`, `baselines/` | Run in `.github/workflows/ci.yml` and `tests/test_evals_ci_gate.py` |
| Product experiments (not in thesis results) | `run_enrichment_eval.py`, `run_router_eval.py`, `run_roi_model.py`, `run_agent_ablation.py`, `run_rq2_pareto.py`, `generate_gold_labels.py` | Exploratory |
| Old one-off helpers | `archive/` | Not used |

Scripts stay at these paths on purpose: the CI pipeline, the tests and the v3 pipeline import them by path, and the thesis cites them.

The process record (why v2 was replaced, all decisions) is in [`../thesis/process/`](../thesis/process/README.md).

## Running the product evals

Run from repo root:

```bash
python -m evals.run_matching_eval
python -m evals.run_enrichment_eval
python -m evals.run_router_eval
python -m evals.run_roi_model
```

Outputs land in `evals/results/` for thesis figures.

## Honesty note

CI matching metrics use **synthetic** fixtures (`evals/generate_phase_a_fixtures.py`). Absolute nDCG is not externally calibrated.

For product trust claims, follow `evals/data/human_label_protocol.md` and populate `evals/data/human_labels.csv` (see `.template`). Until then, UI/API copy must describe Match as a **suggested shortlist**, not calibrated hiring intelligence.
