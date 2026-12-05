"""stale_jobs_count must reconcile with trust tiers (dead outranks stale)."""

from metrics_payload import _board_breakdown


def _job(i, tier, stale):
    return {
        "job_id": str(i),
        "source": "direct",
        "trust_tier": tier,
        "is_stale": "True" if stale else "False",
        "date_added": "2026-11-01",
    }


def test_stale_count_reconciles_with_trust_tiers():
    jobs = (
        [_job(i, "stale", True) for i in range(10)]          # old, link fine
        + [_job(100 + i, "dead", True) for i in range(3)]    # old AND dead link
        + [_job(200 + i, "dead", False) for i in range(2)]   # new but dead link
        + [_job(300 + i, "verified", False) for i in range(5)]
    )
    out = _board_breakdown(jobs, run_date="2026-12-05")

    assert out["stale_jobs_count"] == 13
    assert out["trust_tiers"]["stale"] == 10
    assert out["trust_tiers"]["dead"] == 5
    assert out["stale_dead_link_count"] == 3
    assert out["stale_jobs_count"] == out["trust_tiers"]["stale"] + out["stale_dead_link_count"]
