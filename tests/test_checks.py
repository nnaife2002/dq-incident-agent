"""Tests for the DQ checks: clean data passes, seeded failures are caught."""

from dq_agent.checks import get_failed_checks, run_checks
from dq_agent.data_gen import inject_failure, seed_clean


def test_clean_run_passes_all_checks(spark, cfg):
    seed_clean(spark, cfg)
    results = run_checks(spark, cfg, "run-20261210-clean")
    assert results, "expected check results"
    assert all(not r.failed for r in results), [r for r in results if r.failed]


def test_null_surge_fails_null_check_only(spark, cfg):
    seed_clean(spark, cfg)
    summary = inject_failure(spark, cfg, "null-surge")
    results = run_checks(spark, cfg, summary["run_id"])
    failed = [r.check_name for r in results if r.failed]
    assert failed == ["customer_id_null_rate"]
    null_check = next(r for r in results if r.check_name == "customer_id_null_rate")
    # 45 nulls in the bad batch of 100, over 700 silver rows total.
    assert null_check.metric_value == 45 / 700
    assert get_failed_checks(spark, cfg, summary["run_id"])[0].check_name == "customer_id_null_rate"


def test_duplicates_fail_duplicate_check_only(spark, cfg):
    seed_clean(spark, cfg)
    summary = inject_failure(spark, cfg, "duplicates")
    results = run_checks(spark, cfg, summary["run_id"])
    failed = [r.check_name for r in results if r.failed]
    assert failed == ["duplicate_order_id"]
    dup_check = next(r for r in results if r.check_name == "duplicate_order_id")
    assert dup_check.metric_value == 25


def test_re_running_checks_replaces_previous_results(spark, cfg):
    """A stale failure must not survive re-running the checks.

    Regression test: run ids are date-based, so running the demo twice in
    one day writes results for the same run id twice. Before the fix the
    agent read the first run's failure back even though the second run's
    checks all passed.
    """
    seed_clean(spark, cfg)
    summary = inject_failure(spark, cfg, "null-surge")
    run_checks(spark, cfg, summary["run_id"])
    assert [r.check_name for r in get_failed_checks(spark, cfg, summary["run_id"])] == [
        "customer_id_null_rate"
    ]
    # Re-run the pipeline clean and re-check the same run id.
    seed_clean(spark, cfg)
    run_checks(spark, cfg, summary["run_id"])
    assert get_failed_checks(spark, cfg, summary["run_id"]) == []
    stored = (
        spark.read.format("delta")
        .load(str(cfg.dq_results_path))
        .filter(f"run_id = '{summary['run_id']}'")
        .count()
    )
    assert stored == 4, f"expected one row per check, got {stored}"
