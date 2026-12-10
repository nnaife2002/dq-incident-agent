"""Tests for proposals: the drafted fix must work, and applying needs approval."""

import json

import pytest

from dq_agent.apply import ApprovalRequiredError, apply_proposal
from dq_agent.checks import run_checks
from dq_agent.data_gen import ORDER_SCHEMA, inject_failure, seed_clean
from dq_agent.proposals import build_proposal, load_proposal
from dq_agent.agent import IncidentAgent


def _exec_transform(source: str):
    """Execute a transform module's source and return its build_silver."""
    namespace: dict = {}
    exec(compile(source, "<transform>", "exec"), namespace)
    return namespace["build_silver"]


def test_quarantine_fix_actually_quarantines(spark, cfg):
    """The drafted null-surge fix, executed, keeps nulls out of silver."""
    seed_clean(spark, cfg)
    summary = inject_failure(spark, cfg, "null-surge")
    run_checks(spark, cfg, summary["run_id"])
    investigation = IncidentAgent(spark, cfg).watch(run_id=summary["run_id"])
    proposal = investigation.proposals[0]

    build_silver = _exec_transform(proposal.new_content)
    bronze = spark.read.format("delta").load(str(cfg.bronze_path))
    silver, quarantine = build_silver(bronze)
    assert silver.filter(silver["customer_id"].isNull()).count() == 0
    assert quarantine.count() == 45
    assert silver.count() + quarantine.count() == bronze.count()


def test_dedupe_fix_actually_dedupes(spark, cfg):
    """The drafted duplicate fix, executed, leaves one row per order_id."""
    seed_clean(spark, cfg)
    summary = inject_failure(spark, cfg, "duplicates")
    run_checks(spark, cfg, summary["run_id"])
    investigation = IncidentAgent(spark, cfg).watch(run_id=summary["run_id"])
    proposal = investigation.proposals[0]

    build_silver = _exec_transform(proposal.new_content)
    bronze = spark.read.format("delta").load(str(cfg.bronze_path))
    silver, _ = build_silver(bronze)
    dup_keys = silver.groupBy("order_id").count().filter("count > 1").count()
    assert dup_keys == 0


def test_proposal_diff_is_minimal_and_valid(spark, cfg):
    """The diff touches the transform function only, not the whole file."""
    seed_clean(spark, cfg)
    summary = inject_failure(spark, cfg, "null-surge")
    run_checks(spark, cfg, summary["run_id"])
    investigation = IncidentAgent(spark, cfg).watch(run_id=summary["run_id"])
    proposal = investigation.proposals[0]
    changed = [line for line in proposal.diff.splitlines() if line.startswith(("+", "-")) and not line.startswith(("+++", "---"))]
    assert 0 < len(changed) <= 20, proposal.diff
    assert "def build_silver" in proposal.diff


def test_apply_without_approval_is_refused(spark, cfg):
    seed_clean(spark, cfg)
    summary = inject_failure(spark, cfg, "null-surge")
    run_checks(spark, cfg, summary["run_id"])
    investigation = IncidentAgent(spark, cfg).watch(run_id=summary["run_id"])
    proposal = investigation.proposals[0]
    with pytest.raises(ApprovalRequiredError):
        apply_proposal(cfg, proposal.id, approve=False)
    assert load_proposal(cfg, proposal.id).status == "pending"


def test_apply_with_approval_writes_file_and_audit_log(spark, cfg):
    seed_clean(spark, cfg)
    summary = inject_failure(spark, cfg, "null-surge")
    run_checks(spark, cfg, summary["run_id"])
    investigation = IncidentAgent(spark, cfg).watch(run_id=summary["run_id"])
    proposal = investigation.proposals[0]

    result = apply_proposal(cfg, proposal.id, approve=True)
    assert cfg.silver_transform_path.read_text(encoding="utf-8") == proposal.new_content
    assert load_proposal(cfg, proposal.id).status == "applied"
    audit = [json.loads(line) for line in cfg.audit_path.read_text(encoding="utf-8").splitlines()]
    assert audit[-1]["proposal_id"] == proposal.id
    assert audit[-1]["action"] == "apply_proposal"
    assert result["backup"].endswith(".bak")

    with pytest.raises(RuntimeError, match="already been applied"):
        apply_proposal(cfg, proposal.id, approve=True)


def test_unknown_fix_kind_is_rejected(cfg):
    with pytest.raises(ValueError, match="unknown fix kind"):
        build_proposal(
            cfg,
            run_id="run-x",
            check_name="customer_id_null_rate",
            cause="unknown",
            title="t",
            summary="s",
            evidence=[],
            fix_kind="not-a-fix",
        )
