"""Tests for the agent: correct diagnosis, real proposal, never applies."""

from dq_agent.agent import CAUSE_UPSTREAM_DUPLICATE_RESEND, CAUSE_UPSTREAM_NULL_SURGE, IncidentAgent
from dq_agent.checks import run_checks
from dq_agent.data_gen import inject_failure, seed_clean


def _silver_count(spark, cfg):
    return spark.read.format("delta").load(str(cfg.silver_path)).count()


def test_watch_returns_none_when_all_checks_pass(spark, cfg):
    seed_clean(spark, cfg)
    run_checks(spark, cfg, "run-20261210-clean")
    assert IncidentAgent(spark, cfg).watch(run_id="run-20261210-clean") is None


def test_null_surge_diagnosis_and_proposal(spark, cfg):
    seed_clean(spark, cfg)
    summary = inject_failure(spark, cfg, "null-surge")
    run_checks(spark, cfg, summary["run_id"])
    before = _silver_count(spark, cfg)

    investigation = IncidentAgent(spark, cfg).watch(run_id=summary["run_id"])
    assert investigation is not None
    assert investigation.failed_checks == ["customer_id_null_rate"]
    assert investigation.diagnosis.cause == CAUSE_UPSTREAM_NULL_SURGE
    assert investigation.diagnosis.confidence == "high"
    assert any("B-1044" in f for f in investigation.findings)

    assert len(investigation.proposals) == 1
    proposal = investigation.proposals[0]
    assert proposal.status == "pending"
    assert "quarantine" in proposal.title.lower()
    assert proposal.diff, "proposal must carry a real diff"
    assert "customer_id" in proposal.diff and "isNull" in proposal.diff
    assert (cfg.proposals_dir / f"{proposal.id}.md").exists()
    assert (cfg.proposals_dir / f"{proposal.id}.diff").exists()

    # The agent is read-only: silver is untouched by the investigation.
    assert _silver_count(spark, cfg) == before


def test_duplicates_diagnosis_and_proposal(spark, cfg):
    seed_clean(spark, cfg)
    summary = inject_failure(spark, cfg, "duplicates")
    run_checks(spark, cfg, summary["run_id"])

    investigation = IncidentAgent(spark, cfg).watch(run_id=summary["run_id"])
    assert investigation is not None
    assert investigation.diagnosis.cause == CAUSE_UPSTREAM_DUPLICATE_RESEND
    assert investigation.diagnosis.confidence == "high"
    assert len(investigation.proposals) == 1
    proposal = investigation.proposals[0]
    assert proposal.status == "pending"
    assert "de-duplicate" in proposal.title.lower()
    assert "row_number" in proposal.diff
