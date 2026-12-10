"""The incident agent: watch -> investigate -> diagnose -> draft a fix.

**Why plain function-calling, not LangGraph:** the investigation is a short,
linear workflow (fetch failures -> profile tables -> attribute the fault ->
draft a diff) with deterministic, testable steps and no LLM call at all, so
there is no API key, no cost and nothing non-deterministic to debug. The
tools are plain Python functions with a strict read-only guard; swapping the
rule-based diagnosis in :func:`investigate` for an LLM call later would mean
changing one function, not the architecture. LangGraph would add a framework
dependency for control flow this project does not need.

The agent **never writes data and never applies a fix**. Its only output is
an :class:`Investigation` containing findings, a diagnosis and (when the
cause is known) a pending :class:`dq_agent.proposals.Proposal` that a human
must approve separately.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.sql import SparkSession

from dq_agent.checks import CheckResult, latest_run_id
from dq_agent.config import Config
from dq_agent.proposals import Proposal, build_proposal, save_proposal
from dq_agent.tools import AgentTools
from dq_agent.tracing import TraceLogger

# Causes the agent can diagnose from evidence. Anything else is "unknown"
# and gets no proposal — the agent says so rather than guessing.
CAUSE_UPSTREAM_NULL_SURGE = "upstream_null_surge"
CAUSE_UPSTREAM_DUPLICATE_RESEND = "upstream_duplicate_resend"
CAUSE_UNKNOWN = "unknown"


@dataclass
class Diagnosis:
    cause: str
    confidence: str  # "high" | "medium" | "low"
    evidence: list[str] = field(default_factory=list)


@dataclass
class Investigation:
    run_id: str
    failed_checks: list[str]
    findings: list[str]
    diagnosis: Diagnosis
    proposals: list[Proposal] = field(default_factory=list)
    trace_id: str = ""


class IncidentAgent:
    """Investigates failed DQ checks for one pipeline run."""

    def __init__(self, spark: SparkSession, cfg: Config) -> None:
        self.spark = spark
        self.cfg = cfg

    # -- entry points ----------------------------------------------------------
    def watch(self, run_id: str | None = None) -> Investigation | None:
        """Check the latest (or given) run; investigate if checks failed.

        Returns ``None`` when there is nothing to investigate.
        """
        run_id = run_id or latest_run_id(self.spark, self.cfg)
        if run_id is None:
            return None
        trace = TraceLogger(self.cfg.trace_path)
        tools = AgentTools(self.spark, self.cfg, trace)
        failed = tools.get_failed_checks(run_id)
        if not failed:
            trace.event("watch", {"run_id": run_id, "result": "all checks passed"})
            return None
        return self.investigate(run_id, failed, trace, tools)

    def investigate(
        self,
        run_id: str,
        failed: list[CheckResult] | None = None,
        trace: TraceLogger | None = None,
        tools: AgentTools | None = None,
    ) -> Investigation:
        """Run the investigation for a run with known failures."""
        trace = trace or TraceLogger(self.cfg.trace_path)
        tools = tools or AgentTools(self.spark, self.cfg, trace)
        failed = failed if failed is not None else tools.get_failed_checks(run_id)
        trace.event("investigate_started", {"run_id": run_id})

        findings: list[str] = []
        diagnoses: list[Diagnosis] = []
        proposals: list[Proposal] = []

        for check in failed:
            if check.check_name == "customer_id_null_rate":
                diagnosis, proposal = self._investigate_null_surge(run_id, check, tools, findings)
            elif check.check_name == "duplicate_order_id":
                diagnosis, proposal = self._investigate_duplicates(run_id, check, tools, findings)
            else:
                diagnosis = Diagnosis(
                    cause=CAUSE_UNKNOWN,
                    confidence="low",
                    evidence=[f"Check {check.check_name} failed: {check.detail}. No investigation plan exists for this check."],
                )
                findings.append(
                    f"{check.check_name}: no investigation plan; manual triage needed."
                )
                proposal = None
            diagnoses.append(diagnosis)
            if proposal is not None:
                proposals.append(proposal)

        # One diagnosis for the report: the highest-confidence one, or unknown.
        best = max(diagnoses, key=lambda d: {"high": 3, "medium": 2, "low": 1}[d.confidence])
        trace.event(
            "investigate_finished",
            {"run_id": run_id, "cause": best.cause, "proposals": len(proposals)},
        )
        return Investigation(
            run_id=run_id,
            failed_checks=[c.check_name for c in failed],
            findings=findings,
            diagnosis=best,
            proposals=proposals,
            trace_id=trace.trace_id,
        )

    # -- investigation plans -----------------------------------------------------
    def _investigate_null_surge(
        self, run_id: str, check: CheckResult, tools: AgentTools, findings: list[str]
    ) -> tuple[Diagnosis, Proposal | None]:
        run = tools.get_run(run_id)
        tools.get_run_log(run_id)
        bronze_rates = tools.null_rate_by_batch("bronze_orders", "customer_id")
        silver_rates = tools.null_rate_by_batch("silver_orders", "customer_id")
        samples = tools.sample_offending_rows("silver_orders", "customer_id")
        sql_rows = tools.run_sql(
            "SELECT source_batch, COUNT(*) AS null_rows FROM silver_orders "
            "WHERE customer_id IS NULL GROUP BY source_batch"
        )

        bad_batches = [r for r in bronze_rates if r["null_rate"] > self.cfg.null_rate_threshold]
        evidence: list[str] = [
            f"Check failed: {check.detail} (threshold {check.threshold:.0%}).",
            f"Bronze null rate by batch: {self._fmt_rates(bronze_rates)}.",
            f"Silver null rate by batch: {self._fmt_rates(silver_rates)}.",
            f"Offending rows in silver by batch: {sql_rows}.",
            f"Sample offending order_ids: {[r['order_id'] for r in samples]}.",
        ]
        if run:
            evidence.append(f"Run {run_id}: scenario={run['scenario']}, rows_in={run['rows_in']}, rows_out={run['rows_out']}.")

        if len(bad_batches) == 1:
            batch = bad_batches[0]
            findings.append(
                f"Null surge isolated to bronze batch {batch['source_batch']}: "
                f"{batch['nulls']}/{batch['total']} rows ({batch['null_rate']:.0%}) have NULL customer_id; "
                f"other batches are clean. The fault is upstream of the transform, not in it."
            )
            diagnosis = Diagnosis(cause=CAUSE_UPSTREAM_NULL_SURGE, confidence="high", evidence=evidence)
            proposal = build_proposal(
                self.cfg,
                run_id=run_id,
                check_name=check.check_name,
                cause=CAUSE_UPSTREAM_NULL_SURGE,
                title="Quarantine rows with NULL customer_id instead of loading them to silver",
                summary=(
                    "A single upstream batch arrived with a NULL customer_id surge "
                    f"({batch['nulls']} of {batch['total']} rows in {batch['source_batch']}). "
                    "The v1 transform passes those rows straight into silver, so downstream "
                    "reporting silently loses the customer link. This change routes NULL "
                    "customer_id rows to the quarantine table for manual review and keeps "
                    "silver clean; quarantined rows are not deleted, so nothing is lost."
                ),
                evidence=evidence,
                fix_kind="quarantine-nulls",
            )
            save_proposal(self.cfg, proposal)
            findings.append(f"Drafted {proposal.id} (pending human approval).")
            return diagnosis, proposal

        findings.append(
            "Null surge is spread across multiple batches or not visible in bronze; "
            "cause is not attributable to a single upstream batch."
        )
        return Diagnosis(cause=CAUSE_UNKNOWN, confidence="low", evidence=evidence), None

    def _investigate_duplicates(
        self, run_id: str, check: CheckResult, tools: AgentTools, findings: list[str]
    ) -> tuple[Diagnosis, Proposal | None]:
        tools.get_run(run_id)
        tools.get_run_log(run_id)
        bronze_dups = tools.duplicate_keys_by_batch("bronze_orders", "order_id")
        silver_dups = tools.duplicate_keys_by_batch("silver_orders", "order_id")
        samples = tools.sample_duplicate_keys("silver_orders", "order_id")
        sql_rows = tools.run_sql(
            "SELECT order_id, COUNT(*) AS occurrences FROM silver_orders "
            "GROUP BY order_id HAVING COUNT(*) > 1"
        )
        evidence: list[str] = [
            f"Check failed: {check.detail}.",
            f"Duplicated rows in bronze by batch: {bronze_dups}.",
            f"Duplicated rows in silver by batch: {silver_dups}.",
            f"Sample duplicated order_ids: {samples}.",
            f"Duplicated keys in silver: {sql_rows}.",
        ]
        # A re-sent batch shows up as the same order_id in two batches in bronze.
        bronze_batches = {r["source_batch"] for r in bronze_dups}
        if len(bronze_batches) >= 2:
            findings.append(
                "Duplicate order_ids appear in more than one bronze batch "
                f"({sorted(bronze_batches)}): the upstream extract re-sent rows "
                "already delivered, and the v1 transform only drops *exact* duplicate "
                "rows, so re-sent keys with new timestamps survive into silver."
            )
            diagnosis = Diagnosis(cause=CAUSE_UPSTREAM_DUPLICATE_RESEND, confidence="high", evidence=evidence)
            proposal = build_proposal(
                self.cfg,
                run_id=run_id,
                check_name=check.check_name,
                cause=CAUSE_UPSTREAM_DUPLICATE_RESEND,
                title="De-duplicate order_id keeping the latest ingested row",
                summary=(
                    "Duplicate order_ids in silver come from an upstream re-send: the same "
                    "order_ids arrived in two bronze batches. The v1 transform only removes "
                    "exact duplicate rows, so re-sent keys with new ingestion timestamps "
                    "pass through and double-count orders. This change de-duplicates on "
                    "order_id, keeping the latest ingested row."
                ),
                evidence=evidence,
                fix_kind="dedupe-order-id",
            )
            save_proposal(self.cfg, proposal)
            findings.append(f"Drafted {proposal.id} (pending human approval).")
            return diagnosis, proposal

        findings.append(
            "Duplicates are confined to a single bronze batch; not attributable to "
            "an upstream re-send."
        )
        return Diagnosis(cause=CAUSE_UNKNOWN, confidence="low", evidence=evidence), None

    @staticmethod
    def _fmt_rates(rows: list[dict]) -> str:
        return ", ".join(
            f"{r['source_batch']}={r['null_rate']:.1%} ({r['nulls']}/{r['total']})" for r in rows
        )
