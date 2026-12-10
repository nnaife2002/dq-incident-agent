#!/usr/bin/env python3
"""End-to-end demo: clean run -> inject a failure -> agent investigates.

Usage:
    python scripts/run_demo.py [--scenario null-surge|duplicates|both]

The demo:
1. seeds a clean orders pipeline (bronze/silver Delta tables),
2. runs the DQ checks (all pass),
3. injects a bad upstream batch (null surge and/or duplicate re-send),
4. re-runs the checks (expected failure),
5. lets the agent watch, investigate and draft a fix proposal.

The agent only reads data and drafts a proposal. Nothing is applied:
proposals wait in proposals/ for a human to approve.
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from dq_agent.agent import IncidentAgent
from dq_agent.checks import run_checks
from dq_agent.config import Config
from dq_agent.data_gen import inject_failure, seed_clean
from dq_agent.spark import get_spark


def _show_checks(results, heading: str) -> None:
    print(f"\n{heading}")
    for result in results:
        mark = "FAIL" if result.failed else "pass"
        print(f"  [{mark}] {result.check_name}: {result.detail}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario",
        choices=["null-surge", "duplicates", "both"],
        default="null-surge",
        help="which failure to inject (default: null-surge)",
    )
    args = parser.parse_args()

    cfg = Config()
    spark = get_spark()
    scenarios = (
        ["null-surge", "duplicates"] if args.scenario == "both" else [args.scenario]
    )

    print("== 1. Seeding clean baseline ==")
    summary = seed_clean(spark, cfg)
    print(f"Seeded: {summary['rows_in']} bronze rows -> {summary['rows_out']} silver rows.")

    _show_checks(run_checks(spark, cfg, "run-20261210-clean"), "== 2. DQ checks on clean run ==")

    for scenario in scenarios:
        print(f"\n== 3. Injecting failure: {scenario} ==")
        summary = inject_failure(spark, cfg, scenario)
        print(f"Bad batch landed: {summary['rows_in']} bronze rows -> {summary['rows_out']} silver rows.")
        results = run_checks(spark, cfg, summary["run_id"])
        _show_checks(results, "== 4. DQ checks after injection ==")

        print("\n== 5. Agent investigation ==")
        agent = IncidentAgent(spark, cfg)
        investigation = agent.watch(run_id=summary["run_id"])
        if investigation is None:
            print("No failures found; nothing to investigate.")
            continue
        print(f"Failed checks: {', '.join(investigation.failed_checks)}")
        for finding in investigation.findings:
            print(f"  - {finding}")
        print(
            f"Diagnosis: {investigation.diagnosis.cause} "
            f"(confidence: {investigation.diagnosis.confidence})"
        )
        for proposal in investigation.proposals:
            print(f"\nProposal drafted: {proposal.id} (status: {proposal.status})")
            print(f"  Title: {proposal.title}")
            print(f"  Files: proposals/{proposal.id}.md, proposals/{proposal.id}.diff")
            print(f"  Trace: logs/agent_trace.jsonl (trace_id={investigation.trace_id})")

    print(
        "\nNothing was applied. To apply a proposal after reviewing it:\n"
        "  python scripts/apply_proposal.py --proposal <ID> --approve"
    )


if __name__ == "__main__":
    main()
