#!/usr/bin/env python3
"""Seed the clean baseline dataset (no failures).

Usage:
    python scripts/seed_demo.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from dq_agent.checks import run_checks
from dq_agent.config import Config
from dq_agent.data_gen import seed_clean
from dq_agent.spark import get_spark


def main() -> None:
    cfg = Config()
    spark = get_spark()
    summary = seed_clean(spark, cfg)
    print(f"Seeded clean baseline: {summary['rows_in']} bronze rows -> {summary['rows_out']} silver rows.")
    results = run_checks(spark, cfg, run_id="run-20261210-clean")
    for result in results:
        print(f"  [{result.status}] {result.check_name}: {result.detail}")


if __name__ == "__main__":
    main()
