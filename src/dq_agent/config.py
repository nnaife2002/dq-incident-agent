"""Configuration: paths and data-quality thresholds.

All paths resolve under the project root so the demo works from a clean clone.
Tests override ``root`` with a temporary directory via ``Config(root=tmp_path)``.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass
class Config:
    """Runtime configuration for the agent, pipeline and checks."""

    root: Path = PROJECT_ROOT

    # --- Data-quality thresholds -------------------------------------------
    # Fail the silver customer_id null-rate check if more than 5% of rows
    # have a null customer_id.
    null_rate_threshold: float = 0.05
    # Fail the duplicate-order check if any order_id appears more than once.
    duplicate_threshold: int = 0
    # Fail the negative-amount check if any amount < 0 exists.
    negative_amount_threshold: int = 0
    # Fail the row-count check if silver holds less than 50% of bronze rows
    # for a run (guards against a transform silently dropping most data).
    min_silver_bronze_ratio: float = 0.5

    # --- Paths --------------------------------------------------------------
    @property
    def delta_dir(self) -> Path:
        return self.root / "data" / "delta"

    @property
    def bronze_path(self) -> Path:
        return self.delta_dir / "bronze_orders"

    @property
    def silver_path(self) -> Path:
        return self.delta_dir / "silver_orders"

    @property
    def quarantine_path(self) -> Path:
        return self.delta_dir / "quarantine_orders"

    @property
    def runs_path(self) -> Path:
        return self.delta_dir / "pipeline_runs"

    @property
    def dq_results_path(self) -> Path:
        return self.delta_dir / "dq_results"

    @property
    def run_logs_dir(self) -> Path:
        return self.root / "data" / "logs"

    @property
    def proposals_dir(self) -> Path:
        return self.root / "proposals"

    @property
    def trace_path(self) -> Path:
        return self.root / "logs" / "agent_trace.jsonl"

    @property
    def audit_path(self) -> Path:
        return self.root / "logs" / "audit.log"

    @property
    def silver_transform_path(self) -> Path:
        return self.root / "transformations" / "silver_orders.py"
