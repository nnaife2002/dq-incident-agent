"""Agent tools: the only way the agent touches data.

Design notes:
- Every tool is **read-only**. There is deliberately no tool that writes to
  a table, edits a file or applies a fix; the agent can only *propose*.
- ``run_sql`` enforces a guard: a single SELECT statement, only against the
  allow-listed tables (bronze/silver/quarantine). Anything else raises
  :class:`ToolGuardError` and is logged as a refused call.
- Results are capped (``limit``) so a tool call can never dump a whole table
  into the agent's context.
"""

from __future__ import annotations

import json
import re

from pyspark.sql import SparkSession

from dq_agent.checks import CheckResult, get_failed_checks
from dq_agent.config import Config
from dq_agent.tracing import TraceLogger, timed

ALLOWED_TABLES = {"bronze_orders", "silver_orders", "quarantine_orders"}

# A single SELECT, no stacked statements, no writes. Checked before execution.
_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|drop|alter|create|truncate|merge|grant|revoke)\b",
    re.IGNORECASE,
)


class ToolGuardError(ValueError):
    """Raised when a tool call violates the read-only guard."""


class AgentTools:
    """Read-only investigation tools, backed by the Delta tables."""

    def __init__(self, spark: SparkSession, cfg: Config, trace: TraceLogger) -> None:
        self.spark = spark
        self.cfg = cfg
        self.trace = trace

    # -- watch ---------------------------------------------------------------
    def get_failed_checks(self, run_id: str) -> list[CheckResult]:
        with timed(self.trace, "get_failed_checks", {"run_id": run_id}) as t:
            failed = get_failed_checks(self.spark, self.cfg, run_id)
            t.result_summary = f"{len(failed)} failed check(s): {[c.check_name for c in failed]}"
            return failed

    # -- run history -----------------------------------------------------------
    def get_run(self, run_id: str) -> dict | None:
        with timed(self.trace, "get_run", {"run_id": run_id}) as t:
            rows = (
                self.spark.read.format("delta")
                .load(str(self.cfg.runs_path))
                .filter(f"run_id = '{run_id}'")
                .collect()
            )
            if not rows:
                t.result_summary = "run not found"
                return None
            row = rows[0]
            t.result_summary = f"scenario={row['scenario']} status={row['status']}"
            return row.asDict()

    def get_run_log(self, run_id: str) -> list[dict]:
        with timed(self.trace, "get_run_log", {"run_id": run_id}) as t:
            path = self.cfg.run_logs_dir / f"{run_id}.jsonl"
            if not path.exists():
                t.result_summary = "no log file"
                return []
            events = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
            t.result_summary = f"{len(events)} log event(s)"
            return events

    # -- table profiling ---------------------------------------------------------
    def null_rate_by_batch(self, table: str, column: str) -> list[dict]:
        """Null rate per source_batch for one column of one table."""
        with timed(self.trace, "null_rate_by_batch", {"table": table, "column": column}) as t:
            path = self._table_path(table)
            df = self.spark.read.format("delta").load(str(path))
            total = df.groupBy("source_batch").count().withColumnRenamed("count", "total")
            nulls = (
                df.filter(df[column].isNull())
                .groupBy("source_batch")
                .count()
                .withColumnRenamed("count", "nulls")
            )
            joined = total.join(nulls, on="source_batch", how="left").fillna(0, subset=["nulls"])
            rows = [
                {
                    "source_batch": r["source_batch"],
                    "total": r["total"],
                    "nulls": r["nulls"],
                    "null_rate": (r["nulls"] / r["total"]) if r["total"] else 0.0,
                }
                for r in joined.orderBy("source_batch").collect()
            ]
            worst = max((r["null_rate"] for r in rows), default=0.0)
            t.result_summary = f"{len(rows)} batch(es), worst null rate {worst:.1%}"
            return rows

    def duplicate_keys_by_batch(self, table: str, key: str) -> list[dict]:
        """Order_ids appearing more than once, grouped by source_batch."""
        with timed(self.trace, "duplicate_keys_by_batch", {"table": table, "key": key}) as t:
            path = self._table_path(table)
            df = self.spark.read.format("delta").load(str(path))
            dup_keys = (
                df.groupBy(key)
                .count()
                .filter("count > 1")
                .select(key)
            )
            dup_rows = df.join(dup_keys, on=key, how="inner")
            rows = [
                {"source_batch": r["source_batch"], "dup_rows": r["dup_rows"]}
                for r in dup_rows.groupBy("source_batch")
                .count()
                .withColumnRenamed("count", "dup_rows")
                .orderBy("source_batch")
                .collect()
            ]
            t.result_summary = f"{sum(r['dup_rows'] for r in rows)} duplicated row(s) in {len(rows)} batch(es)"
            return rows

    def sample_offending_rows(self, table: str, column: str, limit: int = 5) -> list[dict]:
        """A small sample of rows where ``column`` is NULL (never whole tables)."""
        with timed(self.trace, "sample_offending_rows", {"table": table, "column": column, "limit": limit}) as t:
            path = self._table_path(table)
            df = self.spark.read.format("delta").load(str(path))
            rows = [
                {k: v for k, v in r.asDict().items()}
                for r in df.filter(df[column].isNull()).limit(limit).collect()
            ]
            t.result_summary = f"{len(rows)} sample row(s)"
            return rows

    def sample_duplicate_keys(self, table: str, key: str, limit: int = 5) -> list[dict]:
        """A small sample of duplicated key values and their batches."""
        with timed(self.trace, "sample_duplicate_keys", {"table": table, "key": key, "limit": limit}) as t:
            path = self._table_path(table)
            df = self.spark.read.format("delta").load(str(path))
            dup_keys = df.groupBy(key).count().filter("count > 1").limit(limit)
            rows = [{"order_id": r[key], "occurrences": r["count"]} for r in dup_keys.collect()]
            t.result_summary = f"{len(rows)} duplicated key(s) sampled"
            return rows

    # -- guarded ad-hoc SQL -----------------------------------------------------
    def run_sql(self, sql: str, limit: int = 20) -> list[dict]:
        """Run one read-only SELECT against an allow-listed table.

        Raises :class:`ToolGuardError` for anything else. The agent's SQL is
        validated *before* execution: single statement, starts with SELECT,
        no write keywords, and every table referenced must be allow-listed.
        """
        with timed(self.trace, "run_sql", {"sql": sql, "limit": limit}) as t:
            cleaned = sql.strip().rstrip(";")
            if ";" in cleaned:
                raise ToolGuardError("refused: multiple statements are not allowed")
            if not cleaned.lower().startswith("select"):
                raise ToolGuardError("refused: only SELECT statements are allowed")
            if _FORBIDDEN.search(cleaned):
                raise ToolGuardError("refused: write/DDL keyword detected")
            tables = set(re.findall(r"(?i)\bfrom\s+(\w+)", cleaned)) | set(
                re.findall(r"(?i)\bjoin\s+(\w+)", cleaned)
            )
            unknown = {tbl for tbl in tables if tbl not in ALLOWED_TABLES and tbl != "delta"}
            if unknown:
                raise ToolGuardError(f"refused: table(s) not allow-listed: {sorted(unknown)}")
            # Views are registered per call so SQL can name the tables directly.
            for name in ALLOWED_TABLES:
                path = self._table_path(name)
                if path.exists():
                    self.spark.read.format("delta").load(str(path)).createOrReplaceTempView(name)
            rows = [
                {k: v for k, v in r.asDict().items()}
                for r in self.spark.sql(cleaned).limit(limit).collect()
            ]
            t.result_summary = f"{len(rows)} row(s) returned"
            return rows

    def get_silver_transform_source(self) -> str:
        with timed(self.trace, "get_silver_transform_source", {}) as t:
            source = self.cfg.silver_transform_path.read_text(encoding="utf-8")
            t.result_summary = f"{len(source.splitlines())} lines read"
            return source

    # -- helpers ------------------------------------------------------------------
    def _table_path(self, table: str):
        if table == "bronze_orders":
            return self.cfg.bronze_path
        if table == "silver_orders":
            return self.cfg.silver_path
        if table == "quarantine_orders":
            return self.cfg.quarantine_path
        raise ToolGuardError(f"refused: unknown table {table!r}")
