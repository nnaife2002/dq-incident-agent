"""Data-quality checks over the silver table.

Each check returns a :class:`CheckResult` and every result is persisted to
the ``dq_results`` Delta table, which is what the agent watches. One row is
kept per ``(run_id, check_name)``: re-running the checks for a run replaces
that run's previous results, so a stale failure can never make the agent
investigate a run that now passes. Checks are pure reads over
silver/bronze: running them never modifies pipeline data.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from dq_agent.config import Config
from dq_agent.frames import rows_to_df

DQ_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("check_name", StringType(), False),
        StructField("status", StringType(), False),
        StructField("metric_value", DoubleType(), False),
        StructField("threshold", DoubleType(), False),
        StructField("detail", StringType(), False),
    ]
)


@dataclass
class CheckResult:
    run_id: str
    check_name: str
    status: str  # "pass" or "fail"
    metric_value: float
    threshold: float
    detail: str

    @property
    def failed(self) -> bool:
        return self.status == "fail"


def run_checks(spark: SparkSession, cfg: Config, run_id: str) -> list[CheckResult]:
    """Run all DQ checks for a run and persist the results."""
    silver = spark.read.format("delta").load(str(cfg.silver_path))
    bronze = spark.read.format("delta").load(str(cfg.bronze_path))
    total = silver.count()
    results: list[CheckResult] = []

    # 1. customer_id null rate on silver.
    nulls = silver.filter(silver["customer_id"].isNull()).count() if total else 0
    null_rate = (nulls / total) if total else 0.0
    results.append(
        CheckResult(
            run_id=run_id,
            check_name="customer_id_null_rate",
            status="fail" if null_rate > cfg.null_rate_threshold else "pass",
            metric_value=null_rate,
            threshold=cfg.null_rate_threshold,
            detail=f"{nulls} of {total} silver rows have a NULL customer_id",
        )
    )

    # 2. Duplicate order_ids on silver.
    dup_rows = (
        silver.groupBy("order_id").count().filter("count > 1").count()
    )
    results.append(
        CheckResult(
            run_id=run_id,
            check_name="duplicate_order_id",
            status="fail" if dup_rows > cfg.duplicate_threshold else "pass",
            metric_value=float(dup_rows),
            threshold=float(cfg.duplicate_threshold),
            detail=f"{dup_rows} order_id values appear more than once in silver",
        )
    )

    # 3. Negative amounts on silver.
    negatives = silver.filter(silver["amount"] < 0).count()
    results.append(
        CheckResult(
            run_id=run_id,
            check_name="negative_amount",
            status="fail" if negatives > cfg.negative_amount_threshold else "pass",
            metric_value=float(negatives),
            threshold=float(cfg.negative_amount_threshold),
            detail=f"{negatives} silver rows have amount < 0",
        )
    )

    # 4. Row-count sanity: silver should retain a reasonable share of bronze.
    bronze_total = bronze.count()
    ratio = (total / bronze_total) if bronze_total else 0.0
    results.append(
        CheckResult(
            run_id=run_id,
            check_name="silver_bronze_row_ratio",
            status="fail" if ratio < cfg.min_silver_bronze_ratio else "pass",
            metric_value=ratio,
            threshold=cfg.min_silver_bronze_ratio,
            detail=f"silver rows={total}, bronze rows={bronze_total}",
        )
    )

    rows = [
        {
            "run_id": r.run_id,
            "check_name": r.check_name,
            "status": r.status,
            "metric_value": r.metric_value,
            "threshold": r.threshold,
            "detail": r.detail,
        }
        for r in results
    ]
    # JVM-only write: rows go through a JSONL file, not createDataFrame.
    # One row per (run_id, check_name): replace this run's previous
    # results instead of appending, so re-running the checks for the same
    # run id never leaves a stale failure behind for the agent to find.
    new_results = rows_to_df(
        spark, rows, DQ_SCHEMA, cfg.root / "data" / "seed" / f"dq-{run_id}.jsonl"
    )
    if cfg.dq_results_path.exists():
        existing = spark.read.format("delta").load(str(cfg.dq_results_path))
        combined = existing.filter(existing["run_id"] != run_id).unionByName(new_results)
        combined.write.format("delta").mode("overwrite").save(str(cfg.dq_results_path))
    else:
        new_results.write.format("delta").mode("append").save(str(cfg.dq_results_path))
    return results


def get_failed_checks(spark: SparkSession, cfg: Config, run_id: str) -> list[CheckResult]:
    """Read back the persisted results and return only the failures."""
    if not cfg.dq_results_path.exists():
        return []
    df = spark.read.format("delta").load(str(cfg.dq_results_path))
    rows = (
        df.filter((df["run_id"] == run_id) & (df["status"] == "fail"))
        .orderBy("check_name")
        .collect()
    )
    return [
        CheckResult(
            run_id=r["run_id"],
            check_name=r["check_name"],
            status=r["status"],
            metric_value=r["metric_value"],
            threshold=r["threshold"],
            detail=r["detail"],
        )
        for r in rows
    ]


def latest_run_id(spark: SparkSession, cfg: Config) -> str | None:
    """Return the most recent run id from the pipeline-runs table."""
    if not cfg.runs_path.exists():
        return None
    rows = (
        spark.read.format("delta")
        .load(str(cfg.runs_path))
        .orderBy("started_at", ascending=False)
        .limit(1)
        .collect()
    )
    return rows[0]["run_id"] if rows else None
