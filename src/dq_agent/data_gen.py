"""Seed data: a small orders pipeline with bronze/silver Delta tables,
a pipeline-run history and per-run logs.

The data is synthetic and deterministic (fixed seed) so the demo is
reproducible. Clean history is three batches (B-1041..B-1043); demo
failures are injected afterwards by :func:`inject_failure`.
"""

from __future__ import annotations

import json
import random
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dq_agent.config import Config
from dq_agent.frames import rows_to_df

ORDER_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), True),
        StructField("amount", DoubleType(), False),
        StructField("order_date", StringType(), False),
        StructField("source_batch", StringType(), False),
        StructField("ingested_at", StringType(), False),
    ]
)

RUN_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("scenario", StringType(), False),
        StructField("status", StringType(), False),
        StructField("started_at", StringType(), False),
        StructField("rows_in", StringType(), False),
        StructField("rows_out", StringType(), False),
        StructField("source_batch", StringType(), False),
        StructField("notes", StringType(), False),
    ]
)


def _clean_orders(seed: int = 42) -> list[dict]:
    """200 clean orders per batch, three batches, no nulls or duplicates."""
    rng = random.Random(seed)
    rows: list[dict] = []
    for batch_no in (1041, 1042, 1043):
        batch = f"B-{batch_no}"
        for i in range(200):
            n = (batch_no - 1041) * 200 + i + 1
            rows.append(
                {
                    "order_id": f"ORD-{n:05d}",
                    "customer_id": f"CUST-{rng.randint(1000, 9999)}",
                    "amount": round(rng.uniform(5.0, 500.0), 2),
                    "order_date": f"2026-12-{rng.randint(1, 9):02d}",
                    "source_batch": batch,
                    "ingested_at": f"2026-12-0{batch_no - 1040}T08:00:00Z",
                }
            )
    return rows


def _bad_batch_null_surge() -> list[dict]:
    """Batch B-1044: 100 rows, 45 with a NULL customer_id (null surge).

    Mirrors a real upstream failure mode: an extract change drops a column
    for a subset of rows instead of failing loudly. 45 nulls over the 700
    silver rows trips the 5% null-rate threshold (6.4%).
    """
    rng = random.Random(7)
    rows: list[dict] = []
    for i in range(100):
        rows.append(
            {
                "order_id": f"ORD-{90000 + i:05d}",
                "customer_id": None if i < 45 else f"CUST-{rng.randint(1000, 9999)}",
                "amount": round(rng.uniform(5.0, 500.0), 2),
                "order_date": "2026-12-10",
                "source_batch": "B-1044",
                "ingested_at": "2026-12-10T08:00:00Z",
            }
        )
    return rows


def _bad_batch_duplicates() -> list[dict]:
    """Batch B-1045: 100 rows, 25 of them re-sending order_ids from B-1043.

    Mirrors a retried upstream extract that re-delivers yesterday's batch
    with new ingestion timestamps.
    """
    rng = random.Random(11)
    rows: list[dict] = []
    for i in range(75):
        rows.append(
            {
                "order_id": f"ORD-{91000 + i:05d}",
                "customer_id": f"CUST-{rng.randint(1000, 9999)}",
                "amount": round(rng.uniform(5.0, 500.0), 2),
                "order_date": "2026-12-10",
                "source_batch": "B-1045",
                "ingested_at": "2026-12-10T09:00:00Z",
            }
        )
    for i in range(25):
        # Re-sent order_ids from B-1043 (ORD-00401..ORD-00425) with new timestamps.
        n = 401 + i
        rows.append(
            {
                "order_id": f"ORD-{n:05d}",
                "customer_id": f"CUST-{rng.randint(1000, 9999)}",
                "amount": round(rng.uniform(5.0, 500.0), 2),
                "order_date": "2026-12-10",
                "source_batch": "B-1045",
                "ingested_at": "2026-12-10T09:00:00Z",
            }
        )
    return rows


def _write_run_log(cfg: Config, run_id: str, events: list[dict]) -> None:
    cfg.run_logs_dir.mkdir(parents=True, exist_ok=True)
    path = cfg.run_logs_dir / f"{run_id}.jsonl"
    with path.open("w", encoding="utf-8") as fh:
        for event in events:
            fh.write(json.dumps(event) + "\n")


def _record_run(spark: SparkSession, cfg: Config, run: dict) -> None:
    """Append one run row to the pipeline-runs table (JVM-only)."""
    df = rows_to_df(
        spark, [run], RUN_SCHEMA, cfg.root / "data" / "seed" / f"run-{run['run_id']}.jsonl"
    )
    df.write.format("delta").mode("append").save(str(cfg.runs_path))


def _load_silver_transform(cfg: Config):
    """Import the silver transform from the repo-root transformations package."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "silver_orders", str(cfg.silver_transform_path)
    )
    module = importlib.util.module_from_spec(spec)  # type: ignore[arg-type]
    spec.loader.exec_module(module)  # type: ignore[union-attr]
    return module.build_silver


def run_pipeline(spark: SparkSession, cfg: Config, run_id: str, scenario: str) -> dict:
    """Rebuild silver from bronze, record the run, and return its summary."""
    build_silver = _load_silver_transform(cfg)
    bronze = spark.read.format("delta").load(str(cfg.bronze_path))
    silver, quarantine = build_silver(bronze)
    silver.write.format("delta").mode("overwrite").save(str(cfg.silver_path))
    quarantine.write.format("delta").mode("overwrite").save(str(cfg.quarantine_path))
    rows_in = bronze.count()
    rows_out = silver.count()
    started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    _record_run(
        spark,
        cfg,
        {
            "run_id": run_id,
            "scenario": scenario,
            "status": "succeeded",
            "started_at": started,
            "rows_in": str(rows_in),
            "rows_out": str(rows_out),
            "source_batch": ",".join(sorted(r["source_batch"] for r in bronze.select("source_batch").distinct().collect())),
            "notes": "",
        },
    )
    _write_run_log(
        cfg,
        run_id,
        [
            {"ts": started, "event": "ingestion_started", "detail": f"bronze rows={rows_in}"},
            {"ts": started, "event": "transform_finished", "detail": f"silver rows={rows_out}, quarantined={quarantine.count()}"},
            {"ts": started, "event": "checks_started", "detail": "dq checks queued"},
        ],
    )
    return {"run_id": run_id, "rows_in": rows_in, "rows_out": rows_out}


def seed_clean(spark: SparkSession, cfg: Config) -> dict:
    """Build the clean baseline dataset and run the pipeline once."""
    bronze = rows_to_df(
        spark, _clean_orders(), ORDER_SCHEMA, cfg.root / "data" / "seed" / "clean.jsonl"
    )
    bronze.write.format("delta").mode("overwrite").save(str(cfg.bronze_path))
    return run_pipeline(spark, cfg, run_id="run-20261210-clean", scenario="clean")


def inject_failure(spark: SparkSession, cfg: Config, scenario: str) -> dict:
    """Append a bad batch to bronze and re-run the pipeline.

    ``scenario`` is ``"null-surge"`` or ``"duplicates"``.
    """
    if scenario == "null-surge":
        bad = _bad_batch_null_surge()
        run_id = "run-20261210-null-surge"
    elif scenario == "duplicates":
        bad = _bad_batch_duplicates()
        run_id = "run-20261210-duplicates"
    else:
        raise ValueError(f"unknown scenario: {scenario!r}")
    bronze = rows_to_df(
        spark, bad, ORDER_SCHEMA, cfg.root / "data" / "seed" / f"{scenario}.jsonl"
    )
    bronze.write.format("delta").mode("append").save(str(cfg.bronze_path))
    return run_pipeline(spark, cfg, run_id=run_id, scenario=scenario)
