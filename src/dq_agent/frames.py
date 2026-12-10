"""Build small DataFrames without Python workers.

PySpark's ``createDataFrame`` from Python objects serializes rows through a
Python worker process. On sandboxed machines the JVM<->Python socket
handshake for workers can fail (verified here: the daemon and the worker
both run fine when driven directly, but the JVM-side handshake fails), so
this project avoids Python workers entirely: small row sets are written to
a JSONL file with the standard library and read back with
``spark.read.json``, which is JVM-only. For a handful of rows the cost is
negligible, and the pattern mirrors how a real pipeline ingests files.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType


def rows_to_df(
    spark: SparkSession,
    rows: list[dict[str, Any]],
    schema: StructType,
    tmp_path: Path,
) -> DataFrame:
    """Write ``rows`` as JSONL and read them back as a DataFrame (JVM-only)."""
    tmp_path.parent.mkdir(parents=True, exist_ok=True)
    with tmp_path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")
    return spark.read.schema(schema).json(str(tmp_path))
