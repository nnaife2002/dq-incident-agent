"""Local Spark session configured for Delta Lake (delta-spark).

Runs in local mode with deliberately small settings so the demo works on a
laptop: 2 cores, 1 GB driver heap, 2 shuffle partitions.

This project is designed to run **JVM-only**: all data is ingested from
files and all transforms/checks use the Spark SQL / DataFrame API, so no
Python worker process is ever needed (see ``dq_agent/frames.py``). That
keeps the demo runnable anywhere Spark runs, including sandboxed machines
where the JVM<->Python worker socket handshake is unreliable. The loopback
binding and the longer auth timeout below are belt-and-braces for those
environments; on a normal machine they change nothing.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

_spark: SparkSession | None = None

DELTA_VERSION = "3.2.0"
JAR_NAMES = (
    f"delta-spark_2.12-{DELTA_VERSION}.jar",
    f"delta-storage-{DELTA_VERSION}.jar",
)


def _local_delta_jars() -> list[str]:
    jars_dir = Path(__file__).resolve().parents[2] / ".delta-jars"
    jars = [jars_dir / name for name in JAR_NAMES]
    if all(jar.exists() and jar.stat().st_size > 0 for jar in jars):
        return [str(jar) for jar in jars]
    return []


def get_spark(app_name: str = "dq-incident-agent") -> SparkSession:
    """Return a cached local SparkSession with Delta support."""
    global _spark
    if _spark is not None:
        return _spark
    # Spark spawns Python workers with PYSPARK_PYTHON; default it to the
    # interpreter running this process (the project venv) so workers can
    # import pyspark. Without this the JVM falls back to the system python,
    # which has no pyspark, and workers die with "Broken pipe".
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    # Bind the driver to loopback. On sandboxed/shared machines the
    # auto-detected host can be an external interface, and the Python
    # daemon (which listens on 127.0.0.1) then becomes unreachable from the
    # driver, which surfaces as "Broken pipe" in PythonWorkerFactory.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    # Generous socket timeout for the Python worker handshake: on a busy
    # shared machine the JVM can take a while to spawn workers.
    os.environ.setdefault("SPARK_AUTH_SOCKET_TIMEOUT", "120")
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        # Demo convenience: allow VACUUM/overwrite without the 7-day guard.
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        # Keep spills on disk in the project tree, not in /tmp (often a
        # small tmpfs on shared machines).
        .config("spark.local.dir", str(Path(__file__).resolve().parents[2] / ".spark-tmp"))
        # Defensive settings for sandboxed machines (see module docstring):
        # run workers without the Python daemon and give the worker
        # handshake a generous timeout. Inert on a normal machine.
        .config("spark.python.use.daemon", "false")
    )
    local_jars = _local_delta_jars()
    if local_jars:
        # Put the jars on the driver/executor classpaths directly. (Using
        # spark.jars here makes the driver serve them over its internal file
        # server, which fails on some networks with "Too large frame"
        # Netty errors.)
        classpath = ":".join(local_jars)
        builder = builder.config("spark.driver.extraClassPath", classpath).config(
            "spark.executor.extraClassPath", classpath
        )
        _spark = builder.getOrCreate()
    else:
        _spark = configure_spark_with_delta_pip(builder).getOrCreate()
    _spark.sparkContext.setLogLevel("WARN")
    return _spark


def stop_spark() -> None:
    """Stop the cached session (used by tests)."""
    global _spark
    if _spark is not None:
        _spark.stop()
        _spark = None
