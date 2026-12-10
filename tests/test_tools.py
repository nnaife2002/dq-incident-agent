"""Tests for the agent tools, especially the read-only guard."""

import pytest

from dq_agent.data_gen import inject_failure, seed_clean
from dq_agent.tools import AgentTools, ToolGuardError
from dq_agent.tracing import TraceLogger


@pytest.fixture()
def tools(spark, cfg, tmp_path):
    seed_clean(spark, cfg)
    return AgentTools(spark, cfg, TraceLogger(tmp_path / "trace.jsonl"))


def test_run_sql_allows_select_on_allowlisted_table(tools):
    rows = tools.run_sql(
        "SELECT source_batch, COUNT(*) AS n FROM silver_orders GROUP BY source_batch"
    )
    assert len(rows) == 3
    assert rows[0]["n"] == 200


def test_run_sql_refuses_writes(tools):
    with pytest.raises(ToolGuardError):
        tools.run_sql("DELETE FROM silver_orders WHERE amount < 0")


def test_run_sql_refuses_non_allowlisted_table(tools):
    with pytest.raises(ToolGuardError):
        tools.run_sql("SELECT * FROM pipeline_runs")


def test_run_sql_refuses_stacked_statements(tools):
    with pytest.raises(ToolGuardError):
        tools.run_sql("SELECT * FROM silver_orders; DROP TABLE silver_orders")


def test_sample_offending_rows_returns_only_nulls(spark, cfg, tools):
    inject_failure(spark, cfg, "null-surge")
    rows = tools.sample_offending_rows("silver_orders", "customer_id", limit=5)
    assert len(rows) == 5
    assert all(r["customer_id"] is None for r in rows)


def test_null_rate_by_batch_isolates_bad_batch(spark, cfg, tools):
    inject_failure(spark, cfg, "null-surge")
    rates = tools.null_rate_by_batch("bronze_orders", "customer_id")
    bad = [r for r in rates if r["null_rate"] > 0.05]
    assert [r["source_batch"] for r in bad] == ["B-1044"]
    assert bad[0]["nulls"] == 45
