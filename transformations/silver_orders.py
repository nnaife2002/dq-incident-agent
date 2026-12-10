"""Silver transformation for the orders pipeline (v1).

Bronze -> silver rules in this version:
- drop rows with a negative amount (invalid at source);
- drop *exact* duplicate rows (same order_id, customer_id, amount, date);
- everything else passes through unchanged.

Known gaps in v1 (these are what the agent's proposals fix):
- rows with a NULL customer_id flow straight into silver instead of being
  quarantined, so a bad upstream batch can silently poison downstream
  reporting;
- duplicate order_ids with *different* payloads are not de-duplicated, so
  a re-sent upstream batch can double-count orders.

The transform is deliberately kept in this file (rather than in the agent
package) so that a drafted fix is a real, reviewable diff against it.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit


def build_silver(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Build silver from bronze.

    Returns ``(silver_df, quarantine_df)``. In v1 the quarantine frame is
    always empty: nothing is quarantined yet.
    """
    silver = (
        bronze_df.filter(col("amount") >= 0)
        .dropDuplicates(["order_id", "customer_id", "amount", "order_date"])
    )
    quarantine = bronze_df.filter(lit(False))  # v1: no quarantine yet
    return silver, quarantine
