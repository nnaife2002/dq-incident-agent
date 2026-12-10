# Governance notes (Unity Catalog-style)

This project is a small local demo, but it is written to model the
governance controls a production Databricks / Unity Catalog setup would
enforce. The notes below describe what the demo does, and what the
production equivalent would be.

## Least privilege

- The agent runs with **read-only** access. Its tools can only `SELECT`
  from three allow-listed tables (`bronze_orders`, `silver_orders`,
  `quarantine_orders`). There is no tool that writes to a table, edits a
  file or applies a fix.
- `AgentTools.run_sql` validates every statement before execution: a
  single `SELECT`, no stacked statements, no write/DDL keywords, and every
  table referenced must be allow-listed. Violations raise
  `ToolGuardError` and are recorded in the trace.
- In Unity Catalog terms, the agent's service principal would hold
  `SELECT` on the bronze/silver schemas only — never `MODIFY`, `CREATE` or
  `MANAGE` — and the proposal workflow (a human applying a reviewed diff)
  is the equivalent of a separate, privileged deployment identity.

## Audit log

- Every agent step is written to `logs/agent_trace.jsonl` (JSON lines):
  trace id, step, tool name and arguments, a result summary and duration.
  The trace contains no row-level personal data — only counts, batch ids
  and sampled key values.
- Every applied proposal is appended to `logs/audit.log` with the actor,
  proposal id, target file, backup location and timestamp. The previous
  version of the changed file is kept as a `.bak` beside it.
- Data-quality check results are persisted to the `dq_results` Delta
  table, so a failure is a queryable record, not just a log line.

## Human approval

- A proposal is a **draft** until a human runs
  `python scripts/apply_proposal.py --proposal <ID> --approve`. Without
  `--approve` the apply path refuses outright (`ApprovalRequiredError`).
- The agent cannot approve its own proposals: approval is a separate
  script, run by a person, outside the agent's tool set.

## Data handling

- All data is synthetic and generated locally (`src/dq_agent/data_gen.py`).
  No real customer data, no credentials and no secrets exist anywhere in
  this repository.
- Tool results are capped (`limit` parameters) so the agent never pulls a
  whole table into its context; samples are limited to a handful of rows.
- Quarantined rows are retained in the `quarantine_orders` table rather
  than deleted, so a bad batch can be inspected and reprocessed.
