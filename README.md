# DQ Incident Agent

An agentic data-quality incident responder over a small Delta Lake pipeline.
It watches data-quality check results, and when a check fails it
investigates — querying the bronze/silver tables and the pipeline run logs —
identifies the offending records and the likely cause, and drafts a fix as a
pull-request-ready diff. **The agent never applies a fix itself**: every
proposal waits for explicit human approval.

> Personal portfolio project by **Ike Emodi**, Senior Data Engineer
> (Azure Databricks, Delta Lake, PySpark). Built to demonstrate agentic
> data engineering: tool-calling, investigation over lakehouse tables,
> guardrailed execution and a human approval gate. This is a personal
> project, not commercial AI work.

## What it does

1. **Seed** a small orders pipeline: bronze and silver Delta tables, a
   pipeline-run history and per-run logs (`scripts/seed_demo.py`).
2. **Check** data quality on silver: `customer_id` null rate, duplicate
   `order_id`, negative amounts, silver/bronze row ratio
   (`src/dq_agent/checks.py`). Results are persisted to a `dq_results`
   Delta table.
3. **Watch**: the agent reads the latest run's check results
   (`src/dq_agent/agent.py`).
4. **Investigate** a failure with read-only tools (`src/dq_agent/tools.py`):
   null rate by batch, duplicate keys by batch, offending-row samples and
   guarded ad-hoc SQL.
5. **Diagnose** the cause from evidence — e.g. a null surge isolated to one
   upstream batch, or a re-sent batch causing duplicate keys.
6. **Draft a fix** as a unified diff against `transformations/silver_orders.py`
   plus a human-readable write-up in `proposals/` (`src/dq_agent/proposals.py`).
7. **Human approval**: a person reviews the proposal and applies it with
   `scripts/apply_proposal.py --proposal <ID> --approve`. Without
   `--approve` the apply path refuses outright, and every application is
   written to the audit log.

## Architecture

```mermaid
flowchart LR
    subgraph Pipeline["Pipeline"]
        B[("bronze_orders<br/>Delta")]
        S[("silver_orders<br/>Delta")]
        Q[("quarantine_orders<br/>Delta")]
        B -->|transform| S
        B -->|quarantined rows| Q
    end
    subgraph Checks["Checks"]
        C["DQ checks<br/>null rate · dup keys<br/>negatives · row ratio"]
        R[("dq_results<br/>Delta")]
        S --> C --> R
    end
    subgraph Agent["Agent"]
        W["watch latest run"]
        T["tools: profile · sample<br/>run_sql (guarded)"]
        D["diagnose cause"]
        P["draft proposal<br/>.diff + .md"]
        W --> T --> D --> P
    end
    R --> W
    P -->|human reviews| H{"approve?"}
    H -->|yes| A["apply_proposal.py<br/>writes transform + audit log"]
    H -->|no| X["proposal stays pending"]
```

## Demo scenarios

Two seeded failures, both modelled on real upstream failure modes:

| Scenario | What happens | Agent diagnosis |
|---|---|---|
| `null-surge` | Batch B-1044 arrives with 45% NULL `customer_id`; silver null rate hits 6.4% (threshold 5%) | Upstream null surge isolated to B-1044 → proposal quarantines NULL `customer_id` rows |
| `duplicates` | Batch B-1045 re-sends 25 order_ids from B-1043 with new timestamps | Upstream duplicate re-send → proposal de-duplicates `order_id`, keeping the latest row |

## Stack

- Python 3.10–3.12, PySpark 3.5.3, delta-spark 3.2.0 (local Delta Lake, no cluster needed)
- Java 11+ (JRE only — Spark runs in local mode)
- pytest 8.3.4
- No LLM API, no API keys, no network calls at runtime. The agent is
  deterministic, plain function-calling — see [Why plain function-calling](#why-plain-function-calling-not-langgraph).
- The pipeline runs **JVM-only**: data is ingested from files and every
  transform/check uses the Spark SQL / DataFrame API, so no Python worker
  process is ever needed. That is a deliberate design choice, not just a
  convenience — it is what lets the demo run on sandboxed machines and
  minimal CI runners where the JVM↔Python worker socket handshake is
  unreliable (verified while building this: the daemon and worker both run
  fine standalone, but the JVM-side handshake fails there).

## Quickstart

```bash
git clone <your-fork-url> dq-incident-agent
cd dq-incident-agent

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Fetch the Delta Lake jars once (needed where the JVM cannot reach Maven;
# on machines with direct Maven access this step is optional):
python scripts/fetch_delta_jars.py

# End-to-end demo: clean run -> inject a null surge -> agent investigates
python scripts/run_demo.py --scenario null-surge

# The other seeded failure:
python scripts/run_demo.py --scenario duplicates

# Review a proposal, then apply it (explicit human approval required):
cat proposals/PROP-*.md
python scripts/apply_proposal.py --proposal PROP-20261210-001 --approve

# Tests:
python -m pytest -q
```

## Sample output

Real output from `python scripts/run_demo.py --scenario null-surge`
(10 Dec 2026; Spark progress lines omitted):

```
== 1. Seeding clean baseline ==
Seeded: 600 bronze rows -> 600 silver rows.

== 2. DQ checks on clean run ==
  [pass] customer_id_null_rate: 0 of 600 silver rows have a NULL customer_id
  [pass] duplicate_order_id: 0 order_id values appear more than once in silver
  [pass] negative_amount: 0 silver rows have amount < 0
  [pass] silver_bronze_row_ratio: silver rows=600, bronze rows=600

== 3. Injecting failure: null-surge ==
Bad batch landed: 700 bronze rows -> 700 silver rows.

== 4. DQ checks after injection ==
  [FAIL] customer_id_null_rate: 45 of 700 silver rows have a NULL customer_id
  [pass] duplicate_order_id: 0 order_id values appear more than once in silver
  [pass] negative_amount: 0 silver rows have amount < 0
  [pass] silver_bronze_row_ratio: silver rows=700, bronze rows=700

== 5. Agent investigation ==
Failed checks: customer_id_null_rate
  - Null surge isolated to bronze batch B-1044: 45/100 rows (45%) have NULL customer_id; other batches are clean. The fault is upstream of the transform, not in it.
  - Drafted PROP-20261210-001 (pending human approval).
Diagnosis: upstream_null_surge (confidence: high)

Proposal drafted: PROP-20261210-001 (status: pending)
  Title: Quarantine rows with NULL customer_id instead of loading them to silver
  Files: proposals/PROP-20261210-001.md, proposals/PROP-20261210-001.diff
  Trace: logs/agent_trace.jsonl (trace_id=e66b8989c1a4)

Nothing was applied. To apply a proposal after reviewing it:
  python scripts/apply_proposal.py --proposal <ID> --approve
```

## Why plain function-calling, not LangGraph

The investigation is a short, linear workflow — fetch failures, profile
tables, attribute the fault, draft a diff — with deterministic, testable
steps and no LLM call, so there is no API key, no cost and nothing
non-deterministic to debug. The tools are plain Python functions behind a
strict read-only guard. Swapping the rule-based diagnosis for an LLM call
later would mean changing one function, not the architecture. LangGraph
would add a framework dependency for control flow this project does not
need.

## Governance

See [docs/GOVERNANCE.md](docs/GOVERNANCE.md) for the Unity Catalog-style
controls this demo models: least privilege (read-only tools, allow-listed
tables, SQL guard), the append-only agent trace (`logs/agent_trace.jsonl`),
the audit log for applied proposals (`logs/audit.log`), and the human
approval gate.

## Project layout

```
dq-incident-agent/
├── src/dq_agent/          # agent, tools, checks, proposals, apply gate
│   ├── agent.py           # watch -> investigate -> diagnose -> draft
│   ├── tools.py           # read-only tools + SQL guard
│   ├── checks.py          # DQ checks + dq_results table
│   ├── data_gen.py        # synthetic bronze/silver data + failure injection
│   ├── proposals.py       # diff generation + proposal store
│   ├── apply.py           # human approval gate + audit log
│   ├── tracing.py         # JSON-lines structured trace logging
│   ├── spark.py           # local Delta-enabled Spark session
│   └── config.py          # paths + thresholds
├── transformations/
│   └── silver_orders.py   # the silver transform the proposals patch
├── scripts/
│   ├── run_demo.py        # end-to-end demo
│   ├── seed_demo.py       # clean baseline only
│   └── apply_proposal.py  # human approval gate (CLI)
├── tests/                 # pytest: checks, tools, agent, proposals
├── docs/GOVERNANCE.md     # Unity Catalog-style governance notes
└── requirements.txt       # pinned dependencies
```

Generated artefacts (`data/`, `logs/`, `proposals/*.json|diff|md`) are
git-ignored; run the demo to regenerate them.

## Limitations

- The diagnosis is rule-based over the two seeded failure modes; an
  unfamiliar failure is reported as `unknown` with no proposal rather than
  guessed at. That is deliberate.
- The dataset is synthetic and tiny (hundreds of rows) so the demo runs on
  a laptop; the patterns (medallion tables, DQ checks as data, diff-based
  fixes, approval gates) are the production ones.
- Delta Lake runs locally via delta-spark; no Databricks workspace is
  required, and none is used.
