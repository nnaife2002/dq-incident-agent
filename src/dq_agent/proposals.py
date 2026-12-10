"""Fix proposals: a drafted fix is a real unified diff against the silver
transform, plus a human-readable write-up. Proposals are stored pending;
nothing here applies anything (see :mod:`dq_agent.apply`).
"""

from __future__ import annotations

import difflib
import json
import re
import time
from dataclasses import asdict, dataclass

from dq_agent.config import Config

# --- Fix templates -----------------------------------------------------------
# Each template replaces the ``build_silver`` function in
# transformations/silver_orders.py. The replacement is anchored on the
# existing function definition, so the diff stays minimal and the rest of
# the file (imports, docstring) is preserved exactly.

NULL_FIX_FUNCTION = '''def build_silver(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Build silver from bronze.

    Returns ``(silver_df, quarantine_df)``. Rows with a NULL customer_id are
    quarantined for manual review instead of flowing into silver.
    """
    quarantine = bronze_df.filter(col("customer_id").isNull())
    silver = (
        bronze_df.filter(col("customer_id").isNotNull() & (col("amount") >= 0))
        .dropDuplicates(["order_id", "customer_id", "amount", "order_date"])
    )
    return silver, quarantine
'''

DUP_FIX_FUNCTION = '''def build_silver(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Build silver from bronze.

    Returns ``(silver_df, quarantine_df)``. Duplicate order_ids are
    de-duplicated keeping the latest ingested row, so a re-sent upstream
    batch cannot double-count orders.
    """
    deduped = (
        bronze_df.filter(col("amount") >= 0)
        .withColumn(
            "_rn",
            row_number().over(
                Window.partitionBy("order_id").orderBy(desc("ingested_at"))
            ),
        )
        .filter(col("_rn") == 1)
        .drop("_rn")
    )
    silver = deduped.dropDuplicates(["order_id", "customer_id", "amount", "order_date"])
    quarantine = bronze_df.filter(lit(False))  # v1: no quarantine yet
    return silver, quarantine
'''

DUP_FIX_IMPORTS = (
    "from pyspark.sql.functions import col, desc, lit, row_number\n"
    "from pyspark.sql.window import Window"
)


@dataclass
class Proposal:
    id: str
    run_id: str
    check_name: str
    cause: str
    title: str
    summary: str
    evidence: list[str]
    target_file: str
    diff: str
    new_content: str
    status: str = "pending"  # pending | applied
    created_at: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


def _render_new_content(current: str, fix_kind: str) -> str:
    """Apply a fix template to the current transform source."""
    if "def build_silver" not in current:
        raise ValueError("cannot draft fix: build_silver not found in transform")
    if fix_kind == "quarantine-nulls":
        new = re.sub(
            r"def build_silver.*",
            NULL_FIX_FUNCTION.rstrip("\n"),
            current,
            count=1,
            flags=re.DOTALL,
        )
    elif fix_kind == "dedupe-order-id":
        if "from pyspark.sql.functions import col, lit" not in current:
            raise ValueError("cannot draft fix: expected import line not found")
        new = current.replace(
            "from pyspark.sql.functions import col, lit", DUP_FIX_IMPORTS, 1
        )
        new = re.sub(
            r"def build_silver.*",
            DUP_FIX_FUNCTION.rstrip("\n"),
            new,
            count=1,
            flags=re.DOTALL,
        )
    else:
        raise ValueError(f"unknown fix kind: {fix_kind!r}")
    # The drafted file must at least compile; a broken proposal is worse
    # than no proposal.
    compile(new, "<proposal>", "exec")
    return new + "\n"


def build_proposal(
    cfg: Config,
    run_id: str,
    check_name: str,
    cause: str,
    title: str,
    summary: str,
    evidence: list[str],
    fix_kind: str,
) -> Proposal:
    """Draft a proposal (diff + write-up) for a diagnosed failure."""
    current = cfg.silver_transform_path.read_text(encoding="utf-8")
    new_content = _render_new_content(current, fix_kind)
    diff = "".join(
        difflib.unified_diff(
            current.splitlines(keepends=True),
            new_content.splitlines(keepends=True),
            fromfile=f"a/{cfg.silver_transform_path.name}",
            tofile=f"b/{cfg.silver_transform_path.name}",
        )
    )
    existing = sorted(cfg.proposals_dir.glob("PROP-*.json"))
    number = len(existing) + 1
    proposal_id = f"PROP-{time.strftime('%Y%m%d')}-{number:03d}"
    try:
        target_display = str(cfg.silver_transform_path.relative_to(cfg.root))
    except ValueError:
        target_display = str(cfg.silver_transform_path)
    return Proposal(
        id=proposal_id,
        run_id=run_id,
        check_name=check_name,
        cause=cause,
        title=title,
        summary=summary,
        evidence=evidence,
        target_file=target_display,
        diff=diff,
        new_content=new_content,
        created_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    )


def save_proposal(cfg: Config, proposal: Proposal) -> dict[str, str]:
    """Persist a proposal as JSON (machine-readable), .diff and .md."""
    cfg.proposals_dir.mkdir(parents=True, exist_ok=True)
    paths = {
        "json": cfg.proposals_dir / f"{proposal.id}.json",
        "diff": cfg.proposals_dir / f"{proposal.id}.diff",
        "md": cfg.proposals_dir / f"{proposal.id}.md",
    }
    paths["json"].write_text(json.dumps(proposal.to_dict(), indent=2), encoding="utf-8")
    paths["diff"].write_text(proposal.diff, encoding="utf-8")
    paths["md"].write_text(render_markdown(proposal), encoding="utf-8")
    return {k: str(v) for k, v in paths.items()}


def load_proposal(cfg: Config, proposal_id: str) -> Proposal:
    path = cfg.proposals_dir / f"{proposal_id}.json"
    if not path.exists():
        raise FileNotFoundError(f"no such proposal: {proposal_id}")
    return Proposal(**json.loads(path.read_text(encoding="utf-8")))


def render_markdown(proposal: Proposal) -> str:
    """Human-readable proposal write-up (the pull-request description)."""
    evidence = "\n".join(f"- {item}" for item in proposal.evidence)
    return (
        f"# {proposal.id}: {proposal.title}\n\n"
        f"**Status:** {proposal.status}  \n"
        f"**Run:** {proposal.run_id}  \n"
        f"**Failing check:** {proposal.check_name}  \n"
        f"**Diagnosed cause:** {proposal.cause}  \n"
        f"**Target file:** `{proposal.target_file}`\n\n"
        f"## Summary\n\n{proposal.summary}\n\n"
        f"## Evidence\n\n{evidence}\n\n"
        f"## Diff\n\n```diff\n{proposal.diff}```\n\n"
        f"## Approval\n\n"
        f"This proposal was drafted by the DQ incident agent and is **pending "
        f"human review**. It changes nothing until a human applies it:\n\n"
        f"```bash\n"
        f"python scripts/apply_proposal.py --proposal {proposal.id} --approve\n"
        f"```\n"
    )
