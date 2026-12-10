"""Applying a proposal: the human approval gate.

The agent can draft a proposal but can never apply one. Applying is a
separate, explicit human action: ``scripts/apply_proposal.py --proposal
<id> --approve``. Without ``--approve`` this module refuses, full stop.

Every application is appended to the audit log (``logs/audit.log``) with the
proposal id, the target file, a backup location and a timestamp, so the
change is traceable after the fact.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

from dq_agent.config import Config
from dq_agent.proposals import Proposal, load_proposal, save_proposal


class ApprovalRequiredError(RuntimeError):
    """Raised when an apply is attempted without explicit human approval."""


def apply_proposal(cfg: Config, proposal_id: str, approve: bool, actor: str = "human") -> dict:
    """Apply a pending proposal. Requires ``approve=True``.

    Writes the proposal's new file content to the target file (keeping a
    ``.bak`` copy of the previous version), marks the proposal applied and
    appends an audit-log entry. Returns a summary dict.
    """
    if not approve:
        raise ApprovalRequiredError(
            f"refusing to apply {proposal_id}: explicit human approval is required "
            "(re-run with --approve)"
        )
    proposal: Proposal = load_proposal(cfg, proposal_id)
    if proposal.status == "applied":
        raise RuntimeError(f"{proposal_id} has already been applied")
    target = Path(proposal.target_file)
    if not target.is_absolute():
        # Proposals store the target as a repo-relative path.
        target = cfg.root / target
    if not target.exists():
        raise FileNotFoundError(f"target file missing: {target}")
    new_content = proposal.new_content
    compile(new_content, "<proposal>", "exec")  # never write uncompilable code
    backup = target.with_suffix(target.suffix + ".bak")
    backup.write_text(target.read_text(encoding="utf-8"), encoding="utf-8")
    target.write_text(new_content, encoding="utf-8")
    proposal.status = "applied"
    save_proposal(cfg, proposal)
    entry = {
        "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "actor": actor,
        "action": "apply_proposal",
        "proposal_id": proposal.id,
        "target_file": str(target),
        "backup_file": str(backup),
        "run_id": proposal.run_id,
        "check_name": proposal.check_name,
    }
    cfg.audit_path.parent.mkdir(parents=True, exist_ok=True)
    with cfg.audit_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry) + "\n")
    return {"proposal_id": proposal.id, "target": str(target), "backup": str(backup)}
