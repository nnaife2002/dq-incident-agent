#!/usr/bin/env python3
"""Apply a drafted proposal — the human approval gate.

Usage:
    python scripts/apply_proposal.py --proposal PROP-20261210-001 [--approve] [--dry-run]

Without --approve this script prints the proposal and refuses to apply it.
With --approve it writes the proposal's new transform file (keeping a .bak
backup) and appends an entry to logs/audit.log.
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from dq_agent.apply import ApprovalRequiredError, apply_proposal
from dq_agent.config import Config
from dq_agent.proposals import load_proposal, render_markdown


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proposal", required=True, help="proposal id, e.g. PROP-20261210-001")
    parser.add_argument("--approve", action="store_true", help="explicit human approval to apply")
    parser.add_argument("--dry-run", action="store_true", help="print the proposal without applying it")
    args = parser.parse_args()

    cfg = Config()
    proposal = load_proposal(cfg, args.proposal)
    print(render_markdown(proposal))
    if args.dry_run or not args.approve:
        print("Not applied. Re-run with --approve to apply this proposal.")
        sys.exit(0)
    try:
        result = apply_proposal(cfg, args.proposal, approve=True)
    except ApprovalRequiredError as exc:
        print(f"Refused: {exc}")
        sys.exit(1)
    print(f"Applied {result['proposal_id']} -> {result['target']}")
    print(f"Backup of the previous version: {result['backup']}")
    print("Audit entry appended to logs/audit.log")


if __name__ == "__main__":
    main()
