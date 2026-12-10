"""dq-incident-agent: an agentic data-quality incident responder.

Watches data-quality check results on a small Delta Lake pipeline, and when a
check fails it investigates (bronze/silver tables + run logs), identifies the
offending records and the likely cause, and drafts a fix as a pull-request-ready
diff. The agent never applies a fix itself: every proposal waits for explicit
human approval (see scripts/apply_proposal.py).
"""

__version__ = "0.1.0"
