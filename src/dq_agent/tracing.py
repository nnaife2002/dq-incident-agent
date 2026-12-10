"""Structured tracing: every agent step is logged as one JSON line.

Each record carries a trace id (one per investigation), the step name, the
tool called and its arguments, a short output summary, and the duration in
milliseconds. The trace is the audit trail for *what the agent did and why*;
it is append-only and never contains row-level personal data.
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class TraceLogger:
    """Append-only JSON-lines tracer for one investigation."""

    path: Path
    trace_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])

    def _write(self, record: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, default=str) + "\n")

    def event(self, step: str, detail: dict[str, Any] | None = None) -> None:
        """Log a plain event (no tool call)."""
        self._write(
            {
                "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "trace_id": self.trace_id,
                "step": step,
                "detail": detail or {},
            }
        )

    def tool(self, name: str, args: dict[str, Any], result_summary: str, started: float) -> None:
        """Log a completed tool call with its duration."""
        self._write(
            {
                "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "trace_id": self.trace_id,
                "step": f"tool:{name}",
                "args": args,
                "result_summary": result_summary,
                "duration_ms": round((time.perf_counter() - started) * 1000, 1),
            }
        )


def timed(trace: TraceLogger, name: str, args: dict[str, Any]):
    """Context manager that logs a tool call on exit.

    Usage::

        with timed(trace, "query_table", {"table": "silver_orders"}) as record:
            rows = ...
            record["result_summary"] = f"{len(rows)} rows"
    """

    class _Timer:
        def __init__(self) -> None:
            self.started = time.perf_counter()
            self.result_summary = ""

        def __enter__(self) -> "_Timer":
            return self

        def __exit__(self, *exc: Any) -> None:
            trace.tool(name, args, self.result_summary, self.started)

    return _Timer()
