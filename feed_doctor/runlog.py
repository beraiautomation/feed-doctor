"""Structured run logs: one JSON object per line, so people and the agent can read them."""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TypeVar

T = TypeVar("T")


def now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class RunLog:
    def __init__(self, runs_dir: Path, run_id: str | None = None):
        self.run_id = run_id or datetime.now(UTC).strftime("%Y%m%dT%H%M%S%f") + "-" + uuid.uuid4().hex[:4]
        self.dir = runs_dir / self.run_id
        self.dir.mkdir(parents=True, exist_ok=True)
        self._fh = (self.dir / "events.jsonl").open("a")

    def event(self, event: str, level: str = "info", **fields: Any) -> None:
        rec = {"ts": now_iso(), "run_id": self.run_id, "level": level, "event": event, **fields}
        self._fh.write(json.dumps(rec, default=str) + "\n")
        self._fh.flush()

    def summary(self, data: dict) -> None:
        (self.dir / "summary.json").write_text(json.dumps({"run_id": self.run_id, **data}, indent=1, default=str))

    def close(self) -> None:
        self._fh.close()


def with_retries(fn: Callable[[], T], log: RunLog, what: str, tries: int = 3, base_delay: float = 0.2,
                 retry_on: tuple[type[BaseException], ...] = (OSError,)) -> T:
    """Run fn, retrying short-lived IO errors with backoff. Other errors fail at once."""
    for attempt in range(1, tries + 1):
        try:
            return fn()
        except retry_on as e:
            if attempt == tries:
                log.event("retry.gave_up", level="error", what=what, attempt=attempt, error=repr(e))
                raise
            log.event("retry", level="warn", what=what, attempt=attempt, error=repr(e))
            time.sleep(base_delay * 2 ** (attempt - 1))
    raise AssertionError("unreachable")
