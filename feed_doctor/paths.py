"""Where everything lives. Set FEED_DOCTOR_HOME to use another folder."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Paths:
    home: Path

    @property
    def landing(self) -> Path:  # files the partners drop
        return self.home / "landing"

    @property
    def lake(self) -> Path:  # Delta tables: bronze, silver, gold, state
        return self.home / "lake"

    @property
    def runs(self) -> Path:  # one folder of logs per run
        return self.home / "runs"

    @property
    def faults(self) -> Path:  # answer key for injected faults
        return self.home / "faults"

    def table(self, layer: str, name: str) -> str:
        return str(self.lake / layer / name)

    def file_for(self, partner: str, day: str, fmt: str) -> Path:
        return self.landing / partner / day / f"{partner}_{day}.{fmt}"


def default_paths() -> Paths:
    return Paths(Path(os.environ.get("FEED_DOCTOR_HOME", "data")).resolve())
