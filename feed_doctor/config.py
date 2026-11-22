"""Pipeline settings that people (or an approved fix) can change without touching code.

The file lives at <home>/config.json. Only the keys listed in ALLOWED can be set, so a
proposed fix can't sneak in anything else. Setting a key to null in a patch removes it.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

from .contracts import PARTNERS

DEFAULT_THRESHOLDS = {
    "dup_key_max": 0.01, "bad_code_max": 0.01, "outside_day_max": 0.02,
    "orphan_warn": 0.02, "volume_min_ratio": 0.5,
}

# Per-partner settings and what each one does.
PARTNER_KEYS = {
    "rename_columns": "dict: rename file columns before checks, e.g. {\"loinc\": \"loinc_code\"}",
    "drop_exact_duplicates": "bool: drop rows that are exact copies of another row in the same file",
    "code_map": "dict: replace lab codes before checks, e.g. {\"GLU\": \"2345-7\"}",
    "source_timezone": "str: the partner's times are local in this IANA zone (e.g. America/New_York); convert to UTC",
    "value_strip_units": "bool: take the leading number out of text like '98.2 mg/dL'",
    "quarantine_null_patient": "bool: move rows with no patient_id to a quarantine table and load the rest",
    "type_overrides": "dict: change a contract column type, e.g. {\"value\": \"Float64\"}",
}

TYPE_NAMES = {"String", "Float64", "Int64", "Date"}


class ConfigError(ValueError):
    pass


def defaults() -> dict:
    return {"partners": {p: {} for p in PARTNERS}, "thresholds": dict(DEFAULT_THRESHOLDS)}


def path_for(home: Path) -> Path:
    return home / "config.json"


def load(home: Path) -> dict:
    cfg = defaults()
    f = path_for(home)
    if f.exists():
        cfg = merge(cfg, json.loads(f.read_text()))
    validate(cfg)
    return cfg


def save(home: Path, cfg: dict) -> None:
    validate(cfg)
    path_for(home).write_text(json.dumps(cfg, indent=1, sort_keys=True))


def merge(base: dict, patch: dict) -> dict:
    """Deep-merge patch into a copy of base. A None value deletes the key."""
    out = copy.deepcopy(base)
    for k, v in patch.items():
        if v is None:
            out.pop(k, None)
        elif isinstance(v, dict) and isinstance(out.get(k), dict) and k not in ("rename_columns", "code_map",
                                                                              "type_overrides"):
            out[k] = merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def validate(cfg: dict) -> None:
    bad = set(cfg) - {"partners", "thresholds"}
    if bad:
        raise ConfigError(f"unknown top-level keys: {sorted(bad)}")
    for k, v in cfg.get("thresholds", {}).items():
        if k not in DEFAULT_THRESHOLDS:
            raise ConfigError(f"unknown threshold {k!r}")
        if not isinstance(v, (int, float)) or not 0 <= v <= 1:
            raise ConfigError(f"threshold {k} must be a number from 0 to 1")
    for partner, opts in cfg.get("partners", {}).items():
        if partner not in PARTNERS:
            raise ConfigError(f"unknown partner {partner!r}")
        for k, v in opts.items():
            if k not in PARTNER_KEYS:
                raise ConfigError(f"unknown setting {partner}.{k}")
            if k in ("rename_columns", "code_map", "type_overrides") and not (
                    isinstance(v, dict) and all(isinstance(a, str) and isinstance(b, str) for a, b in v.items())):
                raise ConfigError(f"{partner}.{k} must map text to text")
            if k == "type_overrides" and set(v.values()) - TYPE_NAMES:
                raise ConfigError(f"{partner}.type_overrides types must be one of {sorted(TYPE_NAMES)}")
            if k in ("drop_exact_duplicates", "value_strip_units", "quarantine_null_patient") and not isinstance(v, bool):
                raise ConfigError(f"{partner}.{k} must be true or false")
            if k == "source_timezone":
                from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
                try:
                    ZoneInfo(v)
                except (ZoneInfoNotFoundError, TypeError, ValueError) as e:
                    raise ConfigError(f"{partner}.source_timezone {v!r} is not a time zone") from e


def apply_patch(home: Path, patch: dict) -> tuple[dict, dict]:
    """Return (old, new) config after applying patch. Does not save."""
    old = load(home)
    new = merge(old, patch)
    validate(new)
    return old, new


def describe() -> dict[str, Any]:
    return {"thresholds": DEFAULT_THRESHOLDS, "partner_settings": PARTNER_KEYS}
