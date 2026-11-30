"""The data contract with the source: load it, validate it, and compare the source with it.

The contract (contracts/secop_contratos.yaml) is the single source of truth for what we expect from
SECOP: which columns we request (and which we never request), their types, which are required and
which are tracked over time. `ingest/columns.py` and `silver/rules.py` read their lists from here.

Loading is strict: an unknown key, an unknown type, a duplicate column or a personal column in the
selected list stops the program at import time. A broken contract must never run silently.

Check the source by hand (one metadata request, nothing downloaded):
    uv run python -m secop_ledger.contract
"""

from __future__ import annotations

import logging
import sys
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path
from typing import Any

import yaml

log = logging.getLogger("secop_ledger.contract")

CONTRACT_PATH = Path(__file__).parent / "contracts" / "secop_contratos.yaml"

# What silver stores, and which Socrata types can feed it.
SOURCE_TYPES_FOR = {
    "text": {"text", "url", "number"},  # ids and codes: labels, even when the source says number
    "money": {"number"},
    "integer": {"number"},
    "timestamp": {"calendar_date", "floating_timestamp"},
}
COLUMN_KEYS = {"name", "source_type", "type", "description"}


class ContractError(ValueError):
    """The contract file itself is wrong."""


@dataclass(frozen=True)
class Column:
    name: str
    source_type: str
    type: str
    description: str = ""


@dataclass(frozen=True)
class Contract:
    id: str
    version: str
    columns: tuple[Column, ...]
    required: tuple[str, ...]  # a row without them goes to quarantine
    tracked: tuple[str, ...]  # SCD2; ORDER MATTERS (row_hash joins them in this order)
    never_request: frozenset[str]
    placeholders: tuple[str, ...]
    raw: dict[str, Any] = field(repr=False, compare=False)

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns)

    def of_type(self, type_: str) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns if c.type == type_)


@dataclass(frozen=True)
class SourceReport:
    """The source compared with the contract (from the dataset metadata, before downloading)."""

    missing: tuple[str, ...]  # contract columns the source doesn't have -> stop
    type_changes: dict[str, dict[str, str]]  # {column: {"expected": ..., "actual": ...}} -> warn

    @property
    def ok(self) -> bool:
        return not self.missing and not self.type_changes


def parse(data: dict[str, Any]) -> Contract:
    """Build and validate a contract from the parsed YAML (tests pass their own dicts)."""
    columns = []
    for i, raw in enumerate(data.get("columns") or []):
        where = f"column #{i + 1} ({raw.get('name', '?')})"
        unknown = set(raw) - COLUMN_KEYS
        if unknown:  # e.g. a description with a comma inside {...} splits into fake keys
            raise ContractError(f"{where}: unknown keys {sorted(unknown)} (quote the description?)")
        for key in ("name", "source_type", "type"):
            if not raw.get(key):
                raise ContractError(f"{where}: '{key}' is missing")
        if raw["type"] not in SOURCE_TYPES_FOR:
            raise ContractError(f"{where}: unknown type '{raw['type']}'")
        if raw["source_type"] not in SOURCE_TYPES_FOR[raw["type"]]:
            raise ContractError(
                f"{where}: source type '{raw['source_type']}' can't be stored as '{raw['type']}'"
            )
        columns.append(Column(**raw))

    names = [c.name for c in columns]
    if not names:
        raise ContractError("the contract has no columns")
    repeated = sorted({n for n in names if names.count(n) > 1})
    if repeated:
        raise ContractError(f"repeated columns: {repeated}")

    lists = {}
    for key in ("required_columns", "tracked_columns"):
        values = list(data.get(key) or [])
        if not values:
            raise ContractError(f"'{key}' is missing or empty")
        unknown = [v for v in values if v not in names]
        if unknown:
            raise ContractError(f"{key}: not contract columns: {unknown}")
        if len(set(values)) != len(values):
            raise ContractError(f"{key}: a column appears twice")
        lists[key] = tuple(values)

    never = frozenset((data.get("never_request") or {}).get("columns") or [])
    personal = sorted(set(names) & never)
    if personal:
        raise ContractError(f"personal columns in the selected list: {personal}")

    for key in ("id", "version"):
        if not data.get(key):
            raise ContractError(f"'{key}' is missing")
    return Contract(
        id=data["id"],
        version=str(data["version"]),
        columns=tuple(columns),
        required=lists["required_columns"],
        tracked=lists["tracked_columns"],
        never_request=never,
        placeholders=tuple(p.lower() for p in data.get("placeholders") or ()),
        raw=data,
    )


@cache
def load(path: Path = CONTRACT_PATH) -> Contract:
    with path.open(encoding="utf-8") as f:
        return parse(yaml.safe_load(f))


def compare_source(contract: Contract, source_types: dict[str, str]) -> SourceReport:
    """Compare the source's columns and types (Socrata `dataTypeName`) with the contract."""
    missing = tuple(c.name for c in contract.columns if c.name not in source_types)
    changes = {
        c.name: {"expected": c.source_type, "actual": source_types[c.name]}
        for c in contract.columns
        if c.name in source_types and source_types[c.name] != c.source_type
    }
    return SourceReport(missing=missing, type_changes=changes)


def main() -> int:
    """Compare today's source metadata with the contract, without downloading any row."""
    from secop_ledger.config import DATASET_ID, Settings
    from secop_ledger.ingest.socrata import SocrataClient, build_session

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    contract = load()
    client = SocrataClient(build_session(Settings.from_env().app_token), DATASET_ID)
    report = compare_source(contract, client.column_types())
    log.info("contract %s v%s: %d columns", contract.id, contract.version, len(contract.columns))
    for name in report.missing:
        log.error("missing in the source: %s", name)
    for name, change in report.type_changes.items():
        log.warning("type changed: %s %s -> %s", name, change["expected"], change["actual"])
    if report.ok:
        log.info("the source matches the contract")
    return 1 if report.missing else 0


if __name__ == "__main__":
    sys.exit(main())
