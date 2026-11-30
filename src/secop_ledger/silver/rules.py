"""Silver rules: column types, required columns, placeholders and quality thresholds.

Every rule here comes from the profile of day 1 (docs/data-model.md, section 4). The column lists
are read from the data contract; the flag thresholds live here, in one place, not inside the SQL.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from secop_ledger.contract import load

# --- Types, required, placeholders, tracked: from the data contract ------------------------------
# (contracts/secop_contratos.yaml is the single source of truth: edit them there)
_CONTRACT = load()

MONEY_COLUMNS: tuple[str, ...] = _CONTRACT.of_type("money")
INTEGER_COLUMNS: tuple[str, ...] = _CONTRACT.of_type("integer")
DATE_COLUMNS: tuple[str, ...] = _CONTRACT.of_type("timestamp")
# Everything else stays text. Ids and codes too: they are labels, not numbers
# (a code like "0123" would lose its leading zero as a number).
TEXT_COLUMNS: tuple[str, ...] = _CONTRACT.of_type("text")

SQL_TYPES = {
    **{c: "DECIMAL(38, 2)" for c in MONEY_COLUMNS},
    **{c: "BIGINT" for c in INTEGER_COLUMNS},
    **{c: "TIMESTAMP" for c in DATE_COLUMNS},
}

# Quarantine: a row without these can't be used.
REQUIRED_COLUMNS: tuple[str, ...] = _CONTRACT.required

# Placeholders: text that means "unknown" -> NULL (compared in lower case).
PLACEHOLDERS: tuple[str, ...] = _CONTRACT.placeholders

# Change detection: the columns that open a new version (SCD Type 2).
TRACKED_COLUMNS: tuple[str, ...] = _CONTRACT.tracked

# --- Flags: usable but suspicious rows (kept in silver, never deleted) ---------------------------
# Biggest real contracts in Colombia (4G roads) are a few trillion COP. 10 trillion is far above.
MAX_CONTRACT_VALUE = Decimal("10000000000000")  # 10 billones COP
MAX_ADDED_DAYS = 3650  # 10 years
MIN_PLAUSIBLE_DATE = date(1990, 1, 1)
MAX_PLAUSIBLE_DATE = date(2100, 1, 1)
