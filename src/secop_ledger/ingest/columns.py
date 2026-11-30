"""Which source columns we pull, and which we never pull.

Both lists come from the data contract (contracts/secop_contratos.yaml): edit them there.
Data minimization: personal data is not requested from the API, so it never reaches the disk.
The contract loader refuses a personal column in the selected list, and a test checks it too.
"""

from secop_ledger.contract import load

_CONTRACT = load()

# Columns we ask the API for (`$select`). Order = column order in the raw Parquet files.
SELECTED_COLUMNS: tuple[str, ...] = _CONTRACT.names

# Personal data: never requested. Listed so the rule is explicit and tested.
PII_COLUMNS: frozenset[str] = _CONTRACT.never_request
