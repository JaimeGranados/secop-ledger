"""Data contract tests: the real contract is valid, the loader refuses broken contracts, and the
source is compared with it correctly. No network."""

from __future__ import annotations

import copy

import pytest

from secop_ledger.contract import ContractError, compare_source, load, parse
from secop_ledger.ingest.columns import PII_COLUMNS, SELECTED_COLUMNS
from secop_ledger.silver import rules

# --- The real contract ---------------------------------------------------------------------------

def test_the_real_contract_loads():
    c = load()
    assert len(c.columns) == 57 and len(c.never_request) == 20
    assert c.version


def test_tracked_columns_keep_their_order():
    # row_hash joins these values IN THIS ORDER. A new order = a new hash for every contract =
    # every contract "changed" the next day. Change this test only together with a full rebuild.
    assert rules.TRACKED_COLUMNS == (
        "estado_contrato",
        "valor_del_contrato",
        "valor_facturado",
        "valor_pagado",
        "valor_pendiente_de_pago",
        "dias_adicionados",
        "fecha_de_fin_del_contrato",
    )


def test_the_code_reads_its_lists_from_the_contract():
    c = load()
    assert SELECTED_COLUMNS == c.names
    assert PII_COLUMNS == c.never_request
    assert rules.REQUIRED_COLUMNS == ("id_contrato", "fecha_de_firma", "valor_del_contrato",
                                      "estado_contrato")
    # Every selected column has exactly one silver type.
    typed = (rules.MONEY_COLUMNS, rules.INTEGER_COLUMNS, rules.DATE_COLUMNS, rules.TEXT_COLUMNS)
    assert sorted(n for group in typed for n in group) == sorted(SELECTED_COLUMNS)


def test_ids_that_the_source_calls_numbers_stay_text():
    by_name = {c.name: c for c in load().columns}
    for name in ("codigo_entidad", "nit_entidad"):
        assert by_name[name].source_type == "number" and by_name[name].type == "text"


# --- The loader refuses a broken contract --------------------------------------------------------

def _valid():
    return copy.deepcopy(load().raw)


def _column(data, name):
    return next(c for c in data["columns"] if c["name"] == name)


def test_an_unknown_key_is_refused():
    # What a comma inside a {...} description does in YAML: it splits into a fake key.
    data = _valid()
    _column(data, "nit_entidad")["kept as text"] = None
    with pytest.raises(ContractError, match="unknown keys"):
        parse(data)


def test_a_source_type_that_cant_feed_the_silver_type_is_refused():
    data = _valid()
    _column(data, "valor_pagado")["source_type"] = "text"  # text can't be money
    with pytest.raises(ContractError, match="can't be stored as 'money'"):
        parse(data)


def test_an_unknown_type_is_refused():
    data = _valid()
    _column(data, "valor_pagado")["type"] = "float"
    with pytest.raises(ContractError, match="unknown type"):
        parse(data)


def test_a_personal_column_in_the_selected_list_is_refused():
    data = _valid()
    data["columns"].append({"name": "documento_proveedor", "source_type": "text", "type": "text"})
    with pytest.raises(ContractError, match="personal columns"):
        parse(data)


def test_a_repeated_column_is_refused():
    data = _valid()
    data["columns"].append(dict(_column(data, "valor_pagado")))
    with pytest.raises(ContractError, match="repeated"):
        parse(data)


def test_a_tracked_column_that_is_not_selected_is_refused():
    data = _valid()
    data["tracked_columns"].append("no_such_column")
    with pytest.raises(ContractError, match="not contract columns"):
        parse(data)


# --- The source compared with the contract -------------------------------------------------------

def _source_types():
    return {c.name: c.source_type for c in load().columns} | {"some_new_column": "text"}


def test_a_source_that_matches_is_ok_and_new_source_columns_are_ignored():
    report = compare_source(load(), _source_types())
    assert report.ok and report.missing == () and report.type_changes == {}


def test_missing_columns_and_type_changes_are_reported():
    types = _source_types()
    del types["fecha_de_firma"]
    types["valor_pagado"] = "text"

    report = compare_source(load(), types)

    assert report.missing == ("fecha_de_firma",)
    assert report.type_changes == {"valor_pagado": {"expected": "number", "actual": "text"}}
    assert not report.ok
