from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from src.agent.iceberg_snapshot import (
    export_fixture_yaml,
    load_iceberg_snapshot,
    snapshot_to_fixture_dict,
)


class _Frame:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return iter(self._rows)


class _FakeSpark:
    def __init__(self, tables):
        self.tables = tables
        self.calls: list[str] = []

    def table(self, name):
        self.calls.append(name)
        return _Frame(self.tables[name])


class _RowAsDict:
    def __init__(self, **fields):
        self._fields = fields

    def asDict(self, recursive=False):
        assert recursive is True
        return dict(self._fields)


class _RowFields:
    __fields__ = ("transaction_id", "reconciliation_status", "amount_paise")

    def __init__(self, transaction_id, reconciliation_status, amount_paise):
        self.transaction_id = transaction_id
        self.reconciliation_status = reconciliation_status
        self.amount_paise = amount_paise


def _spark():
    return _FakeSpark(
        {
            "nessie.db.webhooks": [
                _RowAsDict(
                    transaction_id="w1",
                    reconciliation_status="MATCHED",
                    amount_paise="100000",
                    instrument_type="CREDIT_CARD",
                    merchant_id="m1",
                    currency="INR",
                    timestamp_utc="2025-06-10T10:00:00.000Z",
                    bank_ref_id="br1",
                ),
                {
                    "transaction_id": "w2",
                    "reconciliation_status": "EXCEPTION_MISSING_WEBHOOK",
                    "amount_paise": 5000,
                },
                _RowFields("w3", "EXCEPTION_FEE_MISMATCH", True),
            ],
            "nessie.db.settlements": [
                {
                    "transaction_id": "w1",
                    "settlement_id": "s1",
                    "settled_amount_paise": 97640,
                    "settlement_date": "2025-06-11T00:00:00",
                    "instrument_type": "CREDIT_CARD",
                    "merchant_id": "m1",
                    "currency": "INR",
                    "bank_ref_id": "br1",
                },
                {
                    "transaction_id": "w1",
                    "settled_amount_paise": "not-a-number",
                    "settlement_date": "weird-date",
                },
            ],
            "nessie.db.bank_rows": [
                {
                    "transaction_id": "w1",
                    "statement_id": "b1",
                    "amount_paise": -50000,
                    "value_date": "2025-06-11Z",
                    "narrative": "chargeback",
                },
                {
                    "transaction_id": "w1",
                    "amount_paise": True,
                    "value_date": "2025-06-12",
                },
            ],
        }
    )


def test_load_iceberg_snapshot_full_and_deterministic():
    spark = _spark()
    snapshot = load_iceberg_snapshot(
        spark,
        settlements_table="nessie.db.settlements",
        bank_rows_table="nessie.db.bank_rows",
        batch_date="2025-06-10",
    )
    assert spark.calls == [
        "nessie.db.settlements",
        "nessie.db.bank_rows",
        "nessie.db.webhooks",
    ]
    assert snapshot.meta.source == "iceberg:nessie.db.webhooks"
    assert snapshot.meta.batch_date == "2025-06-10"
    assert snapshot.meta.case_count == 3
    assert list(snapshot.cases) == ["w1", "w2", "w3"]

    w1 = snapshot.cases["w1"]
    assert w1.webhook is not None
    assert w1.webhook.row_id == "webhook:w1"
    assert w1.webhook.amount_paise == 100000
    assert w1.webhook.date == "2025-06-10"
    assert w1.webhook.reference == "br1"
    assert w1.webhook.note == "iceberg webhooks table"
    assert [row.row_id for row in w1.settlements] == ["s1", "settlement-1"]
    assert w1.settlements[0].amount_paise == 97640
    assert w1.settlements[0].date == "2025-06-11"
    assert w1.settlements[0].note == "iceberg settlement table"
    assert w1.settlements[1].amount_paise is None
    assert w1.settlements[1].date == "weird-date"
    assert [row.row_id for row in w1.bank_rows] == ["b1", "bank-1"]
    assert w1.bank_rows[0].amount_paise == -50000
    assert w1.bank_rows[0].date == "2025-06-11"
    assert w1.bank_rows[0].note == "chargeback"
    assert w1.bank_rows[1].amount_paise is None
    assert w1.bank_rows[1].note == "iceberg bank statement table"

    w2 = snapshot.cases["w2"]
    assert w2.webhook is None
    assert w2.status == "EXCEPTION_MISSING_WEBHOOK"
    w3 = snapshot.cases["w3"]
    assert w3.webhook is not None and w3.webhook.amount_paise is None
    assert w3.webhook.date is None

    again = load_iceberg_snapshot(
        _spark(),
        settlements_table="nessie.db.settlements",
        bank_rows_table="nessie.db.bank_rows",
        batch_date="2025-06-10",
    )
    assert again.meta.snapshot_id == snapshot.meta.snapshot_id


def test_load_iceberg_snapshot_webhooks_only():
    spark = _FakeSpark(
        {
            "custom_hooks": [
                {"transaction_id": "t1", "reconciliation_status": "PENDING_RECONCILIATION"}
            ]
        }
    )
    snapshot = load_iceberg_snapshot(spark, webhooks_table="custom_hooks")
    assert spark.calls == ["custom_hooks"]
    assert snapshot.meta.batch_date is None
    assert snapshot.meta.case_count == 1
    assert snapshot.cases["t1"].webhook is not None
    assert snapshot.cases["t1"].settlements == []
    assert snapshot.cases["t1"].bank_rows == []


@pytest.mark.parametrize("table", ["", "bad name", "bad;drop", "x'y"])
def test_load_iceberg_rejects_bad_table_names(table):
    with pytest.raises(ValueError, match="invalid table name"):
        load_iceberg_snapshot(_FakeSpark({}), webhooks_table=table)
    with pytest.raises(ValueError, match="invalid table name"):
        load_iceberg_snapshot(
            _FakeSpark({}),
            webhooks_table="ok",
            settlements_table=table,
        )
    with pytest.raises(ValueError, match="invalid table name"):
        load_iceberg_snapshot(
            _FakeSpark({}),
            webhooks_table="ok",
            bank_rows_table=table,
        )


def test_load_iceberg_validation_errors():
    base = [{"transaction_id": "t1", "reconciliation_status": "MATCHED"}]
    with pytest.raises(ValueError, match=r"settlement row\[0\] missing transaction_id"):
        load_iceberg_snapshot(
            _FakeSpark(
                {
                    "nessie.db.webhooks": base,
                    "nessie.db.settlements": [{"settlement_id": "s1"}],
                }
            ),
            settlements_table="nessie.db.settlements",
        )
    with pytest.raises(ValueError, match=r"bank row\[0\] missing transaction_id"):
        load_iceberg_snapshot(
            _FakeSpark(
                {
                    "nessie.db.webhooks": base,
                    "nessie.db.bank_rows": [{"statement_id": "b1"}],
                }
            ),
            bank_rows_table="nessie.db.bank_rows",
        )
    with pytest.raises(ValueError, match="missing transaction_id/reconciliation_status"):
        load_iceberg_snapshot(_FakeSpark({"nessie.db.webhooks": [{"transaction_id": "t1"}]}))
    with pytest.raises(ValueError, match="missing transaction_id/reconciliation_status"):
        load_iceberg_snapshot(
            _FakeSpark({"nessie.db.webhooks": [{"reconciliation_status": "MATCHED"}]})
        )
    with pytest.raises(ValueError, match="duplicate transaction id in snapshot: t1"):
        load_iceberg_snapshot(_FakeSpark({"nessie.db.webhooks": base + base}))
    with pytest.raises(ValueError, match="snapshot has no cases"):
        load_iceberg_snapshot(_FakeSpark({"nessie.db.webhooks": []}))
    with pytest.raises(ValueError, match="reference unknown transactions: ghost"):
        load_iceberg_snapshot(
            _FakeSpark(
                {
                    "nessie.db.webhooks": base,
                    "nessie.db.settlements": [{"transaction_id": "ghost"}],
                }
            ),
            settlements_table="nessie.db.settlements",
        )
    with pytest.raises(ValueError, match="reference unknown transactions: ghost"):
        load_iceberg_snapshot(
            _FakeSpark(
                {
                    "nessie.db.webhooks": base,
                    "nessie.db.bank_rows": [{"transaction_id": "ghost"}],
                }
            ),
            bank_rows_table="nessie.db.bank_rows",
        )


def test_snapshot_to_fixture_dict_and_export(tmp_path):
    snapshot = load_iceberg_snapshot(
        _spark(),
        settlements_table="nessie.db.settlements",
        bank_rows_table="nessie.db.bank_rows",
        batch_date="2025-06-10",
    )
    data = snapshot_to_fixture_dict(snapshot)
    assert data["meta"] == {"batch_date": "2025-06-10"}
    assert len(data["webhooks"]) == 2
    assert data["webhooks"][0] == {
        "id": "w1",
        "amount_paise": 100000,
        "instrument_type": "CREDIT_CARD",
        "merchant_id": "m1",
        "currency": "INR",
        "timestamp_utc": "2025-06-10",
        "reference": "br1",
    }
    assert data["webhooks"][1]["id"] == "w3"
    assert data["webhooks"][1]["amount_paise"] is None
    assert len(data["settlements"]) == 2
    assert data["settlements"][0] == {
        "tx": "w1",
        "settlement_id": "s1",
        "settled_amount_paise": 97640,
        "settlement_date": "2025-06-11",
        "instrument_type": "CREDIT_CARD",
        "merchant_id": "m1",
        "currency": "INR",
        "bank_ref_id": "br1",
    }
    assert data["settlements"][1]["tx"] == "w1"
    assert len(data["bank"]["statements"]) == 2
    assert data["bank"]["statements"][0] == {
        "id": "b1",
        "link_tx": "w1",
        "amount_paise": -50000,
        "value_date": "2025-06-11",
        "narrative": "chargeback",
    }
    assert data["cases"] == [
        {"id": "w1", "expect_status": "MATCHED"},
        {"id": "w2", "expect_status": "EXCEPTION_MISSING_WEBHOOK"},
        {"id": "w3", "expect_status": "EXCEPTION_FEE_MISMATCH"},
    ]

    target = export_fixture_yaml(snapshot, tmp_path / "nested" / "out.yaml")
    assert isinstance(target, Path)
    assert target.exists()
    assert yaml.safe_load(target.read_text(encoding="utf-8")) == data
