from __future__ import annotations

import json
from pathlib import Path

import pytest
from conftest import FIXTURE_PATH, SEED_PATH

from src.agent.snapshot import _date_prefix, _snapshot_id, load_snapshot


def test_fixture_snapshot_shape(fixture_snapshot):
    meta = fixture_snapshot.meta
    assert meta.source == "fixture:recon_cases.yaml"
    assert meta.batch_date == "2025-06-10"
    assert meta.case_count == 41
    assert len(fixture_snapshot.cases) == 41
    assert meta.snapshot_id.startswith("snap_")
    assert len(meta.snapshot_id) == 17

    counts: dict[str, int] = {}
    for row in fixture_snapshot.cases.values():
        counts[row.status] = counts.get(row.status, 0) + 1
    assert counts == {
        "MATCHED": 30,
        "EXCEPTION_FEE_MISMATCH": 7,
        "EXCEPTION_MISSING_WEBHOOK": 2,
        "EXCEPTION_CURRENCY_MISMATCH": 1,
        "EXCEPTION_REVERSAL": 1,
    }
    assert all(not row.bank_rows for row in fixture_snapshot.cases.values())


def test_fixture_case_wiring(fixture_snapshot):
    cc = fixture_snapshot.cases["a_cc"]
    assert cc.webhook is not None
    assert cc.webhook.leg == "WEBHOOK"
    assert cc.webhook.amount_paise == 100000
    assert cc.webhook.date == "2025-06-10"
    assert cc.webhook.row_id == "webhook:a_cc"
    assert len(cc.settlements) == 1
    settlement = cc.settlements[0]
    assert settlement.row_id == "s_a_cc"
    assert settlement.amount_paise == 97640
    assert settlement.date == "2025-06-11"
    assert settlement.reference == "br_a_cc"

    missing = fixture_snapshot.cases["f_cc"]
    assert missing.webhook is None
    assert len(missing.settlements) == 1

    refund = fixture_snapshot.cases["m_refund"]
    assert refund.webhook is not None
    assert refund.webhook.amount_paise == -2500
    assert refund.settlements == []


def test_fixture_snapshot_id_is_content_addressed():
    again = load_snapshot(FIXTURE_PATH)
    first = load_snapshot(FIXTURE_PATH)
    assert first.meta.snapshot_id == again.meta.snapshot_id
    assert _snapshot_id(b"abc") == _snapshot_id(b"abc")
    assert _snapshot_id(b"abc") != _snapshot_id(b"abd")


def test_date_prefix():
    assert _date_prefix(None) is None
    assert _date_prefix("   ") is None
    assert _date_prefix("2025-06-10T10:00:00Z") == "2025-06-10"


def test_bank_rows_attach_only_to_linked_cases(tmp_path: Path):
    path = tmp_path / "bank.yaml"
    path.write_text(
        """
meta:
  batch_date: 2025-06-10
webhooks:
  - id: t1
    amount_paise: 1000
    instrument: UPI
    currency: INR
    timestamp_utc: "2025-06-10T09:00:00Z"
  - amount_paise: 5
settlements:
  - tx: t1
    settled_amount_paise: 1000
    instrument: UPI
    currency: INR
  - tx: t1
    settlement_id: s2
    settled_amount_paise: 0
    settlement_date: "2025-06-11"
    instrument: UPI
    currency: INR
    bank_ref_id: br2
bank:
  statements:
    - link_tx: t1
      amount_paise: -500
    - amount_paise: 999
    - id: stmt3
      link_tx: t1
      amount_paise: 1000
      value_date: "2025-06-11"
      narrative: NEFT CREDIT
cases:
  - id: t1
    expect_status: MATCHED
  - id: t_unlinked
    expect_status: MATCHED
""",
        encoding="utf-8",
    )
    snapshot = load_snapshot(path)
    assert snapshot.meta.batch_date == "2025-06-10"
    t1 = snapshot.cases["t1"]
    assert t1.webhook is not None and t1.webhook.row_id == "webhook:t1"
    assert [row.row_id for row in t1.settlements] == ["settlement-0", "s2"]
    assert t1.settlements[0].date is None
    assert t1.settlements[1].reference == "br2"
    assert [(row.row_id, row.amount_paise) for row in t1.bank_rows] == [
        ("bank-0", -500),
        ("stmt3", 1000),
    ]
    assert t1.bank_rows[0].date is None
    assert t1.bank_rows[0].note == "recon_cases fixture statement"
    assert t1.bank_rows[1].date == "2025-06-11"
    assert t1.bank_rows[1].note == "NEFT CREDIT"
    other = snapshot.cases["t_unlinked"]
    assert other.webhook is None
    assert other.settlements == []
    assert other.bank_rows == []


def test_fixture_without_meta_has_no_batch_date(tmp_path: Path):
    path = tmp_path / "minimal.yml"
    path.write_text("cases:\n  - id: only\n    expect_status: MATCHED\n", encoding="utf-8")
    snapshot = load_snapshot(path)
    assert snapshot.meta.batch_date is None
    assert snapshot.meta.source == "fixture:minimal.yml"
    assert snapshot.cases["only"].webhook is None


@pytest.mark.parametrize(
    ("body", "match"),
    [
        ("[]", "must be a mapping"),
        ("webhooks: []\nsettlements:\n  - settled_amount_paise: 10\n", "missing tx"),
        ("cases:\n  - id: a\n", "missing id/expect_status"),
        (
            "cases:\n  - id: a\n    expect_status: MATCHED\n  - id: a\n    expect_status: MATCHED\n",
            "duplicate transaction id",
        ),
        ("cases: []\n", "snapshot has no cases"),
    ],
)
def test_fixture_validation(tmp_path: Path, body: str, match: str):
    path = tmp_path / "bad.yaml"
    path.write_text(body, encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        load_snapshot(path)


def test_seed_snapshot_shape(seed_snapshot):
    meta = seed_snapshot.meta
    assert meta.source == "console-seed:transactions.json"
    assert meta.batch_date is None
    assert meta.case_count == 2000
    assert len(seed_snapshot.cases) == 2000
    counts: dict[str, int] = {}
    for row in seed_snapshot.cases.values():
        counts[row.status] = counts.get(row.status, 0) + 1
    assert counts == {
        "MATCHED": 1858,
        "EXCEPTION_FEE_MISMATCH": 60,
        "PENDING_RECONCILIATION": 22,
        "EXCEPTION_MISSING_WEBHOOK": 48,
        "EXCEPTION_LATE_UNRESOLVED": 12,
    }


def test_seed_gross_placeholder_is_not_a_settlement(seed_snapshot):
    placeholder = seed_snapshot.cases["tx_0000001"]
    assert placeholder.status == "MATCHED"
    assert placeholder.webhook is not None
    assert placeholder.webhook.amount_paise == 25415
    # settledPaise == gross while netPaise is lower: exporter copied gross, so no settlement leg.
    assert placeholder.settlements == []

    zero_fee = seed_snapshot.cases["tx_0000003"]
    assert zero_fee.status == "MATCHED"
    assert len(zero_fee.settlements) == 1
    assert zero_fee.settlements[0].amount_paise == 222670
    assert zero_fee.settlements[0].note.endswith("transactedAt")


def test_seed_exception_rows(tmp_path: Path):
    rows = [
        {
            "txnId": "missing_wh",
            "status": "EXCEPTION_MISSING_WEBHOOK",
            "amountPaise": 100,
            "settledPaise": None,
            "currency": "INR",
            "instrumentType": "UPI",
            "merchantId": "m1",
            "transactedAt": "2025-01-02T03:04:05Z",
            "bankRefId": "b1",
            "netPaise": 50,
        },
        {
            "txnId": "bool_amount",
            "status": "PENDING_RECONCILIATION",
            "amountPaise": True,
            "settledPaise": True,
            "currency": None,
            "instrumentType": None,
            "merchantId": None,
            "transactedAt": "  ",
            "netPaise": 0,
        },
        {
            "txnId": "nullable",
            "status": "MATCHED",
            "amountPaise": 100,
            "settledPaise": None,
            "netPaise": 100,
            "currency": "INR",
            "instrumentType": "UPI",
            "merchantId": "m2",
            "transactedAt": "2025-01-02 03:04:05 UTC",
            "bankRefId": "b2",
        },
    ]
    path = tmp_path / "seed.json"
    path.write_text(json.dumps(rows), encoding="utf-8")
    snapshot = load_snapshot(path)

    missing = snapshot.cases["missing_wh"]
    assert missing.webhook is None
    assert missing.settlements == []

    bools = snapshot.cases["bool_amount"]
    assert bools.webhook is not None
    assert bools.webhook.amount_paise is None
    assert bools.webhook.date is None
    assert bools.settlements == []

    nullable = snapshot.cases["nullable"]
    assert nullable.webhook is not None
    assert nullable.webhook.date == "2025-01-02"
    assert nullable.settlements == []


@pytest.mark.parametrize(
    ("body", "match"),
    [
        ("{}", "JSON array"),
        ("[1]", "missing txnId/status"),
        ('[{"txnId": "a"}]', "missing txnId/status"),
        (
            '[{"txnId": "a", "status": "MATCHED"}, {"txnId": "a", "status": "MATCHED"}]',
            "duplicate transaction id",
        ),
    ],
)
def test_seed_validation(tmp_path: Path, body: str, match: str):
    path = tmp_path / "bad.json"
    path.write_text(body, encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        load_snapshot(path)


def test_seed_unknown_status_keeps_webhook(tmp_path: Path):
    path = tmp_path / "odd.json"
    path.write_text(
        json.dumps(
            [
                {
                    "txnId": "odd",
                    "status": "SOMETHING_ELSE",
                    "amountPaise": 10,
                    "settledPaise": 10,
                    "netPaise": 10,
                    "currency": "INR",
                    "instrumentType": "UPI",
                    "merchantId": "m",
                    "transactedAt": "2025-01-01",
                    "bankRefId": "ref",
                }
            ]
        ),
        encoding="utf-8",
    )
    snapshot = load_snapshot(path)
    odd = snapshot.cases["odd"]
    assert odd.webhook is not None
    assert odd.settlements[0].amount_paise == 10


def test_load_snapshot_rejects_missing_and_unsupported(tmp_path: Path):
    with pytest.raises(FileNotFoundError, match="snapshot file not found"):
        load_snapshot(tmp_path / "nope.json")
    path = tmp_path / "snapshot.csv"
    path.write_text("a,b", encoding="utf-8")
    with pytest.raises(ValueError, match="unsupported snapshot format"):
        load_snapshot(path)


def test_checked_in_paths_exist():
    assert FIXTURE_PATH.is_file()
    assert SEED_PATH.is_file()
