import json

import pytest

import scripts.export_console_seed as ex
from src.processing.fee_engine import FeeEngine

pytestmark = pytest.mark.unit


@pytest.fixture(scope="module")
def engine() -> FeeEngine:
    return FeeEngine()


def test_fee_cases_match_fee_engine(engine):
    cases = ex.build_fee_cases(engine)
    assert len(cases) == len(ex.INSTRUMENTS) * len(ex.AMOUNTS)
    for case in cases:
        expected = engine.compute_fee(case["amountPaise"], case["instrumentType"])
        assert case["feePaise"] == expected.fee_paise
        assert case["gstPaise"] == expected.gst_paise
        assert case["netPaise"] == expected.net_paise
        assert case["netPaise"] == case["amountPaise"] - case["feePaise"]


def test_rate_card_covers_every_instrument(engine):
    card = ex.build_rate_card(engine)
    assert card["version"] == engine.config_version
    assert set(card["instruments"]) == set(ex.INSTRUMENTS)
    assert card["defaultMdrBps"] == int(engine.default_mdr_bps)
    assert card["defaultGstBps"] == round(engine.default_gst_pct * 100)
    for rate in card["instruments"].values():
        assert set(rate) == {"mdrBps", "gstBps", "tolerancePaise"}
        assert 0 <= rate["mdrBps"] <= 10000
        assert 0 <= rate["tolerancePaise"] <= 100


def test_render_seed_bundle_round_trips(engine):
    card = ex.build_rate_card(engine)
    seed = ex.build_seed([_mart_row("t1", 100000, "MATCHED", 97640)], engine)
    source = ex.render_seed_bundle(card, seed)
    assert "// GENERATED" in source

    def payload(const_name: str) -> str:
        start = source.index(f"const {const_name} = r'''") + len(f"const {const_name} = r'''")
        return source[start : source.index("'''", start)]

    assert json.loads(payload("seedRateCardJson")) == card
    assert json.loads(payload("seedTransactionsJson"))[0]["txnId"] == "t1"


def _mart_row(txn_id: str, amount: int, status: str, settled: int | None) -> dict:
    return {
        "transaction_id": txn_id,
        "amount_paise": amount,
        "merchant_id": "merchant-1",
        "instrument_type": "UPI",
        "gateway_status": "CAPTURED",
        "status": status,
        "bank_ref_id": f"bank-{txn_id}",
        "transacted_at": "2026-12-20 10:00:00",
        "matched_amount_paise": settled,
    }


def test_build_seed_enriches_rows_and_maps_unknown_status(engine):
    rows = [
        _mart_row("t1", 100000, "MATCHED", 97640),
        _mart_row("t2", 100000, "SOMETHING_NEW", None),
    ]
    seed = ex.build_seed(rows, engine)
    assert seed[0]["netPaise"] == engine.compute_fee(100000, "UPI").net_paise
    assert seed[0]["settledPaise"] == 97640
    assert seed[1]["status"] == "PENDING_RECONCILIATION"
    assert seed[1]["settledPaise"] is None
    assert all(r["isDemo"] is False for r in seed)


def test_build_summary_excludes_pending_from_rate():
    seed = [
        {"status": "MATCHED", "amountPaise": 100, "settledPaise": 100},
        {"status": "EXCEPTION_FEE_MISMATCH", "amountPaise": 100, "settledPaise": 60},
        {"status": "EXCEPTION_MISSING_WEBHOOK", "amountPaise": 50, "settledPaise": None},
        {"status": "PENDING_RECONCILIATION", "amountPaise": 70, "settledPaise": None},
    ]
    summary = ex.build_summary(seed)
    assert summary["matched"] == 1
    assert summary["exceptions"] == 2
    assert summary["matchRate"] == 0.3333
    assert summary["residualPaise"] == 40 + 50


def test_build_demo_csv_injects_faults(engine):
    rows = [_mart_row(f"t{i}", 100000, "MATCHED", 97640) for i in range(3)]
    seed = ex.build_seed(rows, engine)
    demo = ex.build_demo_csv(seed)
    assert len(demo) == 5
    assert all(len(row) == len(ex.SETTLEMENT_HEADER) for row in demo)
    txn_ids = [row[1] for row in demo]
    assert len(txn_ids) != len(set(txn_ids))  # one duplicate settlement
    assert any(row[10] == "USD" for row in demo)
    assert any(row[1] == "TXN-DOES-NOT-EXIST" for row in demo)


def test_build_demo_csv_needs_two_usable_rows(engine):
    seed = ex.build_seed([_mart_row("t1", 100000, "MATCHED", 97640)], engine)
    assert ex.build_demo_csv(seed) == []
