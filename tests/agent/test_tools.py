from __future__ import annotations

from datetime import date

import pytest
from agentkit import bk, case, snap, st, wh

from src.agent.models import LegRow
from src.agent.tools import ReconTools, _collect_ints, _parse_iso_date, fold_settlements


def test_fold_settlements_empty():
    assert fold_settlements([]) is None


def test_fold_collapses_identical_redeliveries():
    rows = [
        st("s2", 97640, date="2025-06-11", reference="br1"),
        st("s1", 97640, date="2025-06-11", reference="br1"),
        st("s3", 97640, date="2025-06-11", reference="br1"),
    ]
    folded = fold_settlements(rows)
    assert folded is not None
    assert folded.total_paise == 97640
    assert folded.row_count == 3
    assert folded.distinct_count == 1
    assert folded.collapsed_count == 2
    assert folded.partial is False
    assert folded.bank_ref_ids == ["br1"]
    assert folded.effective_date == "2025-06-11"


def test_fold_sums_instalments_and_picks_latest_row():
    rows = [
        st("s1", 400, date="2025-06-11", reference="br_a", instrument="UPI", currency="INR"),
        st(
            "s2",
            600,
            date="2025-06-12",
            reference="br_b",
            instrument="WALLET",
            merchant="m_latest",
            currency="USD",
        ),
        st("s0", 400, date="2025-06-11", reference="br_a", instrument="UPI", currency="INR"),
    ]
    folded = fold_settlements(rows)
    assert folded is not None
    assert folded.total_paise == 1000
    assert folded.row_count == 3
    assert folded.distinct_count == 2
    assert folded.collapsed_count == 1
    assert folded.partial is True
    assert folded.effective_date == "2025-06-12"
    assert folded.instrument_type == "WALLET"
    assert folded.merchant_id == "m_latest"
    assert folded.currency == "USD"
    assert folded.bank_ref_ids == ["br_a", "br_b"]


def test_fold_handles_null_amounts_refs_and_ties():
    rows = [
        LegRow(
            row_id="b",
            leg="SETTLEMENT",
            amount_paise=None,
            date="2025-06-11",
            reference=None,
            instrument_type="CREDIT_CARD",
        ),
        LegRow(
            row_id="a",
            leg="SETTLEMENT",
            amount_paise=None,
            date="2025-06-11",
            reference=None,
            instrument_type="UPI",
        ),
    ]
    folded = fold_settlements(rows)
    assert folded is not None
    assert folded.total_paise == 0
    # Identical (amount, date, reference) keys collapse; sorted by row_id, "a" wins.
    assert folded.distinct_count == 1
    assert folded.collapsed_count == 1
    assert folded.partial is False
    assert folded.bank_ref_ids == []
    assert folded.instrument_type == "UPI"
    assert folded.effective_date == "2025-06-11"


def test_parse_iso_date_and_collect_ints():
    assert _parse_iso_date(None) is None
    assert _parse_iso_date("") is None
    assert _parse_iso_date("not-a-date") is None
    assert _parse_iso_date("2025-06-11") == date(2025, 6, 11)
    assert _parse_iso_date("2025-06-11T00:00:00Z") == date(2025, 6, 11)

    found: set[int] = set()
    _collect_ints({"a": 1, "b": True, "c": None, "d": "text"}, found)
    _collect_ints([2, False, 3], found)
    _collect_ints((4, 5), found)
    _collect_ints(7, found)
    _collect_ints("ignored", found)
    assert found == {1, 2, 3, 4, 5, 7}


def test_collect_fixture_cc_case(fixture_tools):
    context = fixture_tools.collect("a_cc")
    assert context.summary.status == "MATCHED"
    assert context.fee_quote is not None
    quote = context.fee_quote
    assert quote.gross_paise == 100000
    assert quote.rate_bps == 200
    assert quote.fee_before_gst_paise == 2000
    assert quote.gst_paise == 360
    assert quote.fee_paise == 2360
    assert quote.net_paise == 97640
    assert quote.tolerance_paise == 1
    assert quote.date_used == "2025-06-11"
    assert quote.date_source == "settlement"
    assert quote.instrument_known is True
    assert quote.date_in_rate_history is True

    assert context.folded is not None
    assert context.folded.total_paise == 97640
    assert context.variance_paise == 0
    assert context.within_tolerance is True

    refs = {item.ref_id for item in context.evidence}
    assert refs == {"snapshot:a_cc", "webhook:a_cc", "settlement:0:s_a_cc", "fee:a_cc"}
    assert context.tool_trace[0].startswith("get_transaction(a_cc) -> status=MATCHED")
    assert any(step.startswith("fold_settlements()") for step in context.tool_trace)
    assert any(step.startswith("explain_fee() -> net=97640") for step in context.tool_trace)
    assert context.tool_trace[-1] == "list_evidence() -> 4 refs"
    assert 97640 in context.allowed_amounts
    assert 0 in context.allowed_amounts


def test_collect_is_cached(fixture_tools):
    first = fixture_tools.collect("a_cc")
    second = fixture_tools.collect("a_cc")
    assert first is second


def test_collect_upi_zero_fee_and_two_part_instalments(fixture_tools):
    upi = fixture_tools.collect("a_upi")
    assert upi.fee_quote is not None
    assert upi.fee_quote.fee_paise == 0
    assert upi.variance_paise == 0

    split = fixture_tools.collect("j_two_parts")
    assert split.folded is not None
    assert split.folded.partial is True
    assert split.folded.total_paise == 1000
    assert split.variance_paise == 0
    assert split.within_tolerance is True
    settlement_refs = [r.ref_id for r in split.evidence if r.source == "SETTLEMENT"]
    assert settlement_refs == ["settlement:0:s_j1a", "settlement:1:s_j1b"]


def test_collect_missing_legs_and_refund(fixture_tools):
    missing = fixture_tools.collect("f_cc")
    assert missing.fee_quote is None
    assert missing.variance_paise is None
    assert missing.within_tolerance is None
    assert missing.summary.amount_paise is None
    assert missing.summary.settled_paise == 97640
    assert any(step.startswith("get_transaction(f_cc)") for step in missing.tool_trace)
    assert not any(step.startswith("explain_fee") for step in missing.tool_trace)

    refund = fixture_tools.collect("m_refund")
    assert refund.fee_quote is None
    assert refund.summary.amount_paise == -2500
    assert refund.folded is None


def test_get_transaction_unknown(fixture_tools):
    with pytest.raises(KeyError, match="unknown transaction: nope"):
        fixture_tools.get_transaction("nope")
    with pytest.raises(KeyError, match="unknown transaction: nope"):
        fixture_tools.collect("nope")


def test_explain_fee_variants(fixture_tools):
    quote = fixture_tools.explain_fee(100000, "CREDIT_CARD", None, "2025-06-11", "settlement")
    assert quote.net_paise == 97640
    assert quote.tolerance_paise == 1

    no_date = fixture_tools.explain_fee(10000, "UPI", None, None, "none")
    assert no_date.date_used is None
    assert no_date.date_source == "none"
    assert no_date.date_in_rate_history is False

    invalid_date = fixture_tools.explain_fee(10000, "UPI", None, "not-a-date", "webhook")
    assert invalid_date.date_used is None
    assert invalid_date.date_source == "webhook"

    unknown = fixture_tools.explain_fee(10000, "CRYPTO", None, "2025-06-11", "settlement")
    assert unknown.instrument_known is False

    old = fixture_tools.explain_fee(10000, "UPI", None, "2010-01-01", "settlement")
    assert old.date_used == "2010-01-01"
    assert old.date_in_rate_history is False


def test_status_counts_and_list_cases(fixture_tools):
    counts = fixture_tools.status_counts()
    assert counts["MATCHED"] == 30
    assert list(counts)[0] == "MATCHED"
    assert sum(counts.values()) == 41

    open_rows = fixture_tools.list_cases()
    assert len(open_rows) == 11
    assert all(row.status != "MATCHED" for row in open_rows)
    keys = [
        (0 if row.variance_paise is not None else 1, -abs(row.variance_paise or 0), row.txn_id)
        for row in open_rows
    ]
    assert keys == sorted(keys)

    all_rows = fixture_tools.list_cases("ALL")
    assert len(all_rows) == 41

    reversals = fixture_tools.list_cases("EXCEPTION_REVERSAL")
    assert [row.txn_id for row in reversals] == ["m_refund"]
    assert reversals[0].variance_paise is None

    with pytest.raises(ValueError, match="unknown status filter: BOGUS"):
        fixture_tools.list_cases("BOGUS")


def test_collect_branch_variants():
    cases = [
        # Webhook only, date from webhook.
        case("webhook_only", "MATCHED", webhook=wh("webhook_only", 100000)),
        # Webhook without a date or instrument, no settlement.
        case(
            "no_date_no_instrument",
            "MATCHED",
            webhook=wh(
                "no_date_no_instrument",
                None,
                date=None,
                instrument=None,
                merchant="m_wh",
                currency="INR",
            ),
        ),
        case(
            "webhook_date_no_instrument",
            "MATCHED",
            webhook=wh("webhook_date_no_instrument", 1000, instrument=None, currency="INR"),
        ),
        # Merchant/instrument fall back to the webhook when the settlement omits them.
        case(
            "fallback_attrs",
            "MATCHED",
            webhook=wh(
                "fallback_attrs",
                100000,
                instrument="CREDIT_CARD",
                merchant="m_wh",
                currency="INR",
            ),
            settlements=[st("s_fb", 97640, instrument=None, merchant=None, currency=None)],
        ),
        # Settlement attributes override the webhook.
        case(
            "settlement_attrs",
            "MATCHED",
            webhook=wh("settlement_attrs", 100000, merchant="m_wh", currency="USD"),
            settlements=[
                st("s_ov", 97640, merchant="m_st", currency="EUR", instrument="CREDIT_CARD")
            ],
            bank_rows=[bk("b_1", -500)],
        ),
        # Zero gross, no settlement.
        case("zero", "PENDING_RECONCILIATION", webhook=wh("zero", 0, instrument="UPI")),
        # Nothing at all.
        case("empty", "PENDING_RECONCILIATION"),
    ]
    tools = ReconTools(snap(cases))

    webhook_only = tools.collect("webhook_only")
    assert webhook_only.fee_quote is not None
    assert webhook_only.fee_quote.date_source == "webhook"
    assert webhook_only.fee_quote.date_used == "2025-06-10"
    assert webhook_only.variance_paise is None
    assert webhook_only.within_tolerance is None
    assert all(item.source != "SETTLEMENT" for item in webhook_only.evidence)

    no_date = tools.collect("no_date_no_instrument")
    assert no_date.summary.instrument_type is None
    assert no_date.summary.merchant_id == "m_wh"
    assert no_date.summary.currency == "INR"
    assert no_date.fee_quote is None
    assert no_date.tool_trace == [
        "get_transaction(no_date_no_instrument) -> status=MATCHED, settlements=0",
        "list_evidence() -> 2 refs",
    ]

    fallback = tools.collect("fallback_attrs")
    assert fallback.summary.instrument_type == "CREDIT_CARD"
    assert fallback.summary.merchant_id == "m_wh"
    assert fallback.summary.currency == "INR"
    assert fallback.fee_quote is not None
    assert fallback.fee_quote.date_source == "settlement"

    overridden = tools.collect("settlement_attrs")
    assert overridden.summary.merchant_id == "m_st"
    assert overridden.summary.currency == "EUR"
    bank_evidence = [item for item in overridden.evidence if item.source == "BANK"]
    assert len(bank_evidence) == 1
    assert bank_evidence[0].ref_id == "bank:0:b_1"
    assert bank_evidence[0].amount_paise == -500

    zero = tools.collect("zero")
    assert zero.fee_quote is not None
    assert zero.fee_quote.net_paise == 0

    empty = tools.collect("empty")
    assert empty.summary.amount_paise is None
    assert empty.summary.settled_paise is None
    assert empty.summary.instrument_type is None
    assert empty.summary.merchant_id is None
    assert empty.summary.currency is None
    assert empty.summary.transacted_at is None
    assert [item.ref_id for item in empty.evidence] == ["snapshot:empty"]
    assert empty.tool_trace == [
        "get_transaction(empty) -> status=PENDING_RECONCILIATION, settlements=0",
        "list_evidence() -> 1 refs",
    ]
    assert empty.folded is None and empty.fee_quote is None
