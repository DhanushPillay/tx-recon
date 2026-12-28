from __future__ import annotations

import pytest
from agentkit import bk, case, snap, st, wh

from src.agent.investigator import fmt_money, investigate, investigate_case
from src.agent.snapshot import Snapshot
from src.agent.tools import ReconTools


def _dossier_for(*cases, txn="t1"):
    tools = ReconTools(snap(list(cases)))
    investigation = investigate_case(tools, txn)
    assert investigation.verification.ok, investigation.verification.errors
    return investigation


def test_fmt_money_signs_and_grouping():
    assert fmt_money(0) == "₹0.00"
    assert fmt_money(5) == "₹0.05"
    assert fmt_money(100000) == "₹1,000.00"
    assert fmt_money(-2500) == "₹-25.00"
    assert fmt_money(123456789) == "₹1,234,567.89"


def test_every_fixture_case_verifies(fixture_tools):
    for txn_id, case_record in fixture_tools.snapshot.cases.items():
        investigation = investigate_case(fixture_tools, txn_id)
        dossier = investigation.dossier
        assert investigation.verification.ok, (txn_id, investigation.verification.errors)
        assert dossier.snapshot_id == "snap_05bd9fe7bdc6"
        assert dossier.txn_id == txn_id
        assert dossier.status_at_snapshot == case_record.status
        assert dossier.composer == "deterministic"
        assert dossier.findings
        assert dossier.confidence in {"high", "medium", "low"}
        assert investigation.tool_trace
        assert investigation.evidence[0].ref_id == f"snapshot:{txn_id}"


def test_fixture_matched_credit_card_dossier(fixture_tools):
    investigation = investigate_case(fixture_tools, "a_cc")
    dossier = investigation.dossier
    assert dossier.confidence == "high"
    assert (
        dossier.root_cause
        == "Expected net equals the settled total within the configured tolerance."
    )
    assert "expected net ₹976.40" in dossier.summary
    assert "exact match" in dossier.summary
    assert dossier.recommended_next_step.startswith("No action required")
    labels = [finding.label for finding in dossier.findings]
    assert labels == [
        "Published status",
        "Gateway webhook",
        "Settlement fold",
        "Fee quote",
        "Fee variance",
    ]
    assert any(
        "No bank statement row is linked" in question for question in dossier.unresolved_questions
    )
    assert investigation.variance_paise == 0
    assert investigation.within_tolerance is True


def test_fixture_within_tolerance_and_partial_instalments(fixture_tools):
    near = investigate_case(fixture_tools, "e_minus_one")
    assert near.dossier.confidence == "high"
    assert near.within_tolerance is True
    assert "inside tolerance" in near.dossier.summary

    parts = investigate_case(fixture_tools, "j_two_parts")
    assert parts.folded_settlement is not None
    assert parts.folded_settlement.partial is True
    assert parts.dossier.confidence == "high"
    assert "summed instalment total" in parts.dossier.root_cause
    assert "inside tolerance" in parts.dossier.summary or "exact match" in parts.dossier.summary
    assert any(
        "instalments of the same transaction" in question
        for question in parts.dossier.unresolved_questions
    )


def test_fixture_redelivery_collapses_and_stays_matched(fixture_tools):
    investigation = investigate_case(fixture_tools, "k_redelivery")
    folded = investigation.folded_settlement
    assert folded is not None
    assert folded.row_count == 2
    assert folded.distinct_count == 1
    assert folded.collapsed_count == 1
    assert folded.partial is False
    assert investigation.dossier.confidence == "high"


def test_fixture_fee_mismatch_high_and_missing_leg_medium(fixture_tools):
    mismatch = investigate_case(fixture_tools, "d_upi_fee")
    assert mismatch.verification.ok
    assert mismatch.dossier.confidence == "high"
    assert mismatch.dossier.root_cause == (
        "Settlement amount differs from the fee-engine expected net beyond the configured "
        "tolerance."
    )
    assert "maker-checker correction" in mismatch.dossier.recommended_next_step

    missing = investigate_case(fixture_tools, "f_null_amount")
    assert missing.fee_quote is None
    assert missing.folded_settlement is not None
    assert missing.dossier.confidence == "medium"
    assert "no fee quote could be computed" in missing.dossier.summary
    assert any("amount unknown" in finding.detail for finding in missing.dossier.findings)


def test_fixture_currency_mismatch_and_null_currency(fixture_tools):
    diff = investigate_case(fixture_tools, "h_diff")
    assert diff.dossier.confidence == "high"
    assert "different currencies" in diff.dossier.root_cause
    assert "Webhook declares currency INR" in diff.dossier.summary
    assert "settlement declares currency USD" in diff.dossier.summary
    assert diff.dossier.unresolved_questions == [
        "No bank statement row is linked to this transaction in this snapshot."
    ]

    same = investigate_case(fixture_tools, "h_match")
    assert same.dossier.confidence == "high"

    null_leg = investigate_case(fixture_tools, "h_webhook_null")
    assert null_leg.dossier.confidence == "medium"
    assert any("Currency is NULL" in question for question in null_leg.dossier.unresolved_questions)


def test_fixture_fallback_cases_are_medium_confidence(fixture_tools):
    unknown_inst = investigate_case(fixture_tools, "i_unknown_instrument")
    assert unknown_inst.dossier.confidence == "medium"
    assert any(
        "outside the configured instrument list" in q
        for q in unknown_inst.dossier.unresolved_questions
    )

    old_date = investigate_case(fixture_tools, "i_out_of_range")
    assert old_date.dossier.confidence == "medium"
    assert any(
        "precedes the earliest rate card" in q for q in old_date.dossier.unresolved_questions
    )

    bad_date = investigate_case(fixture_tools, "i_unparseable_date")
    assert bad_date.dossier.confidence == "medium"
    assert bad_date.fee_quote is not None
    assert bad_date.fee_quote.date_source == "settlement"
    assert bad_date.fee_quote.date_used is None
    assert any(
        "Effective date none precedes the earliest rate card" in q
        for q in bad_date.dossier.unresolved_questions
    )


def test_fixture_missing_webhook_and_reversal(fixture_tools):
    missing = investigate_case(fixture_tools, "f_cc")
    assert missing.case.webhook is None
    assert missing.dossier.confidence == "medium"
    assert missing.dossier.root_cause == (
        "Gateway webhook leg is absent; gross amount and fee cannot be derived from a gateway event."
    )
    assert "a settlement row of ₹976.40 is present" in missing.dossier.summary
    assert any("Gateway webhook leg is absent" in q for q in missing.dossier.unresolved_questions)
    assert [f.label for f in missing.dossier.findings] == ["Published status", "Settlement fold"]

    reversal = investigate_case(fixture_tools, "m_refund")
    assert reversal.dossier.confidence == "medium"
    assert reversal.fee_quote is None
    assert "gateway webhook amount is ₹-25.00" in reversal.dossier.summary
    assert any("Gateway amount is negative" in q for q in reversal.dossier.unresolved_questions)


def test_fixture_long_sla_and_bank_statement_cases_use_seed(seed_snapshot):
    tools = ReconTools(seed_snapshot)
    late = tools.list_cases("EXCEPTION_LATE_UNRESOLVED")[0]
    investigation = investigate_case(tools, late.txn_id)
    assert investigation.verification.ok
    assert investigation.dossier.confidence == "medium"
    assert investigation.dossier.root_cause == (
        "The webhook or settlement arrived beyond the reconciliation SLA and the case remains unresolved."
    )
    assert any("SLA breach timestamps" in q for q in investigation.dossier.unresolved_questions)


def test_synthetic_matched_conflict_and_missing_legs():
    conflict = _dossier_for(
        case(
            "t1",
            "MATCHED",
            webhook=wh("t1", 100000),
            settlements=[st("s1", 5000)],
        )
    )
    assert conflict.dossier.confidence == "low"
    assert "conflicts with the recomputed fee math" in conflict.dossier.root_cause
    assert "beyond tolerance" in conflict.dossier.summary
    assert "beyond tolerance" in conflict.dossier.findings[-1].detail
    assert conflict.dossier.recommended_next_step.startswith("Route to a human reviewer")

    both_missing = _dossier_for(case("t1", "MATCHED"))
    assert both_missing.dossier.confidence == "medium"
    assert (
        "no fee quote could be computed and no settlement row is present"
        in both_missing.dossier.summary
    )
    assert both_missing.dossier.root_cause.startswith(
        "The published verdict cannot be independently recomputed"
    )
    assert len(both_missing.dossier.findings) == 1
    questions = both_missing.dossier.unresolved_questions
    assert (
        "Gateway webhook leg is absent from this snapshot; gross amount and fee cannot be confirmed."
        in questions
    )
    assert (
        "No settlement rows are present in this snapshot; variance cannot be computed." in questions
    )

    no_quote = _dossier_for(
        case("t1", "MATCHED", webhook=wh("t1", amount=None), settlements=[st("s1", 97640)])
    )
    assert "no fee quote could be computed" in no_quote.dossier.summary

    no_settlement = _dossier_for(case("t1", "MATCHED", webhook=wh("t1", 100000)))
    assert "no settlement row is present" in no_settlement.dossier.summary

    currency_conflict = _dossier_for(
        case(
            "t1",
            "MATCHED",
            webhook=wh("t1", 100000, currency="INR"),
            settlements=[st("s1", 97640, currency="USD")],
        )
    )
    assert currency_conflict.dossier.confidence == "low"
    assert any(
        "Both legs declare different currencies" in q
        for q in currency_conflict.dossier.unresolved_questions
    )


def test_synthetic_fee_mismatch_within_tolerance_and_missing_legs():
    within = _dossier_for(
        case(
            "t1",
            "EXCEPTION_FEE_MISMATCH",
            webhook=wh("t1", 100000),
            settlements=[st("s1", 97640)],
        )
    )
    assert within.dossier.confidence == "low"
    assert within.dossier.root_cause == (
        "The published exception conflicts with the recomputed fee math: settled total is within "
        "tolerance."
    )
    assert "within tolerance" in within.dossier.summary
    assert within.dossier.recommended_next_step.endswith("unsupported by this snapshot.")

    missing_both = _dossier_for(case("t1", "EXCEPTION_FEE_MISMATCH"))
    assert missing_both.dossier.confidence == "medium"
    assert missing_both.dossier.root_cause == (
        "The published fee exception cannot be recomputed because a required leg is missing from "
        "this snapshot."
    )
    assert (
        "no fee quote could be computed and no settlement row is present"
        in missing_both.dossier.summary
    )
    assert missing_both.dossier.recommended_next_step == (
        "Request the missing leg before recomputing the fee difference."
    )

    missing_folded = _dossier_for(case("t1", "EXCEPTION_FEE_MISMATCH", webhook=wh("t1", 100000)))
    assert "no settlement row is present" in missing_folded.dossier.summary

    short_vs_over = _dossier_for(
        case(
            "t1",
            "EXCEPTION_FEE_MISMATCH",
            webhook=wh("t1", 100000),
            settlements=[st("s1", 110000)],
        )
    )
    assert "is over by" in short_vs_over.dossier.summary
    assert (
        "settled above" in short_vs_over.dossier.findings[-1].detail
        or "over by" in short_vs_over.dossier.findings[-1].detail
    )


def test_synthetic_missing_webhook_without_settlement():
    investigation = _dossier_for(case("t1", "EXCEPTION_MISSING_WEBHOOK"))
    assert investigation.dossier.summary == (
        "Published status is EXCEPTION_MISSING_WEBHOOK. No gateway webhook row exists in this snapshot."
    )
    assert investigation.dossier.confidence == "medium"


def test_synthetic_missing_bank_statement_with_and_without_bank_rows():
    with_rows = _dossier_for(
        case(
            "t1",
            "EXCEPTION_MISSING_BANK_STATEMENT",
            webhook=wh("t1", 100000),
            settlements=[st("s1", 97640)],
            bank_rows=[bk("b1", -50000)],
        )
    )
    assert with_rows.dossier.root_cause == (
        "Bank statement evidence for this transaction is absent or insufficient in this snapshot."
    )
    assert "Bank rows are linked but do not corroborate" in with_rows.dossier.summary
    assert any(f.label == "Bank statement row 1" for f in with_rows.dossier.findings)
    assert any(e.source == "BANK" for e in with_rows.evidence)

    without_rows = _dossier_for(case("t1", "EXCEPTION_MISSING_BANK_STATEMENT"))
    assert without_rows.dossier.summary == (
        "Published status is EXCEPTION_MISSING_BANK_STATEMENT. No bank statement row is linked to "
        "this transaction in this snapshot."
    )


def test_synthetic_currency_mismatch_null_and_agreeing_legs():
    null_legs = _dossier_for(
        case(
            "t1",
            "EXCEPTION_CURRENCY_MISMATCH",
            webhook=wh("t1", 100000, currency=None),
            settlements=[st("s1", 97640, currency=None)],
        )
    )
    assert null_legs.dossier.confidence == "medium"
    assert null_legs.dossier.root_cause == (
        "A currency leg is NULL or absent, so currency disagreement cannot be confirmed; NULL is "
        "never defaulted."
    )
    assert (
        "Webhook declares currency NULL; settlement declares currency NULL."
        in null_legs.dossier.summary
    )
    assert null_legs.dossier.recommended_next_step == (
        "Route to a human reviewer to obtain the missing currency declaration; never default it."
    )

    absent_webhook = _dossier_for(
        case("t1", "EXCEPTION_CURRENCY_MISMATCH", settlements=[st("s1", 97640)])
    )
    assert "Webhook declares currency absent" in absent_webhook.dossier.summary

    agreeing = _dossier_for(
        case(
            "t1",
            "EXCEPTION_CURRENCY_MISMATCH",
            webhook=wh("t1", 100000, currency="INR"),
            settlements=[st("s1", 97640, currency="INR")],
        )
    )
    assert agreeing.dossier.confidence == "low"
    assert agreeing.dossier.root_cause == (
        "The published currency mismatch is not visible in the declared currencies on this snapshot."
    )
    assert agreeing.dossier.summary == (
        "Published status is EXCEPTION_CURRENCY_MISMATCH, but both legs declare currency INR."
    )
    assert agreeing.dossier.recommended_next_step == (
        "Route to a human reviewer: the declared currencies agree on this snapshot."
    )

    multi = _dossier_for(
        case(
            "t1",
            "EXCEPTION_CURRENCY_MISMATCH",
            webhook=wh("t1", 100000, currency="INR"),
            settlements=[
                st("s1", 97640, currency="INR"),
                st("s2", 50000, currency="USD", reference="br2"),
                st("s3", 1000, currency=None, reference="br3", date="2025-06-12"),
            ],
        )
    )
    # The latest settlement row has a NULL currency, so high confidence is capped to medium.
    assert multi.dossier.confidence == "medium"
    assert "settlement declares currency INR/USD" in multi.dossier.summary

    later_multi = _dossier_for(
        case(
            "t1",
            "EXCEPTION_CURRENCY_MISMATCH",
            webhook=wh("t1", 100000, currency="INR"),
            settlements=[
                st("s1", 97640, currency="INR"),
                st("s2", 50000, currency="USD", reference="br2", date="2025-06-12"),
            ],
        )
    )
    assert later_multi.dossier.confidence == "high"
    assert "settlement declares currency USD" in later_multi.dossier.summary

    settlement_null = _dossier_for(
        case(
            "t1",
            "EXCEPTION_CURRENCY_MISMATCH",
            webhook=wh("t1", 100000, currency="INR"),
            settlements=[st("s1", 97640, currency=None)],
        )
    )
    assert settlement_null.dossier.confidence == "medium"
    assert "settlement declares currency NULL" in settlement_null.dossier.summary


def test_synthetic_reversal_variants():
    positive_webhook = _dossier_for(
        case("t1", "EXCEPTION_REVERSAL", webhook=wh("t1", 5000, instrument="UPI"))
    )
    assert positive_webhook.dossier.summary == (
        "Published status is EXCEPTION_REVERSAL. The settlement schema has no signed debit leg to "
        "match a reversal."
    )
    assert "No signed debit settlement leg exists in this snapshot to match the reversal." in (
        positive_webhook.dossier.unresolved_questions
    )

    with_credit = _dossier_for(
        case(
            "t1",
            "EXCEPTION_REVERSAL",
            webhook=wh("t1", -2500),
            settlements=[st("s1", 1000, instrument="CREDIT_CARD")],
        )
    )
    assert "gateway webhook amount is ₹-25.00" in with_credit.dossier.summary
    assert "A credit settlement of ₹10.00 is present." in with_credit.dossier.summary

    empty = _dossier_for(case("t1", "EXCEPTION_REVERSAL"))
    assert empty.dossier.summary.startswith(
        "Published status is EXCEPTION_REVERSAL. The settlement schema"
    )


def test_synthetic_late_unresolved_variants():
    within = _dossier_for(
        case(
            "t1",
            "EXCEPTION_LATE_UNRESOLVED",
            webhook=wh("t1", 100000),
            settlements=[st("s1", 97640)],
        )
    )
    assert within.dossier.summary.endswith(
        "The recomputed fee math is inside tolerance: expected net ₹976.40 vs settled ₹976.40."
    )
    assert within.dossier.confidence == "medium"

    empty = _dossier_for(case("t1", "EXCEPTION_LATE_UNRESOLVED"))
    assert empty.dossier.summary == (
        "Published status is EXCEPTION_LATE_UNRESOLVED. The case breached the SLA window and "
        "remains unresolved in this snapshot."
    )


def test_synthetic_pending_variants():
    with_settlement = _dossier_for(
        case(
            "t1",
            "PENDING_RECONCILIATION",
            webhook=wh("t1", 100000),
            settlements=[st("s1", 50000)],
        )
    )
    assert with_settlement.dossier.summary == (
        "Published status is PENDING_RECONCILIATION. Settlement rows total ₹500.00; the cumulative "
        "total is not yet final."
    )
    assert with_settlement.dossier.confidence == "medium"

    empty = _dossier_for(case("t1", "PENDING_RECONCILIATION"))
    assert empty.dossier.summary == (
        "Published status is PENDING_RECONCILIATION. No settlement row is present yet."
    )


def test_synthetic_duplicate_statuses_and_invalid():
    dup_webhook = _dossier_for(case("t1", "EXCEPTION_DUPLICATE_WEBHOOK"))
    assert dup_webhook.dossier.root_cause == "The webhook leg was flagged as a duplicate delivery."
    assert any("Duplicate grouping metadata" in q for q in dup_webhook.dossier.unresolved_questions)

    dup_settlement = _dossier_for(
        case(
            "t1",
            "EXCEPTION_DUPLICATE_SETTLEMENT",
            webhook=wh("t1", 100000),
            settlements=[st("s1", 97640), st("s2", 97640)],
        )
    )
    assert dup_settlement.dossier.summary == (
        "Published status is EXCEPTION_DUPLICATE_SETTLEMENT; the snapshot folds 2 settlement rows "
        "to 1 distinct rows totalling ₹976.40."
    )
    assert dup_settlement.dossier.confidence == "medium"
    assert any(
        "Duplicate grouping metadata" in q for q in dup_settlement.dossier.unresolved_questions
    )

    dup_no_fold = _dossier_for(case("t1", "EXCEPTION_DUPLICATE_SETTLEMENT"))
    assert dup_no_fold.dossier.summary == "Published status is EXCEPTION_DUPLICATE_SETTLEMENT."

    invalid = _dossier_for(case("t1", "EXCEPTION_INVALID"))
    assert (
        invalid.dossier.root_cause
        == "The transaction failed input validation and is parked as invalid."
    )
    assert (
        invalid.dossier.summary
        == "Published status is EXCEPTION_INVALID; unvalidated input is not reconciled."
    )
    assert invalid.dossier.confidence == "medium"


def test_synthetic_unknown_status_falls_back_low_confidence():
    investigation = _dossier_for(case("t1", "STATUS_FROM_THE_FUTURE", webhook=wh("t1", 100000)))
    dossier = investigation.dossier
    assert dossier.confidence == "low"
    assert dossier.root_cause == "Published status is not recognised by the investigator."
    assert (
        dossier.summary
        == "Published status STATUS_FROM_THE_FUTURE is outside the known reconciliation taxonomy."
    )
    assert dossier.recommended_next_step == "Route to a human reviewer for manual investigation."


def test_investigate_is_pure_composer_and_matches_investigate_case(fixture_tools):
    context = fixture_tools.collect("a_cc")
    dossier = investigate(context)
    investigation = investigate_case(fixture_tools, "a_cc")
    assert dossier == investigation.dossier
    assert dossier.model_id is None
    assert dossier.prompt_version is None


def test_investigate_case_unknown_transaction_raises(fixture_tools):
    with pytest.raises(KeyError, match="unknown transaction: ghost"):
        investigate_case(fixture_tools, "ghost")


def test_investigate_handles_unknown_status_without_snapshot_metadata():
    snapshot = Snapshot.model_construct(
        meta=snap([]).meta,
        cases={"t1": case("t1", "EXCEPTION_INVALID")},
    )
    investigation = investigate_case(ReconTools(snapshot), "t1")
    assert investigation.verification.ok
