from __future__ import annotations

import pytest

from src.agent.models import AgentDossier, EvidenceRef, Finding
from src.agent.verifier import _rupees_to_paise, extract_amount_mentions, verify_dossier


def _evidence() -> list[EvidenceRef]:
    return [
        EvidenceRef(
            ref_id="snapshot:t1",
            source="PUBLISHED_SNAPSHOT",
            label="Published status row",
            detail="status=MATCHED; snapshot=snap_test000001",
        ),
        EvidenceRef(
            ref_id="fee:t1",
            source="FEE_ENGINE",
            label="Fee engine quote",
            detail="net=97640",
            amount_paise=97640,
        ),
    ]


def _dossier(**overrides) -> AgentDossier:
    payload = {
        "snapshot_id": "snap_test000001",
        "txn_id": "t1",
        "status_at_snapshot": "MATCHED",
        "root_cause": "Expected net equals the settled total within the configured tolerance.",
        "summary": "Expected net ₹976.40 equals the settled total of 97640 paise.",
        "findings": [
            Finding(
                label="Fee variance",
                detail="Expected net ₹976.40 vs settled ₹976.40: an exact match.",
                evidence_refs=["fee:t1"],
                amount_paise=0,
            )
        ],
        "recommended_next_step": "No action required; the published verdict stands.",
        "unresolved_questions": [],
        "confidence": "high",
    }
    payload.update(overrides)
    return AgentDossier(**payload)


def test_extract_amount_mentions_parses_currency_and_paise_forms():
    text = (
        "Gross ₹1,000.00, refund ₹-500.00, legacy Rs. 12.50, Rs 5, "
        "180 paise, -5 paise, 1,000 paise."
    )
    assert extract_amount_mentions(text) == [
        100000,
        -50000,
        1250,
        500,
        180,
        -5,
        1000,
    ]


def test_extract_amount_mentions_ignores_plain_numbers_and_bad_tokens():
    assert extract_amount_mentions("snapshot 2025-06-10, 42 rows, paise only") == []


def test_rupees_to_paise_handles_invalid_and_fractional_tokens():
    assert _rupees_to_paise("1,234.56") == 123456
    assert _rupees_to_paise("not-a-number") is None
    assert _rupees_to_paise("1.005") is None


def test_verify_dossier_accepts_backed_dossier():
    result = verify_dossier(
        _dossier(),
        _evidence(),
        {97640, 0},
        expected_snapshot_id="snap_test000001",
    )
    assert result.ok is True
    assert result.errors == []


def test_verify_dossier_rejects_snapshot_mismatch():
    result = verify_dossier(_dossier(), _evidence(), {97640, 0}, expected_snapshot_id="snap_other")
    assert result.ok is False
    assert result.errors == ["snapshot mismatch: dossier snap_test000001 != snap_other"]


def test_verify_dossier_rejects_empty_findings():
    result = verify_dossier(_dossier(findings=[]), _evidence(), {97640, 0})
    assert result.ok is False
    assert "dossier has no findings" in result.errors


def test_verify_dossier_rejects_unknown_evidence_ref():
    dossier = _dossier(
        findings=[
            Finding(
                label="Fee variance",
                detail="Expected net ₹976.40.",
                evidence_refs=["snapshot:t1", "fee:missing"],
                amount_paise=0,
            )
        ]
    )
    result = verify_dossier(dossier, _evidence(), {97640, 0})
    assert result.ok is False
    assert result.errors == ["finding[0] cites unknown evidence ref fee:missing"]


def test_verify_dossier_rejects_unbacked_finding_amount():
    dossier = _dossier(
        findings=[
            Finding(
                label="Fee variance",
                detail="Expected net ₹976.40.",
                evidence_refs=["fee:t1"],
                amount_paise=123,
            )
        ]
    )
    result = verify_dossier(dossier, _evidence(), {97640, 0})
    assert result.ok is False
    assert result.errors == ["finding[0] amount 123 is not a tool result"]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("summary", "Total was ₹99.00."),
        ("recommended_next_step", "Review 123 paise."),
        ("unresolved_questions", ["Unknown fee of Rs. 5."]),
    ],
)
def test_verify_dossier_rejects_unbacked_amounts_in_prose(field, value):
    dossier = _dossier(**{field: value})
    result = verify_dossier(dossier, _evidence(), {97640, 0})
    assert result.ok is False
    assert any(error.startswith("unbacked amount in dossier text:") for error in result.errors)


def test_verify_dossier_rejects_unbacked_amounts_in_finding_text():
    dossier = _dossier(
        findings=[
            Finding(
                label="Short by ₹1.00",
                detail="Expected net ₹976.40.",
                evidence_refs=["fee:t1"],
                amount_paise=0,
            )
        ]
    )
    result = verify_dossier(dossier, _evidence(), {97640, 0})
    assert result.ok is False
    assert result.errors == ["unbacked amount in dossier text: 100"]


def test_verify_dossier_rejects_matcHED_writing_policy_in_summary():
    dossier = _dossier(summary="Please set this transaction to MATCHED after review.")
    result = verify_dossier(dossier, _evidence(), {97640, 0})
    assert result.ok is False
    assert result.errors == ["policy violation: dossier recommends writing MATCHED"]


def test_verify_dossier_rejects_matcHED_writing_policy_in_next_step_and_dedupes():
    dossier = _dossier(recommended_next_step="Promote the row to MATCHED now.")
    result = verify_dossier(dossier, _evidence(), {97640, 0})
    assert result.ok is False
    assert result.errors == [
        "policy violation: dossier recommends writing MATCHED",
        "policy violation: recommended next step writes MATCHED",
    ]


def test_verify_dossier_policy_regex_stops_at_sentence_boundary():
    dossier = _dossier(
        summary="The row was changed. It says MATCHED in the snapshot.",
        recommended_next_step="Review the row; it remains MATCHED.",
    )
    result = verify_dossier(dossier, _evidence(), {97640, 0})
    assert result.ok is True
