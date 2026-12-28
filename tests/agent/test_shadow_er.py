from __future__ import annotations

import json

import pytest
from agentkit import case, snap, st, wh

from src.agent.shadow_er import (
    DEFAULT_THRESHOLD_BPS,
    shadow_proposal_as_proposal,
    shadow_proposals,
    shadow_queue_json,
)
from src.agent.tools import ReconTools


def _pair(webhook_kwargs=None, settlement_kwargs=None):
    w = case(
        txn_id="w",
        status="EXCEPTION_FEE_MISMATCH",
        webhook=wh("w", **(webhook_kwargs or {})),
    )
    s = case(
        txn_id="s",
        status="EXCEPTION_MISSING_WEBHOOK",
        webhook=None,
        settlements=[st("row1", **(settlement_kwargs or {}))],
    )
    return ReconTools(snap([w, s]))


def test_shadow_fixture_queue_deterministic(fixture_tools):
    queue = shadow_proposals(fixture_tools)
    assert queue.snapshot_id == fixture_tools.snapshot.meta.snapshot_id
    assert queue.open_cases == 11
    assert queue.pairs_scanned == 90
    assert queue.threshold_bps == DEFAULT_THRESHOLD_BPS
    assert queue.count == len(queue.proposals) == 30
    assert queue.proposals[0].probability_bps == 9975
    assert queue.proposals[0].band == "HIGH"
    assert all(p.proposal_only for p in queue.proposals)
    assert all(p.model == "splink-style-shadow-v1" for p in queue.proposals)
    assert all(p.probability_bps >= queue.threshold_bps for p in queue.proposals)
    assert all(
        p.band == ("HIGH" if p.probability_bps >= 9000 else "MEDIUM") for p in queue.proposals
    )
    assert queue.proposals == sorted(
        queue.proposals,
        key=lambda p: (-p.probability_bps, p.webhook_txn_id, p.settlement_row_id),
    )
    limited = shadow_proposals(fixture_tools, threshold_bps=9000, limit=3)
    assert limited.count == 3
    assert all(p.probability_bps >= 9000 for p in limited.proposals)
    parsed = json.loads(shadow_queue_json(queue))
    assert parsed["count"] == 30
    assert parsed["proposals"][0]["proposal_only"] is True
    assert shadow_queue_json(queue) == shadow_queue_json(shadow_proposals(fixture_tools))


def test_shadow_validation_errors(fixture_tools):
    with pytest.raises(ValueError, match="threshold_bps must be between"):
        shadow_proposals(fixture_tools, threshold_bps=-1)
    with pytest.raises(ValueError, match="threshold_bps must be between"):
        shadow_proposals(fixture_tools, threshold_bps=10001)
    with pytest.raises(ValueError, match="shadow limit must be positive"):
        shadow_proposals(fixture_tools, limit=0)


def test_shadow_comparison_features_and_disagreements():
    default = shadow_proposals(_pair(), threshold_bps=0)
    assert default.open_cases == 2
    assert default.pairs_scanned == 1
    assert len(default.proposals) == 1
    proposal = default.proposals[0]
    assert proposal.webhook_txn_id == "w"
    assert proposal.settlement_txn_id == "s"
    assert proposal.settlement_row_id == "row1"
    assert proposal.probability_bps == 9975
    assert proposal.band == "HIGH"
    assert proposal.features == [
        "currency_exact",
        "instrument_exact",
        "fee_expected_net",
        "date_within_1d",
    ]
    assert proposal.disagreements == []

    close = shadow_proposals(_pair(settlement_kwargs={"amount": 98000}), threshold_bps=0).proposals[
        0
    ]
    assert "amount_close" in close.features
    assert "fee_expected_net" not in close.features
    assert "amount_off" not in close.disagreements

    off = shadow_proposals(_pair(settlement_kwargs={"amount": 50000}), threshold_bps=0).proposals[0]
    assert "amount_off" not in off.features
    assert "amount_off" in off.disagreements

    matched_refs = shadow_proposals(
        _pair(
            webhook_kwargs={"reference": "REF1", "merchant": "m1"},
            settlement_kwargs={"reference": "REF1", "merchant": "m1"},
        ),
        threshold_bps=0,
    ).proposals[0]
    assert "ref_exact" in matched_refs.features
    assert "merchant_exact" in matched_refs.features

    disagreements = shadow_proposals(
        _pair(
            webhook_kwargs={"merchant": "m1"},
            settlement_kwargs={
                "merchant": "m2",
                "instrument": "UPI",
                "currency": "USD",
                "date": "2025-06-20",
            },
        ),
        threshold_bps=0,
    ).proposals[0]
    assert {
        "currency_differs",
        "instrument_differs",
        "merchant_differs",
        "date_far",
    } <= set(disagreements.disagreements)
    assert "date_within_3d" not in disagreements.features

    within_3d = shadow_proposals(
        _pair(settlement_kwargs={"date": "2025-06-13"}), threshold_bps=0
    ).proposals[0]
    assert "date_within_3d" in within_3d.features
    invalid_date = shadow_proposals(
        _pair(settlement_kwargs={"date": "not-a-date"}), threshold_bps=0
    ).proposals[0]
    assert not any(feature.startswith("date_") for feature in invalid_date.features)
    assert "date_far" not in invalid_date.disagreements


def test_shadow_skips_unblocked_or_incomplete_pairs():
    unblocked = _pair(
        webhook_kwargs={"date": "2025-06-10"},
        settlement_kwargs={
            "currency": None,
            "instrument": "UPI",
            "amount": 50000,
            "date": "2025-06-25",
        },
    )
    queue = shadow_proposals(unblocked, threshold_bps=0)
    assert queue.pairs_scanned == 1
    assert queue.proposals == []

    no_settlements = case(
        txn_id="w2",
        status="EXCEPTION_FEE_MISMATCH",
        webhook=wh("w2"),
    )
    empty = shadow_proposals(ReconTools(snap([no_settlements])), threshold_bps=0)
    assert empty.proposals == []
    assert empty.pairs_scanned == 0


def test_shadow_proposal_as_proposal_wraps_without_writing_links():
    tools = _pair()
    item = shadow_proposals(tools, threshold_bps=0).proposals[0]
    wrapped = shadow_proposal_as_proposal(item, run_id="run1", tools=tools)
    assert wrapped.proposal_id == "shadow-w-row1"
    assert wrapped.tx_id == "w"
    assert wrapped.settlement_row_id == "row1"
    assert wrapped.proposed_transition == "REVIEW_SHADOW_LINK"
    assert wrapped.confidence == "high"
    assert wrapped.composer == item.model
    assert wrapped.evidence_refs == ["webhook:w", "settlement:0:row1"]
    assert "proposal only" in wrapped.reason
    assert wrapped.snapshot_id == tools.snapshot.meta.snapshot_id

    medium = item.model_copy(update={"band": "MEDIUM", "probability_bps": 7000})
    assert shadow_proposal_as_proposal(medium, run_id="r", tools=tools).confidence == "medium"
    missing_row = item.model_copy(update={"settlement_row_id": "missing"})
    fallback = shadow_proposal_as_proposal(missing_row, run_id="r", tools=tools)
    assert fallback.evidence_refs == ["webhook:w", "settlement:0:missing"]
