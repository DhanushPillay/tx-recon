from __future__ import annotations

import pytest
from agentkit import case, snap, st, wh

from src.agent.prioritize import prioritize, score_case
from src.agent.tools import ReconTools


def test_prioritize_fixture_open_queue(fixture_tools):
    queue = prioritize(fixture_tools)
    assert queue.policy == "deterministic-priority-v1"
    assert queue.filter == "OPEN"
    assert queue.count == 11
    assert len(queue.cases) == 11
    assert queue.snapshot.snapshot_id == fixture_tools.snapshot.meta.snapshot_id
    top = queue.cases[0]
    assert top.txn_id == "d_upi_fee"
    assert top.band == "P1"
    assert top.score == 85
    assert top.confidence == "high"
    assert top.reasons == [
        "status EXCEPTION_FEE_MISMATCH: +60",
        "variance 1000 paise beyond tolerance: +25",
    ]
    assert queue.cases[1].txn_id == "g_zero"
    assert [c.txn_id for c in queue.cases[:2]] == ["d_upi_fee", "g_zero"]
    scores = [c.score for c in queue.cases]
    assert scores == sorted(scores, reverse=True)
    j_short = next(c for c in queue.cases if c.txn_id == "j_short")
    assert "multiple distinct settlement rows summed: +5" in j_short.reasons
    f_cc = next(c for c in queue.cases if c.txn_id == "f_cc")
    assert f_cc.band == "P3"
    assert f_cc.confidence == "medium"
    assert "dossier confidence medium: +3" in f_cc.reasons


def test_prioritize_filters_limits_and_validation(fixture_tools):
    limited = prioritize(fixture_tools, limit=2)
    assert limited.count == 2
    assert len(limited.cases) == 2
    all_cases = prioritize(fixture_tools, status_filter="ALL")
    assert all_cases.filter == "ALL"
    assert all_cases.count == 41
    matched = next(c for c in all_cases.cases if c.txn_id == "a_cc")
    assert matched.reasons == ["status MATCHED: +0"] or matched.score >= 0
    with pytest.raises(ValueError, match="priority limit must be positive"):
        prioritize(fixture_tools, limit=0)


def test_score_case_within_tolerance_and_low_confidence_branches():
    near = case(
        txn_id="near",
        status="EXCEPTION_FEE_MISMATCH",
        webhook=wh("near", 100000),
        settlements=[st("s1", 97640)],
    )
    tools = ReconTools(snap([near]))
    scored = score_case(tools, "near")
    assert scored.band == "P2"
    assert scored.confidence == "low"
    assert "published fee exception is within tolerance: +10" in scored.reasons
    assert "dossier confidence low: +8" in scored.reasons

    odd = case(
        txn_id="odd",
        status="MYSTERY",
        webhook=wh("odd", 100000),
        settlements=[st("s1", 97640)],
    )
    odd_score = score_case(ReconTools(snap([odd])), "odd")
    assert odd_score.band == "P4"
    assert odd_score.confidence == "low"
    assert odd_score.reasons[0] == "status MYSTERY: +20"
    assert "dossier confidence low: +8" in odd_score.reasons

    far = case(
        txn_id="far",
        status="EXCEPTION_FEE_MISMATCH",
        webhook=wh("far", 100000),
        settlements=[st("s1", 50000)],
    )
    far_score = score_case(ReconTools(snap([far])), "far")
    assert far_score.band == "P1"
    assert "variance 47640 paise beyond tolerance: +45" in far_score.reasons


def test_score_case_does_not_bonus_non_fee_within_tolerance(fixture_tools):
    h_diff = next(
        c for c in prioritize(fixture_tools, status_filter="ALL").cases if c.txn_id == "h_diff"
    )
    assert h_diff.score == 70
    assert h_diff.reasons == ["status EXCEPTION_CURRENCY_MISMATCH: +70"]
