from __future__ import annotations

import pytest

from src.agent.investigator import investigate_case
from src.agent.models import VerifierResult
from src.agent.proposals import (
    ALLOWED_TRANSITIONS,
    FORBIDDEN_TRANSITIONS,
    STATUS_ROUTES,
    draft_proposal,
    draft_proposals,
    l1_enabled,
    validate_transition,
)


def test_validate_transition_accepts_routes_and_manual_transitions():
    assert "ROUTE_FEE_MISMATCH_CORRECTION" in ALLOWED_TRANSITIONS
    for transition in ALLOWED_TRANSITIONS:
        assert validate_transition(f"  {transition.lower()}  ") == transition
    assert set(STATUS_ROUTES.values()) <= ALLOWED_TRANSITIONS
    for transition in FORBIDDEN_TRANSITIONS:
        with pytest.raises(ValueError, match="may not write MATCHED"):
            validate_transition(transition)
    with pytest.raises(ValueError, match="may not write MATCHED"):
        validate_transition("auto_matched")
    with pytest.raises(ValueError, match="proposed_transition is required"):
        validate_transition("  ")
    with pytest.raises(ValueError, match="unknown proposal transition"):
        validate_transition("DELETE_EVERYTHING")


def test_l1_enabled_flag(monkeypatch):
    monkeypatch.delenv("TX_AGENT_L1_ENABLED", raising=False)
    assert not l1_enabled()
    for value in ("1", "true", "YES", " on "):
        monkeypatch.setenv("TX_AGENT_L1_ENABLED", value)
        assert l1_enabled()
    monkeypatch.setenv("TX_AGENT_L1_ENABLED", "0")
    assert not l1_enabled()


def test_draft_proposal_from_open_case(fixture_tools):
    investigation = investigate_case(fixture_tools, "d_upi_fee")
    proposal = draft_proposal(investigation, run_id="run1", created_at="2025-06-10T00:00:00+00:00")
    assert proposal is not None
    assert len(proposal.proposal_id) == 32
    assert proposal.run_id == "run1"
    assert proposal.snapshot_id == investigation.snapshot.snapshot_id
    assert proposal.tx_id == "d_upi_fee"
    assert proposal.proposed_transition == "ROUTE_FEE_MISMATCH_CORRECTION"
    assert proposal.created_by == "agent"
    assert proposal.state == "DRAFTED"
    assert proposal.settlement_row_id == investigation.case.settlements[0].row_id
    assert proposal.reason == investigation.dossier.root_cause
    assert proposal.evidence_refs
    assert len(proposal.evidence_refs) == len(set(proposal.evidence_refs))
    assert proposal.confidence == investigation.dossier.confidence
    assert proposal.composer == "deterministic"
    assert proposal.created_at == "2025-06-10T00:00:00+00:00"


def test_draft_proposals_all_open_and_skips_matched(fixture_tools):
    investigations = [
        investigate_case(fixture_tools, row.txn_id) for row in fixture_tools.list_cases("OPEN")
    ]
    proposals = draft_proposals(investigations, run_id="batch")
    assert len(proposals) == 11
    assert {p.proposed_transition for p in proposals} >= {
        "ROUTE_FEE_MISMATCH_CORRECTION",
        "REQUEST_WEBHOOK_REPLAY",
        "ESCALATE_CURRENCY_MISMATCH",
        "ESCALATE_REVERSAL",
        "REQUEST_MISSING_LEG",
    }
    matched = investigate_case(fixture_tools, "a_cc")
    assert draft_proposal(matched, run_id="batch") is None
    assert all(p.run_id == "batch" for p in proposals)


def test_draft_proposal_rejects_unverified_or_empty_evidence(fixture_tools):
    investigation = investigate_case(fixture_tools, "d_upi_fee")
    unverified = investigation.model_copy(
        update={"verification": VerifierResult(ok=False, errors=["bad"])}
    )
    with pytest.raises(ValueError, match="unverified dossier"):
        draft_proposal(unverified, run_id="run")
    no_refs = investigation.model_copy(
        update={"dossier": investigation.dossier.model_copy(update={"findings": []})}
    )
    with pytest.raises(ValueError, match="no evidence refs"):
        draft_proposal(no_refs, run_id="run")


def test_draft_proposal_routing_branches(fixture_tools):
    investigation = investigate_case(fixture_tools, "d_upi_fee")
    dossier = investigation.dossier
    within = investigation.model_copy(
        update={
            "within_tolerance": True,
            "dossier": dossier.model_copy(update={"status_at_snapshot": "EXCEPTION_FEE_MISMATCH"}),
        }
    )
    proposal = draft_proposal(within, run_id="run")
    assert proposal is not None and proposal.proposed_transition == "MANUAL_REVIEW"

    missing_quote = investigation.model_copy(update={"fee_quote": None})
    proposal = draft_proposal(missing_quote, run_id="run")
    assert proposal is not None and proposal.proposed_transition == "REQUEST_MISSING_LEG"

    low_confidence = investigation.model_copy(
        update={"dossier": dossier.model_copy(update={"confidence": "low"})}
    )
    proposal = draft_proposal(low_confidence, run_id="run")
    assert proposal is not None and proposal.proposed_transition == "MANUAL_REVIEW"

    unknown_status = investigation.model_copy(
        update={"dossier": dossier.model_copy(update={"status_at_snapshot": "MYSTERY"})}
    )
    proposal = draft_proposal(unknown_status, run_id="run")
    assert proposal is not None and proposal.proposed_transition == "MANUAL_REVIEW"

    no_settlements = investigation.model_copy(
        update={"case": investigation.case.model_copy(update={"settlements": []})}
    )
    proposal = draft_proposal(no_settlements, run_id="run")
    assert proposal is not None and proposal.settlement_row_id is None

    matched_status = investigation.model_copy(
        update={"dossier": dossier.model_copy(update={"status_at_snapshot": "MATCHED"})}
    )
    assert draft_proposal(matched_status, run_id="run") is None
