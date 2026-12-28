"""L1 proposal drafting for the reconciliation investigator.

An agent proposal is a routing suggestion attached to a verified dossier and a
pinned snapshot. It never changes a published status and can never name
MATCHED as its transition. The only way it leaves DRAFTED is for a named human
maker to adopt it and a different named human checker to approve it against
the active snapshot.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, Field

from src.agent.models import CaseInvestigation, Confidence
from src.common.schemas import (
    EXCEPTION_CURRENCY_MISMATCH,
    EXCEPTION_DUPLICATE_SETTLEMENT,
    EXCEPTION_DUPLICATE_WEBHOOK,
    EXCEPTION_FEE_MISMATCH,
    EXCEPTION_INVALID,
    EXCEPTION_LATE_UNRESOLVED,
    EXCEPTION_MISSING_BANK_STATEMENT,
    EXCEPTION_MISSING_WEBHOOK,
    EXCEPTION_REVERSAL,
    MATCHED,
    PENDING_RECONCILIATION,
)

ProposalState = Literal["DRAFTED", "ADOPTED", "APPROVED", "REJECTED", "STALE"]

PROPOSAL_STATES = frozenset({"DRAFTED", "ADOPTED", "APPROVED", "REJECTED", "STALE"})
OPEN_PROPOSAL_STATES = frozenset({"DRAFTED", "ADOPTED"})

# Routing actions only. No value names a published status, and MATCHED is
# rejected both by the mapping below and by validate_transition().
STATUS_ROUTES: dict[str, str] = {
    EXCEPTION_FEE_MISMATCH: "ROUTE_FEE_MISMATCH_CORRECTION",
    EXCEPTION_MISSING_WEBHOOK: "REQUEST_WEBHOOK_REPLAY",
    EXCEPTION_MISSING_BANK_STATEMENT: "REQUEST_BANK_STATEMENT",
    EXCEPTION_CURRENCY_MISMATCH: "ESCALATE_CURRENCY_MISMATCH",
    EXCEPTION_REVERSAL: "ESCALATE_REVERSAL",
    EXCEPTION_LATE_UNRESOLVED: "ESCALATE_LATE_UNRESOLVED",
    PENDING_RECONCILIATION: "AWAIT_NEXT_SETTLEMENT_BATCH",
    EXCEPTION_DUPLICATE_WEBHOOK: "ESCALATE_DUPLICATE_WEBHOOK",
    EXCEPTION_DUPLICATE_SETTLEMENT: "ESCALATE_DUPLICATE_SETTLEMENT",
    EXCEPTION_INVALID: "QUARANTINE_INVALID_INPUT",
}
ALLOWED_TRANSITIONS = frozenset(STATUS_ROUTES.values()) | {
    "MANUAL_REVIEW",
    "REQUEST_MISSING_LEG",
    "REVIEW_SHADOW_LINK",
}
FORBIDDEN_TRANSITIONS = frozenset({MATCHED, "SET_MATCHED", "WRITE_MATCHED"})


class Proposal(BaseModel):
    proposal_id: str
    run_id: str
    snapshot_id: str
    tx_id: str
    settlement_row_id: str | None = None
    proposed_transition: str
    reason: str
    evidence_refs: list[str] = Field(min_length=1)
    created_by: Literal["agent"] = "agent"
    state: ProposalState = "DRAFTED"
    confidence: Confidence | None = None
    composer: str = "deterministic"
    created_at: str
    human_maker: str | None = None
    human_checker: str | None = None
    decided_at: str | None = None


def l1_enabled() -> bool:
    """Feature flag for L1 proposal drafting and maker-checker actions."""
    return os.environ.get("TX_AGENT_L1_ENABLED", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def validate_transition(transition: str) -> str:
    """Reject any transition outside the routing allow-list, especially MATCHED."""
    normalized = (transition or "").strip().upper()
    if not normalized:
        raise ValueError("proposed_transition is required")
    if normalized in FORBIDDEN_TRANSITIONS or MATCHED in normalized:
        raise ValueError(f"proposal may not write {MATCHED}: {transition}")
    if normalized not in ALLOWED_TRANSITIONS:
        raise ValueError(f"unknown proposal transition: {transition}")
    return normalized


def _evidence_refs(investigation: CaseInvestigation) -> list[str]:
    refs: list[str] = []
    for finding in investigation.dossier.findings:
        refs.extend(finding.evidence_refs)
    if not refs:
        raise ValueError(f"dossier for {investigation.dossier.txn_id} has no evidence refs")
    return list(dict.fromkeys(refs))


def _route(investigation: CaseInvestigation) -> str:
    status = investigation.dossier.status_at_snapshot
    route = STATUS_ROUTES.get(status, "MANUAL_REVIEW")
    if status == EXCEPTION_FEE_MISMATCH:
        if investigation.within_tolerance is True:
            return "MANUAL_REVIEW"
        if investigation.fee_quote is None or investigation.folded_settlement is None:
            return "REQUEST_MISSING_LEG"
    if investigation.dossier.confidence == "low":
        return "MANUAL_REVIEW"
    return route


def draft_proposal(
    investigation: CaseInvestigation,
    *,
    run_id: str,
    created_at: str | None = None,
) -> Proposal | None:
    """Draft one routing proposal for a verified open case.

    Returns None for MATCHED cases: the agent never proposes changing a matched
    row (or anything at all for a row already matched).
    """
    if not investigation.verification.ok:
        raise ValueError(
            f"cannot draft a proposal from an unverified dossier: {investigation.dossier.txn_id}"
        )
    dossier = investigation.dossier
    if dossier.status_at_snapshot == MATCHED:
        return None
    transition = validate_transition(_route(investigation))
    settlement_row_id = (
        investigation.case.settlements[0].row_id if investigation.case.settlements else None
    )
    return Proposal(
        proposal_id=uuid.uuid4().hex,
        run_id=run_id,
        snapshot_id=dossier.snapshot_id,
        tx_id=dossier.txn_id,
        settlement_row_id=settlement_row_id,
        proposed_transition=transition,
        reason=dossier.root_cause,
        evidence_refs=_evidence_refs(investigation),
        confidence=dossier.confidence,
        composer=dossier.composer,
        created_at=created_at or _now(),
    )


def draft_proposals(
    investigations: Sequence[CaseInvestigation],
    *,
    run_id: str,
    created_at: str | None = None,
) -> list[Proposal]:
    proposals: list[Proposal] = []
    for investigation in investigations:
        proposal = draft_proposal(investigation, run_id=run_id, created_at=created_at)
        if proposal is not None:
            proposals.append(proposal)
    return proposals
