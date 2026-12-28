"""Deterministic review-queue prioritizer.

The ranker only orders cases a human may inspect first. It never proposes or
writes a status and never uses model scores: every point comes from snapshot
fields, FeeEngine variance and verifier confidence so two reviewers see the
same queue for the same snapshot.
"""

from __future__ import annotations

from pydantic import BaseModel, Field

from src.agent.models import Confidence, SnapshotMeta
from src.agent.tools import ReconTools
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
    PENDING_RECONCILIATION,
)

_STATUS_WEIGHT: dict[str, int] = {
    EXCEPTION_CURRENCY_MISMATCH: 70,
    EXCEPTION_REVERSAL: 65,
    EXCEPTION_FEE_MISMATCH: 60,
    EXCEPTION_MISSING_BANK_STATEMENT: 50,
    EXCEPTION_LATE_UNRESOLVED: 45,
    EXCEPTION_MISSING_WEBHOOK: 40,
    EXCEPTION_DUPLICATE_SETTLEMENT: 35,
    EXCEPTION_DUPLICATE_WEBHOOK: 35,
    EXCEPTION_INVALID: 30,
    PENDING_RECONCILIATION: 10,
}
_DEFAULT_WEIGHT = 20


class PriorityCase(BaseModel):
    txn_id: str
    status: str
    score: int = Field(ge=0)
    band: str
    confidence: Confidence | None = None
    variance_paise: int | None = None
    amount_paise: int | None = None
    merchant_id: str | None = None
    instrument_type: str | None = None
    currency: str | None = None
    reasons: list[str] = Field(default_factory=list)


class PriorityQueue(BaseModel):
    snapshot: SnapshotMeta
    filter: str
    count: int
    policy: str = "deterministic-priority-v1"
    cases: list[PriorityCase] = Field(default_factory=list)


def _band(score: int) -> str:
    if score >= 85:
        return "P1"
    if score >= 60:
        return "P2"
    if score >= 35:
        return "P3"
    return "P4"


def score_case(tools: ReconTools, txn_id: str) -> PriorityCase:
    context = tools.collect(txn_id)
    summary = context.summary
    status = summary.status
    base = _STATUS_WEIGHT.get(status, _DEFAULT_WEIGHT)
    score = base
    reasons = [f"status {status}: +{base}"]
    if context.variance_paise is not None:
        if context.within_tolerance is False:
            magnitude = abs(context.variance_paise)
            points = min(30, magnitude // 100)
            score += 15 + points
            reasons.append(f"variance {magnitude} paise beyond tolerance: +{15 + points}")
        elif context.within_tolerance is True and status == EXCEPTION_FEE_MISMATCH:
            score += 10
            reasons.append("published fee exception is within tolerance: +10")
    if context.folded and context.folded.partial:
        score += 5
        reasons.append("multiple distinct settlement rows summed: +5")
    confidence = None
    if context.evidence:
        # Confidence is decided by the same deterministic composer a reviewer sees.
        from src.agent.investigator import investigate

        confidence = investigate(context).confidence
        points = {"high": 0, "medium": 3, "low": 8}[confidence]
        if points:
            score += points
            reasons.append(f"dossier confidence {confidence}: +{points}")
    return PriorityCase(
        txn_id=summary.txn_id,
        status=status,
        score=score,
        band=_band(score),
        confidence=confidence,
        variance_paise=summary.variance_paise,
        amount_paise=summary.amount_paise,
        merchant_id=summary.merchant_id,
        instrument_type=summary.instrument_type,
        currency=summary.currency,
        reasons=reasons,
    )


def prioritize(
    tools: ReconTools,
    *,
    status_filter: str = "OPEN",
    limit: int | None = None,
) -> PriorityQueue:
    if limit is not None and limit < 1:
        raise ValueError("priority limit must be positive")
    rows = tools.list_cases(status_filter)
    scored = [score_case(tools, row.txn_id) for row in rows]
    scored.sort(key=lambda item: (-item.score, item.txn_id))
    if limit is not None:
        scored = scored[:limit]
    return PriorityQueue(
        snapshot=tools.snapshot.meta,
        filter=status_filter,
        count=len(scored),
        cases=scored,
    )
