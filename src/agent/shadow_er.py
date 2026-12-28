"""Splink-style pairwise shadow entity resolution (proposal-only).

The repo does not ship the Splink package. This module implements the same
Fellegi-Sunter comparison model directly: every feature has an m-probability
(agreement given a link) and a u-probability (agreement given a non-link), and
the log-odds sum is converted to an integer probability in basis points. The
feature names and parameters are kept in one table so a later Splink adapter
can reuse them without changing the output contract.

Output is read-only candidate evidence for human review. It never writes a
link, a match or a reconciliation status.
"""

from __future__ import annotations

import json
import math
from datetime import date
from typing import Literal

from pydantic import BaseModel, Field

from src.agent.proposals import Proposal
from src.agent.tools import CaseContext, ReconTools

# (feature, m_probability, u_probability). Values mirror a simple trained
# Splink comparison matrix; they are deliberately conservative and explicit.
FEATURE_WEIGHTS: dict[str, tuple[float, float]] = {
    "ref_exact": (0.95, 0.01),
    "currency_exact": (0.98, 0.10),
    "instrument_exact": (0.95, 0.20),
    "merchant_exact": (0.90, 0.05),
    "fee_expected_net": (0.95, 0.02),
    "amount_close": (0.70, 0.08),
    "amount_off": (0.03, 0.55),
    "date_within_1d": (0.90, 0.05),
    "date_within_3d": (0.70, 0.20),
    "date_far": (0.03, 0.35),
}
PRIOR_MATCH_RATE = 0.01
DEFAULT_THRESHOLD_BPS = 7000


class ShadowProposal(BaseModel):
    model: str = "splink-style-shadow-v1"
    webhook_txn_id: str
    settlement_txn_id: str
    settlement_row_id: str
    probability_bps: int = Field(ge=0, le=10000)
    log_odds: float
    band: Literal["HIGH", "MEDIUM"]
    features: list[str] = Field(default_factory=list)
    disagreements: list[str] = Field(default_factory=list)
    prior_match_rate: float = PRIOR_MATCH_RATE
    proposal_only: bool = True


class ShadowQueue(BaseModel):
    snapshot_id: str
    open_cases: int
    pairs_scanned: int
    threshold_bps: int
    count: int
    proposals: list[ShadowProposal] = Field(default_factory=list)


def _weight(feature: str) -> float:
    m_prob, u_prob = FEATURE_WEIGHTS[feature]
    return math.log(m_prob / u_prob)


def _date(value: str | None) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        return None


def _compare(
    webhook_ctx: CaseContext,
    settlement_ctx: CaseContext,
    settlement_row_id: str,
) -> tuple[float, list[str], list[str], bool] | None:
    webhook = webhook_ctx.case.webhook
    matches = [row for row in settlement_ctx.case.settlements if row.row_id == settlement_row_id]
    if webhook is None or not matches:
        return None
    settlement = matches[0]
    features: list[str] = []
    disagreements: list[str] = []
    total = math.log(PRIOR_MATCH_RATE / (1 - PRIOR_MATCH_RATE))
    blocking = False

    if webhook.reference and settlement.reference and webhook.reference == settlement.reference:
        total += _weight("ref_exact")
        features.append("ref_exact")
        blocking = True

    if webhook.currency is not None and settlement.currency is not None:
        if webhook.currency == settlement.currency:
            total += _weight("currency_exact")
            features.append("currency_exact")
            blocking = True
        else:
            disagreements.append("currency_differs")
    if webhook.instrument_type is not None and settlement.instrument_type is not None:
        if webhook.instrument_type == settlement.instrument_type:
            total += _weight("instrument_exact")
            features.append("instrument_exact")
            blocking = blocking or settlement.currency is not None
        else:
            disagreements.append("instrument_differs")
    if webhook.merchant_id is not None and settlement.merchant_id is not None:
        if webhook.merchant_id == settlement.merchant_id:
            total += _weight("merchant_exact")
            features.append("merchant_exact")
        else:
            disagreements.append("merchant_differs")

    quote = webhook_ctx.fee_quote
    if quote is not None and settlement.amount_paise is not None:
        gap = abs(quote.net_paise - settlement.amount_paise)
        if gap <= max(quote.tolerance_paise, 1):
            total += _weight("fee_expected_net")
            features.append("fee_expected_net")
            blocking = True
        elif quote.net_paise != 0 and gap * 100 <= abs(quote.net_paise):
            total += _weight("amount_close")
            features.append("amount_close")
            blocking = True
        else:
            total += _weight("amount_off")
            disagreements.append("amount_off")

    wh_date = _date(webhook.date)
    st_date = _date(settlement.date)
    if wh_date is not None and st_date is not None:
        days = abs((st_date - wh_date).days)
        if days <= 1:
            total += _weight("date_within_1d")
            features.append("date_within_1d")
        elif days <= 3:
            total += _weight("date_within_3d")
            features.append("date_within_3d")
        else:
            total += _weight("date_far")
            disagreements.append("date_far")

    if not blocking or not features:
        return None
    return total, features, disagreements, True


def _probability_bps(log_odds: float) -> int:
    probability = 1.0 / (1.0 + math.exp(-log_odds))
    return int(round(probability * 10000))


def shadow_proposals(
    tools: ReconTools,
    *,
    threshold_bps: int = DEFAULT_THRESHOLD_BPS,
    limit: int | None = None,
) -> ShadowQueue:
    """Score open-case webhook vs settlement pairs and return review candidates."""
    if not (0 <= threshold_bps <= 10000):
        raise ValueError("threshold_bps must be between 0 and 10000")
    if limit is not None and limit < 1:
        raise ValueError("shadow limit must be positive")
    open_rows = tools.list_cases("OPEN")
    contexts = [tools.collect(row.txn_id) for row in open_rows]
    webhooks = [ctx for ctx in contexts if ctx.case.webhook is not None]
    settlements = [(ctx, row.row_id) for ctx in contexts for row in ctx.case.settlements]
    proposals: list[ShadowProposal] = []
    pairs_scanned = 0
    for webhook_ctx in webhooks:
        for settlement_ctx, row_id in settlements:
            if webhook_ctx.case.txn_id == settlement_ctx.case.txn_id:
                continue
            pairs_scanned += 1
            comparison = _compare(webhook_ctx, settlement_ctx, row_id)
            if comparison is None:
                continue
            log_odds, features, disagreements, _ = comparison
            bps = _probability_bps(log_odds)
            if bps < threshold_bps:
                continue
            proposals.append(
                ShadowProposal(
                    webhook_txn_id=webhook_ctx.case.txn_id,
                    settlement_txn_id=settlement_ctx.case.txn_id,
                    settlement_row_id=row_id,
                    probability_bps=bps,
                    log_odds=round(log_odds, 4),
                    band="HIGH" if bps >= 9000 else "MEDIUM",
                    features=features,
                    disagreements=disagreements,
                )
            )
    proposals.sort(
        key=lambda item: (-item.probability_bps, item.webhook_txn_id, item.settlement_row_id)
    )
    if limit is not None:
        proposals = proposals[:limit]
    return ShadowQueue(
        snapshot_id=tools.snapshot.meta.snapshot_id,
        open_cases=len(open_rows),
        pairs_scanned=pairs_scanned,
        threshold_bps=threshold_bps,
        count=len(proposals),
        proposals=proposals,
    )


def shadow_proposal_as_proposal(
    item: ShadowProposal,
    *,
    run_id: str,
    tools: ReconTools,
    created_at: str | None = None,
) -> Proposal:
    """Wrap a shadow candidate in the shared proposal contract for persistence."""
    from src.agent.proposals import _now

    settlement_ctx = tools.collect(item.settlement_txn_id)
    index = next(
        (
            idx
            for idx, row in enumerate(settlement_ctx.case.settlements)
            if row.row_id == item.settlement_row_id
        ),
        0,
    )
    references = [
        f"webhook:{item.webhook_txn_id}",
        f"settlement:{index}:{item.settlement_row_id}",
    ]
    return Proposal(
        proposal_id=f"shadow-{item.webhook_txn_id}-{item.settlement_row_id}",
        run_id=run_id,
        snapshot_id=tools.snapshot.meta.snapshot_id,
        tx_id=item.webhook_txn_id,
        settlement_row_id=item.settlement_row_id,
        proposed_transition="REVIEW_SHADOW_LINK",
        reason=(
            f"Shadow ER candidate link to transaction {item.settlement_txn_id} "
            f"({item.probability_bps} bps, {item.band}); proposal only, no link written."
        ),
        evidence_refs=references,
        confidence="high" if item.band == "HIGH" else "medium",
        composer=item.model,
        created_at=created_at or _now(),
    )


def shadow_queue_json(queue: ShadowQueue) -> str:
    return json.dumps(queue.model_dump(mode="json"), sort_keys=True)
