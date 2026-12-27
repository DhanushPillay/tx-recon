"""Deterministic, read-only tools exposed to the agent.

Every number a dossier can quote comes from one of these tools. The fee tool
delegates to the same FeeEngine the pipeline uses, and the settlement fold
mirrors the redelivery/instalment rules in processing.reconcile without
needing Spark.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Literal

from src.agent.models import (
    KNOWN_STATUSES,
    CaseRecord,
    CaseSummary,
    EvidenceRef,
    FeeQuote,
    FoldedSettlement,
    LegRow,
    SnapshotMeta,
)
from src.agent.snapshot import Snapshot
from src.common.schemas import INSTRUMENT_TYPES, MATCHED
from src.processing.fee_engine import FeeEngine


def _sort_key(row: LegRow) -> tuple[str, str, str]:
    return (row.date or "", row.reference or "", row.row_id)


def _parse_iso_date(value: str | None) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        return None


def fold_settlements(rows: list[LegRow]) -> FoldedSettlement | None:
    """Collapse redeliveries, then sum instalments, mirroring fold_settlements.

    Rows identical on amount, date and bank reference collapse to one. What
    survives is summed per transaction and the latest row in the reconcile
    ordering supplies the effective date, instrument, merchant and currency.
    """
    if not rows:
        return None
    distinct: dict[tuple[int | None, str | None, str | None], LegRow] = {}
    for row in sorted(rows, key=_sort_key):
        key = (row.amount_paise, row.date, row.reference)
        distinct.setdefault(key, row)
    kept = list(distinct.values())
    latest = max(kept, key=_sort_key)
    return FoldedSettlement(
        total_paise=sum(row.amount_paise or 0 for row in kept),
        row_count=len(rows),
        distinct_count=len(kept),
        collapsed_count=len(rows) - len(kept),
        partial=len(kept) > 1,
        effective_date=latest.date,
        bank_ref_ids=sorted({row.reference for row in kept if row.reference}),
        instrument_type=latest.instrument_type,
        merchant_id=latest.merchant_id,
        currency=latest.currency,
    )


def _collect_ints(value, into: set[int]) -> None:
    if isinstance(value, bool):
        return
    if isinstance(value, int):
        into.add(value)
    elif isinstance(value, dict):
        for item in value.values():
            _collect_ints(item, into)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _collect_ints(item, into)


@dataclass
class CaseContext:
    snapshot: SnapshotMeta
    summary: CaseSummary
    case: CaseRecord
    folded: FoldedSettlement | None
    fee_quote: FeeQuote | None
    variance_paise: int | None
    within_tolerance: bool | None
    evidence: list[EvidenceRef]
    allowed_amounts: set[int]
    tool_trace: list[str]


class ReconTools:
    """Read-only tool layer over one pinned snapshot and one FeeEngine."""

    def __init__(self, snapshot: Snapshot, fee_engine: FeeEngine | None = None):
        self.snapshot = snapshot
        self.engine = fee_engine or FeeEngine()
        self._context_cache: dict[str, CaseContext] = {}

    def get_transaction(self, txn_id: str) -> CaseRecord:
        try:
            return self.snapshot.cases[txn_id]
        except KeyError:
            raise KeyError(f"unknown transaction: {txn_id}") from None

    def explain_fee(
        self,
        gross_paise: int,
        instrument_type: str,
        merchant_id: str | None,
        settlement_date: str | None,
        date_source: Literal["settlement", "webhook", "none"] = "none",
    ) -> FeeQuote:
        parsed_date = _parse_iso_date(settlement_date)
        effective_date = parsed_date.isoformat() if parsed_date else None
        rate = self.engine.get_rate_for_date(instrument_type, merchant_id, effective_date)
        result = self.engine.compute_fee(gross_paise, instrument_type, merchant_id, effective_date)
        earliest = min(
            _parse_iso_date(str(card.get("effective_from"))) or date.min
            for card in self.engine.rate_cards
        )
        in_history = parsed_date is not None and parsed_date >= earliest
        return FeeQuote(
            gross_paise=gross_paise,
            rate_bps=result.rate_bps,
            fee_before_gst_paise=result.fee_paise - result.gst_paise,
            gst_paise=result.gst_paise,
            fee_paise=result.fee_paise,
            net_paise=result.net_paise,
            tolerance_paise=int(rate.get("tolerance_paise", self.engine.default_tolerance_paise)),
            rate_version=result.rate_version,
            instrument_type=instrument_type,
            merchant_id=merchant_id,
            date_used=effective_date,
            date_source=date_source,
            instrument_known=instrument_type in INSTRUMENT_TYPES,
            date_in_rate_history=in_history,
        )

    def _build_evidence(
        self,
        case: CaseRecord,
        folded: FoldedSettlement | None,
        quote: FeeQuote | None,
    ) -> list[EvidenceRef]:
        meta = self.snapshot.meta
        evidence: list[EvidenceRef] = [
            EvidenceRef(
                ref_id=f"snapshot:{case.txn_id}",
                source="PUBLISHED_SNAPSHOT",
                label="Published status row",
                detail=f"status={case.status}; snapshot={meta.snapshot_id}",
            )
        ]
        if case.webhook:
            row = case.webhook
            evidence.append(
                EvidenceRef(
                    ref_id=f"webhook:{case.txn_id}",
                    source="WEBHOOK",
                    label="Gateway webhook",
                    detail=(
                        f"date={row.date}; instrument={row.instrument_type}; "
                        f"merchant={row.merchant_id}; currency={row.currency}"
                    ),
                    amount_paise=row.amount_paise,
                )
            )
        for index, row in enumerate(case.settlements):
            evidence.append(
                EvidenceRef(
                    ref_id=f"settlement:{index}:{row.row_id}",
                    source="SETTLEMENT",
                    label=f"Settlement row {index + 1}",
                    detail=(
                        f"date={row.date}; bank_ref={row.reference}; "
                        f"instrument={row.instrument_type}; merchant={row.merchant_id}; "
                        f"currency={row.currency}"
                    ),
                    amount_paise=row.amount_paise,
                )
            )
        for index, row in enumerate(case.bank_rows):
            evidence.append(
                EvidenceRef(
                    ref_id=f"bank:{index}:{row.row_id}",
                    source="BANK",
                    label=f"Bank statement row {index + 1}",
                    detail=f"date={row.date}; note={row.note}",
                    amount_paise=row.amount_paise,
                )
            )
        if quote:
            evidence.append(
                EvidenceRef(
                    ref_id=f"fee:{case.txn_id}",
                    source="FEE_ENGINE",
                    label="Fee engine quote",
                    detail=(
                        f"card={quote.rate_version}; bps={quote.rate_bps}; "
                        f"fee={quote.fee_paise}; gst={quote.gst_paise}; "
                        f"tolerance={quote.tolerance_paise}; date={quote.date_used}"
                    ),
                    amount_paise=quote.net_paise,
                )
            )
        return evidence

    def collect(self, txn_id: str) -> CaseContext:
        """Run every read-only tool for one transaction and return the context."""
        if txn_id in self._context_cache:
            return self._context_cache[txn_id]
        case = self.get_transaction(txn_id)
        folded = fold_settlements(case.settlements)
        webhook = case.webhook
        gross = webhook.amount_paise if webhook else None
        settled = folded.total_paise if folded else None
        if folded and folded.instrument_type:
            instrument = folded.instrument_type
        elif webhook and webhook.instrument_type:
            instrument = webhook.instrument_type
        else:
            instrument = None
        if folded and folded.merchant_id is not None:
            merchant = folded.merchant_id
        elif webhook and webhook.merchant_id is not None:
            merchant = webhook.merchant_id
        else:
            merchant = None
        date_source: Literal["settlement", "webhook", "none"]
        if folded and folded.effective_date:
            date_raw = folded.effective_date
            date_source = "settlement"
        elif webhook and webhook.date:
            date_raw = webhook.date
            date_source = "webhook"
        else:
            date_raw = None
            date_source = "none"
        quote = None
        if gross is not None and gross >= 0 and instrument:
            quote = self.explain_fee(gross, instrument, merchant, date_raw, date_source)
        variance = None
        within = None
        if quote is not None and settled is not None:
            variance = quote.net_paise - settled
            within = abs(variance) <= quote.tolerance_paise
        evidence = self._build_evidence(case, folded, quote)
        summary = CaseSummary(
            txn_id=case.txn_id,
            status=case.status,
            amount_paise=gross,
            settled_paise=settled,
            variance_paise=variance,
            merchant_id=merchant,
            instrument_type=instrument,
            currency=(
                folded.currency
                if folded and folded.currency is not None
                else (webhook.currency if webhook else None)
            ),
            transacted_at=webhook.date if webhook else None,
        )
        allowed: set[int] = set()
        _collect_ints(case.model_dump(), allowed)
        _collect_ints(folded.model_dump() if folded else {}, allowed)
        _collect_ints(quote.model_dump() if quote else {}, allowed)
        _collect_ints(evidence, allowed)
        if variance is not None:
            allowed.add(variance)
            allowed.add(abs(variance))
        trace = [
            f"get_transaction({txn_id}) -> status={case.status}, settlements={len(case.settlements)}"
        ]
        if folded:
            trace.append(
                f"fold_settlements() -> total={folded.total_paise}, rows={folded.row_count}, "
                f"distinct={folded.distinct_count}, collapsed={folded.collapsed_count}"
            )
        if quote:
            trace.append(
                f"explain_fee() -> net={quote.net_paise}, card={quote.rate_version}, bps={quote.rate_bps}"
            )
        trace.append(f"list_evidence() -> {len(evidence)} refs")
        context = CaseContext(
            snapshot=self.snapshot.meta,
            summary=summary,
            case=case,
            folded=folded,
            fee_quote=quote,
            variance_paise=variance,
            within_tolerance=within,
            evidence=evidence,
            allowed_amounts=allowed,
            tool_trace=trace,
        )
        self._context_cache[txn_id] = context
        return context

    def status_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for case in self.snapshot.cases.values():
            counts[case.status] = counts.get(case.status, 0) + 1
        return dict(sorted(counts.items(), key=lambda item: (-item[1], item[0])))

    def list_cases(self, status_filter: str = "OPEN") -> list[CaseSummary]:
        if status_filter not in {"OPEN", "ALL"} and status_filter not in KNOWN_STATUSES:
            raise ValueError(f"unknown status filter: {status_filter}")
        rows: list[CaseSummary] = []
        for txn_id, case in self.snapshot.cases.items():
            if status_filter == "OPEN" and case.status == MATCHED:
                continue
            if status_filter not in {"OPEN", "ALL"} and case.status != status_filter:
                continue
            rows.append(self.collect(txn_id).summary)
        rows.sort(
            key=lambda row: (
                0 if row.variance_paise is not None else 1,
                -abs(row.variance_paise or 0),
                row.txn_id,
            )
        )
        return rows
