from __future__ import annotations

from src.agent.models import CaseRecord, LegRow, SnapshotMeta
from src.agent.snapshot import Snapshot


def wh(
    txn_id: str = "t1",
    amount: int | None = 100000,
    *,
    date: str | None = "2025-06-10",
    instrument: str | None = "CREDIT_CARD",
    merchant: str | None = None,
    currency: str | None = "INR",
    reference: str | None = None,
) -> LegRow:
    return LegRow(
        row_id=f"webhook:{txn_id}",
        leg="WEBHOOK",
        amount_paise=amount,
        date=date,
        instrument_type=instrument,
        merchant_id=merchant,
        currency=currency,
        reference=reference,
        note="test webhook",
    )


def st(
    row_id: str = "s1",
    amount: int | None = 97640,
    *,
    date: str | None = "2025-06-11",
    instrument: str | None = "CREDIT_CARD",
    merchant: str | None = None,
    currency: str | None = "INR",
    reference: str | None = "br1",
) -> LegRow:
    return LegRow(
        row_id=row_id,
        leg="SETTLEMENT",
        amount_paise=amount,
        date=date,
        instrument_type=instrument,
        merchant_id=merchant,
        currency=currency,
        reference=reference,
        note="test settlement",
    )


def bk(
    row_id: str = "b1",
    amount: int | None = -50000,
    *,
    date: str | None = "2025-06-11",
    note: str | None = "CHARGEBACK REFUND",
) -> LegRow:
    return LegRow(row_id=row_id, leg="BANK", amount_paise=amount, date=date, note=note)


def case(
    txn_id: str = "t1",
    status: str = "MATCHED",
    *,
    webhook: LegRow | None = None,
    settlements: list[LegRow] | None = None,
    bank_rows: list[LegRow] | None = None,
) -> CaseRecord:
    return CaseRecord(
        txn_id=txn_id,
        status=status,
        webhook=webhook,
        settlements=list(settlements or []),
        bank_rows=list(bank_rows or []),
    )


def snap(cases: list[CaseRecord], *, batch_date: str | None = "2025-06-10") -> Snapshot:
    return Snapshot(
        meta=SnapshotMeta(
            snapshot_id="snap_test000001",
            batch_date=batch_date,
            source="unit-test",
            case_count=len(cases),
        ),
        cases={row.txn_id: row for row in cases},
    )
