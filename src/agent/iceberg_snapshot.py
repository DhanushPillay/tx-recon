"""Read-only Iceberg snapshot reader for the investigator.

Reads the published webhook table plus optional settlement/bank tables through
the Spark catalog (``spark.table`` only, never arbitrary SQL). The result is a
plain ``Snapshot`` so the workspace and investigator stay independent of Spark.
The published repo persists only the webhook table; settlement and bank tables
are optional inputs until batch staging tables are persisted.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from pathlib import Path
from typing import Any, Protocol

import yaml

from src.agent.models import (
    CaseRecord,
    LegRow,
    SnapshotMeta,
)
from src.agent.snapshot import Snapshot, _snapshot_id
from src.common.schemas import EXCEPTION_MISSING_WEBHOOK

IDENTIFIER_CHARS = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-")


class DataFrameLike(Protocol):
    def collect(self) -> Iterable[Any]: ...


class SparkLike(Protocol):
    def table(self, name: str) -> DataFrameLike: ...


def _check_table_name(name: str) -> str:
    text = (name or "").strip()
    if not text or any(char not in IDENTIFIER_CHARS for char in text):
        raise ValueError(f"invalid table name: {name!r}")
    return text


def _row_dict(row: Any) -> dict[str, Any]:
    if isinstance(row, dict):
        return row
    as_dict = getattr(row, "asDict", None)
    if callable(as_dict):
        return dict(as_dict(recursive=True))
    return {key: getattr(row, key) for key in getattr(row, "__fields__", [])}


def _text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _date_text(value: Any) -> str | None:
    text = _text(value)
    if text is None:
        return None
    if len(text) >= 10 and text[4:5] == "-" and text[7:8] == "-":
        return text[:10]
    return text


def _int_or_none(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _rows(spark: SparkLike, table: str) -> list[dict[str, Any]]:
    return [_row_dict(row) for row in spark.table(table).collect()]


def snapshot_to_fixture_dict(snapshot: Snapshot) -> dict[str, Any]:
    """Convert a Snapshot back into the recon_cases fixture mapping."""
    webhooks: list[dict[str, Any]] = []
    settlements: list[dict[str, Any]] = []
    statements: list[dict[str, Any]] = []
    cases: list[dict[str, Any]] = []
    for txn_id, record in snapshot.cases.items():
        cases.append({"id": txn_id, "expect_status": record.status})
        if record.webhook is not None:
            hook = record.webhook
            webhooks.append(
                {
                    "id": txn_id,
                    "amount_paise": hook.amount_paise,
                    "instrument_type": hook.instrument_type,
                    "merchant_id": hook.merchant_id,
                    "currency": hook.currency,
                    "timestamp_utc": hook.date,
                    "reference": hook.reference,
                }
            )
        for row in record.settlements:
            item: dict[str, Any] = {
                "tx": txn_id,
                "settlement_id": row.row_id,
                "settled_amount_paise": row.amount_paise,
                "settlement_date": row.date,
                "instrument_type": row.instrument_type,
                "merchant_id": row.merchant_id,
                "currency": row.currency,
                "bank_ref_id": row.reference,
            }
            settlements.append(item)
        for row in record.bank_rows:
            statements.append(
                {
                    "id": row.row_id,
                    "link_tx": txn_id,
                    "amount_paise": row.amount_paise,
                    "value_date": row.date,
                    "narrative": row.note,
                }
            )
    return {
        "meta": {"batch_date": snapshot.meta.batch_date},
        "webhooks": webhooks,
        "settlements": settlements,
        "bank": {"statements": statements},
        "cases": cases,
    }


def export_fixture_yaml(snapshot: Snapshot, path: str | Path) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = snapshot_to_fixture_dict(snapshot)
    target.write_text(
        yaml.safe_dump(payload, sort_keys=False, allow_unicode=True),
        encoding="utf-8",
    )
    return target


def load_iceberg_snapshot(
    spark: SparkLike,
    *,
    webhooks_table: str = "nessie.db.webhooks",
    settlements_table: str | None = None,
    bank_rows_table: str | None = None,
    batch_date: str | None = None,
) -> Snapshot:
    """Build a pinned Snapshot from read-only published tables."""
    hooks_name = _check_table_name(webhooks_table)
    settlement_rows: list[dict[str, Any]] = []
    bank_rows: list[dict[str, Any]] = []
    if settlements_table is not None:
        settlement_rows = _rows(spark, _check_table_name(settlements_table))
    if bank_rows_table is not None:
        bank_rows = _rows(spark, _check_table_name(bank_rows_table))

    grouped_settlements: dict[str, list[LegRow]] = defaultdict(list)
    for index, row in enumerate(settlement_rows):
        txn_id = _text(row.get("transaction_id"))
        if txn_id is None:
            raise ValueError(f"settlement row[{index}] missing transaction_id")
        grouped_settlements[txn_id].append(
            LegRow(
                row_id=_text(row.get("settlement_id")) or f"settlement-{index}",
                leg="SETTLEMENT",
                amount_paise=_int_or_none(row.get("settled_amount_paise")),
                date=_date_text(row.get("settlement_date")),
                instrument_type=_text(row.get("instrument_type")),
                merchant_id=_text(row.get("merchant_id")),
                currency=_text(row.get("currency")),
                reference=_text(row.get("bank_ref_id")),
                note="iceberg settlement table",
            )
        )
    grouped_banks: dict[str, list[LegRow]] = defaultdict(list)
    for index, row in enumerate(bank_rows):
        txn_id = _text(row.get("transaction_id"))
        if txn_id is None:
            raise ValueError(f"bank row[{index}] missing transaction_id")
        grouped_banks[txn_id].append(
            LegRow(
                row_id=_text(row.get("statement_id")) or f"bank-{index}",
                leg="BANK",
                amount_paise=_int_or_none(row.get("amount_paise")),
                date=_date_text(row.get("value_date")),
                note=_text(row.get("narrative")) or "iceberg bank statement table",
            )
        )

    cases: dict[str, CaseRecord] = {}
    raw_hooks: list[dict[str, Any]] = []
    for index, row in enumerate(_rows(spark, hooks_name)):
        txn_id = _text(row.get("transaction_id"))
        status = _text(row.get("reconciliation_status"))
        if txn_id is None or status is None:
            raise ValueError(f"webhook row[{index}] missing transaction_id/reconciliation_status")
        if txn_id in cases:
            raise ValueError(f"duplicate transaction id in snapshot: {txn_id}")
        raw_hooks.append({"txn_id": txn_id, "status": status, "row": row})
        webhook = None
        if status != EXCEPTION_MISSING_WEBHOOK:
            webhook = LegRow(
                row_id=f"webhook:{txn_id}",
                leg="WEBHOOK",
                amount_paise=_int_or_none(row.get("amount_paise")),
                date=_date_text(row.get("timestamp_utc")),
                instrument_type=_text(row.get("instrument_type")),
                merchant_id=_text(row.get("merchant_id")),
                currency=_text(row.get("currency")),
                reference=_text(row.get("bank_ref_id")),
                note="iceberg webhooks table",
            )
        cases[txn_id] = CaseRecord(
            txn_id=txn_id,
            status=status,
            webhook=webhook,
            settlements=[],
            bank_rows=[],
        )
    if not cases:
        raise ValueError(f"snapshot has no cases: {hooks_name}")

    orphans = sorted((set(grouped_settlements) | set(grouped_banks)) - set(cases))
    if orphans:
        raise ValueError(
            "settlement/bank rows reference unknown transactions: " + ", ".join(orphans[:5])
        )
    for txn_id in list(cases):
        cases[txn_id] = cases[txn_id].model_copy(
            update={
                "settlements": grouped_settlements.get(txn_id, []),
                "bank_rows": grouped_banks.get(txn_id, []),
            }
        )

    canonical = yaml.safe_dump(
        [
            {"txn": item["txn_id"], "status": item["status"], "row": item["row"]}
            for item in raw_hooks
        ]
        + [{"settlements": []}, {"settlements": settlement_rows}, {"bank": bank_rows}],
        sort_keys=True,
        allow_unicode=True,
    ).encode("utf-8")
    meta = SnapshotMeta(
        snapshot_id=_snapshot_id(canonical),
        batch_date=batch_date,
        source=f"iceberg:{hooks_name}",
        case_count=len(cases),
    )
    return Snapshot(meta=meta, cases=cases)
