"""Snapshot loaders for the read-only agent.

Two local formats are supported today:

- console seed JSON (``console/seed/transactions.json``), the synthetic output
  used by the Flutter console;
- reconciliation fixture YAML (``tests/fixtures/recon_cases.yaml``), the
  hand-labelled cases with webhooks, settlements and expected statuses.

Both are pinned by a content hash: every dossier records the resulting
snapshot id, so an explanation cannot silently drift to another file.
"""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from pathlib import Path

import yaml
from pydantic import BaseModel

from src.agent.models import CaseRecord, LegRow, SnapshotMeta
from src.common.schemas import EXCEPTION_MISSING_WEBHOOK, MATCHED


class Snapshot(BaseModel):
    meta: SnapshotMeta
    cases: dict[str, CaseRecord]


def _snapshot_id(raw: bytes) -> str:
    return "snap_" + hashlib.sha256(raw).hexdigest()[:12]


def _date_prefix(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return text[:10]


def _load_seed(path: Path, raw: bytes) -> Snapshot:
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, list):
        raise ValueError(f"console seed must be a JSON array: {path}")
    cases: dict[str, CaseRecord] = {}
    for item in data:
        if not isinstance(item, dict) or "txnId" not in item or "status" not in item:
            raise ValueError(f"console seed row missing txnId/status: {path}")
        txn_id = str(item["txnId"])
        if txn_id in cases:
            raise ValueError(f"duplicate transaction id in snapshot: {txn_id}")
        status = str(item["status"])
        amount = item.get("amountPaise")
        settled = item.get("settledPaise")
        currency = item.get("currency")
        instrument = item.get("instrumentType")
        merchant = item.get("merchantId")
        transacted_at = _date_prefix(item.get("transactedAt"))
        reference = item.get("bankRefId")
        # A missing-webhook row is a settlement placeholder in the ledger; the
        # amount column belongs to the placeholder, so it is not a gateway leg.
        webhook = None
        if status != EXCEPTION_MISSING_WEBHOOK:
            webhook = LegRow(
                row_id=f"webhook:{txn_id}",
                leg="WEBHOOK",
                amount_paise=amount
                if isinstance(amount, int) and not isinstance(amount, bool)
                else None,
                date=transacted_at,
                instrument_type=instrument,
                merchant_id=merchant,
                currency=currency,
                reference=reference,
                note="console seed row",
            )
        # The seed exports the mart's matched_amount_paise, which the pipeline
        # sets to the gross amount for MATCHED rows, not the net settlement.
        # When the fee is non-zero that column is a gross placeholder, not a
        # settlement leg; treating it as settled net would fabricate a mismatch.
        net = item.get("netPaise")
        gross_placeholder = (
            status == MATCHED
            and isinstance(settled, int)
            and isinstance(amount, int)
            and isinstance(net, int)
            and settled == amount
            and net != amount
        )
        settlements = []
        if isinstance(settled, int) and not isinstance(settled, bool) and not gross_placeholder:
            settlements.append(
                LegRow(
                    row_id=f"settlement:{txn_id}",
                    leg="SETTLEMENT",
                    amount_paise=settled,
                    date=transacted_at,
                    instrument_type=instrument,
                    merchant_id=merchant,
                    currency=currency,
                    reference=reference,
                    note="console seed row; settlement date approximated from transactedAt",
                )
            )
        cases[txn_id] = CaseRecord(
            txn_id=txn_id,
            status=status,
            webhook=webhook,
            settlements=settlements,
        )
    meta = SnapshotMeta(
        snapshot_id=_snapshot_id(raw),
        batch_date=None,
        source=f"console-seed:{path.name}",
        case_count=len(cases),
    )
    return Snapshot(meta=meta, cases=cases)


def _fixture_webhook(row: dict, txn_id: str) -> LegRow:
    return LegRow(
        row_id=f"webhook:{txn_id}",
        leg="WEBHOOK",
        amount_paise=row.get("amount_paise"),
        date=_date_prefix(row.get("timestamp_utc")),
        instrument_type=row.get("instrument_type"),
        merchant_id=row.get("merchant_id"),
        currency=row.get("currency"),
        reference=None,
        note="recon_cases fixture webhook",
    )


def _fixture_settlement(row: dict, index: int) -> LegRow:
    return LegRow(
        row_id=str(row.get("settlement_id") or f"settlement-{index}"),
        leg="SETTLEMENT",
        amount_paise=row.get("settled_amount_paise"),
        date=str(row["settlement_date"]) if row.get("settlement_date") is not None else None,
        instrument_type=row.get("instrument_type"),
        merchant_id=row.get("merchant_id"),
        currency=row.get("currency"),
        reference=row.get("bank_ref_id"),
        note="recon_cases fixture settlement",
    )


def _load_fixture(path: Path, raw: bytes) -> Snapshot:
    data = yaml.safe_load(raw.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"fixture snapshot must be a mapping: {path}")
    webhooks = {str(row["id"]): row for row in (data.get("webhooks") or []) if "id" in row}
    settlements: dict[str, list[LegRow]] = defaultdict(list)
    for index, row in enumerate(data.get("settlements") or []):
        if "tx" not in row:
            raise ValueError(f"fixture settlement[{index}] missing tx: {path}")
        settlements[str(row["tx"])].append(_fixture_settlement(row, index))
    bank_rows: dict[str, list[LegRow]] = defaultdict(list)
    bank = data.get("bank") or {}
    for index, row in enumerate(bank.get("statements") or []):
        target = row.get("link_tx")
        if target is None:
            continue
        bank_rows[str(target)].append(
            LegRow(
                row_id=str(row.get("id") or f"bank-{index}"),
                leg="BANK",
                amount_paise=row.get("amount_paise"),
                date=str(row["value_date"]) if row.get("value_date") is not None else None,
                instrument_type=None,
                merchant_id=None,
                currency=None,
                reference=None,
                note=str(row.get("narrative") or "recon_cases fixture statement"),
            )
        )
    cases: dict[str, CaseRecord] = {}
    for row in data.get("cases") or []:
        if "id" not in row or "expect_status" not in row:
            raise ValueError(f"fixture case missing id/expect_status: {path}")
        txn_id = str(row["id"])
        if txn_id in cases:
            raise ValueError(f"duplicate transaction id in snapshot: {txn_id}")
        webhook_raw = webhooks.get(txn_id)
        cases[txn_id] = CaseRecord(
            txn_id=txn_id,
            status=str(row["expect_status"]),
            webhook=_fixture_webhook(webhook_raw, txn_id) if webhook_raw else None,
            settlements=settlements.get(txn_id, []),
            bank_rows=bank_rows.get(txn_id, []),
        )
    meta_raw = data.get("meta") or {}
    meta = SnapshotMeta(
        snapshot_id=_snapshot_id(raw),
        batch_date=str(meta_raw["batch_date"]) if meta_raw.get("batch_date") else None,
        source=f"fixture:{path.name}",
        case_count=len(cases),
    )
    return Snapshot(meta=meta, cases=cases)


def load_snapshot(path: str | Path) -> Snapshot:
    """Load a JSON console seed or YAML reconciliation fixture, fail-closed."""
    source = Path(path)
    if not source.is_file():
        raise FileNotFoundError(f"snapshot file not found: {source}")
    raw = source.read_bytes()
    if source.suffix.lower() == ".json":
        snapshot = _load_seed(source, raw)
    elif source.suffix.lower() in {".yaml", ".yml"}:
        snapshot = _load_fixture(source, raw)
    else:
        raise ValueError(f"unsupported snapshot format: {source.suffix} (use .json or .yaml)")
    if not snapshot.cases:
        raise ValueError(f"snapshot has no cases: {source}")
    return snapshot
