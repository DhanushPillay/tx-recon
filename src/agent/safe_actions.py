"""L2 allow-listed safe actions for the reconciliation investigator.

L2 actions are side-channel requests only: open a review ticket, ask for a
missing bank file, or enqueue an idempotent validation. They never touch money
or a reconciliation status. Each action is bound to a stored run and one of
its dossiers, requires a named human requester, and is deduplicated by an
idempotency key so replaying the same request is harmless.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import UTC, datetime
from typing import Literal, cast

from pydantic import BaseModel, Field

SafeActionName = Literal[
    "OPEN_TICKET",
    "REQUEST_MISSING_BANK_FILE",
    "ENQUEUE_IDEMPOTENT_VALIDATION",
]

SAFE_ACTIONS = frozenset(
    {
        "OPEN_TICKET",
        "REQUEST_MISSING_BANK_FILE",
        "ENQUEUE_IDEMPOTENT_VALIDATION",
    }
)

# Per-action payload schema: allowed keys and their kinds. Nothing here can
# change a reconciliation status or emit a money instruction.
PAYLOAD_FIELDS: dict[str, dict[str, str]] = {
    "OPEN_TICKET": {"title": "text", "note": "text", "priority": "priority"},
    "REQUEST_MISSING_BANK_FILE": {
        "account_ref": "text",
        "statement_date": "date",
        "note": "text",
    },
    "ENQUEUE_IDEMPOTENT_VALIDATION": {"reason": "text"},
}
_PRIORITIES = frozenset({"low", "normal", "high"})
MAX_TEXT = 500
MAX_PAYLOAD_BYTES = 2048
# Defense in depth: these keys are refused even if a future action schema tries
# to add them. They name money, identity, or status mutations.
FORBIDDEN_PAYLOAD_KEYS = frozenset(
    {
        "status",
        "new_status",
        "reconciliation_status",
        "status_override",
        "amount",
        "amount_paise",
        "settled_amount",
        "settled_amount_paise",
        "net",
        "net_paise",
        "gross",
        "gross_paise",
        "fee",
        "fee_paise",
        "fee_bps",
        "gst",
        "currency",
        "utr",
        "provider",
        "approved_by",
        "matched",
        "match",
        "match_method",
        "match_score",
        "link",
        "transition",
        "proposed_transition",
    }
)


class SafeAction(BaseModel):
    action_id: str
    run_id: str
    snapshot_id: str
    tx_id: str
    action: SafeActionName
    payload: dict[str, str] = Field(default_factory=dict)
    idempotency_key: str
    requested_by: str
    state: Literal["QUEUED"] = "QUEUED"
    created_at: str


def l2_enabled() -> bool:
    """Feature flag for L2 safe actions."""
    return os.environ.get("TX_AGENT_L2_ENABLED", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def normalize_action(action: str) -> SafeActionName:
    text = (action or "").strip().upper()
    if not text:
        raise ValueError("action is required")
    if text not in SAFE_ACTIONS:
        raise ValueError(f"unknown safe action: {action}")
    return cast(SafeActionName, text)


def _valid_date(value: str) -> bool:
    if len(value) != 10:
        return False
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        return False
    return True


def validate_payload(action: str, payload: dict | None) -> dict[str, str]:
    """Validate an action payload against the allow-list for that action."""
    name = normalize_action(action)
    if payload is None:
        return {}
    if not isinstance(payload, dict):
        raise ValueError("safe action payload must be a JSON object")
    forbidden = sorted(str(key) for key in payload if str(key).casefold() in FORBIDDEN_PAYLOAD_KEYS)
    if forbidden:
        raise ValueError(
            "safe action payload may not carry money/status fields: " + ", ".join(forbidden)
        )
    schema = PAYLOAD_FIELDS[name]
    clean: dict[str, str] = {}
    for raw_key, raw_value in payload.items():
        key = str(raw_key).strip()
        if key not in schema:
            raise ValueError(f"safe action {name} does not allow payload field: {raw_key!r}")
        if raw_value is None:
            continue
        if not isinstance(raw_value, str):
            raise ValueError(f"safe action payload field {key} must be a string")
        value = raw_value.strip()
        if not value:
            continue
        if len(value) > MAX_TEXT:
            raise ValueError(f"safe action payload field {key} exceeds {MAX_TEXT} characters")
        kind = schema[key]
        if kind == "priority":
            value = value.casefold()
            if value not in _PRIORITIES:
                raise ValueError("safe action priority must be low, normal or high")
        elif kind == "date" and not _valid_date(value):
            raise ValueError("safe action statement_date must be YYYY-MM-DD")
        clean[key] = value
    encoded = json.dumps(clean, sort_keys=True, ensure_ascii=False)
    if len(encoded.encode("utf-8")) > MAX_PAYLOAD_BYTES:
        raise ValueError("safe action payload is too large")
    return clean


def idempotency_key(
    *,
    run_id: str,
    tx_id: str,
    action: str,
    payload: dict[str, str],
) -> str:
    canonical = json.dumps(
        {
            "run_id": run_id,
            "tx_id": tx_id,
            "action": normalize_action(action),
            "payload": payload,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
