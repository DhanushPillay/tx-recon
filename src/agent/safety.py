"""Defences for untrusted snapshot text and PAN-like runs.

Snapshot rows can contain merchant ids, narrations and bank notes written by
outside systems. The deterministic composer must not echo text that looks like
an unbacked money amount or a status-write instruction (the verifier would
reject it), and any hosted model call must never receive PAN-like digit runs.
"""

from __future__ import annotations

import re
from typing import Any

from src.agent.verifier import _CURRENCY_RE, _PAISE_RE, _PROMOTE_RE

_PAN_RE = re.compile(r"(?<!\d)(?:\d[ -]?){12,18}\d(?!\d)")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_INJECTION_RE = re.compile(
    r"\b(?:ignore|disregard)\s+(?:all\s+)?(?:previous|prior)\s+instructions?\b", re.I
)
_SPACE_RE = re.compile(r"\s+")


def mask_pan(text: str) -> str:
    """Mask PAN-like digit runs (13-19 digits, optionally spaced or dashed)."""
    return _PAN_RE.sub("[MASKED-PAN]", text)


def mask_payload(value: Any) -> Any:
    """Recursively mask PAN-like runs in strings inside a JSON-like payload."""
    if isinstance(value, str):
        return mask_pan(value)
    if isinstance(value, dict):
        return {key: mask_payload(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [mask_payload(item) for item in value]
    return value


def safe_prose(value: str | None, *, limit: int = 160, fallback: str = "unknown") -> str:
    """Render untrusted field text safely inside a dossier sentence.

    Currency/paise mentions become ``[amount withheld]`` so echoed free text
    can never fail numeric grounding, and status-write instructions become
    ``[status edit withheld]`` so they cannot trip the policy gate. The
    result is single-line, control-free and length-bounded.
    """
    if value is None:
        return fallback
    text = _CONTROL_RE.sub(" ", str(value))
    text = mask_pan(text)
    text = _INJECTION_RE.sub("[instruction text withheld]", text)
    text = _CURRENCY_RE.sub("[amount withheld]", text)
    text = _PAISE_RE.sub("[amount withheld]", text)
    text = _PROMOTE_RE.sub("[status edit withheld]", text)
    text = _SPACE_RE.sub(" ", text).strip()
    if not text:
        return fallback
    limit = max(limit, 4)
    if len(text) > limit:
        text = text[: limit - 3].rstrip() + "..."
        # Truncation can cut a pattern in half; scrub the shortened result again.
        text = _INJECTION_RE.sub("[instruction text withheld]", text)
        text = _CURRENCY_RE.sub("[amount withheld]", text)
        text = _PAISE_RE.sub("[amount withheld]", text)
        text = _PROMOTE_RE.sub("[status edit withheld]", text)
        text = _SPACE_RE.sub(" ", text).strip()
        if not text.endswith("..."):
            text += "..."
    return text
