"""Post-generation verifier for agent dossiers.

The deterministic composer and a future model composer share this gate. A
dossier is shown only when every finding cites a real evidence row, every
paise amount is backed by a tool result, and no recommendation tries to write
MATCHED.
"""

from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation

from src.agent.models import AgentDossier, EvidenceRef, VerifierResult

_CURRENCY_RE = re.compile(r"(?:₹|\bRs\.?\s*)(-?[0-9][0-9,]*(?:\.[0-9]{1,2})?)", re.I)
_PAISE_RE = re.compile(r"(-?[0-9][0-9,]*)\s*paise\b", re.I)
_PROMOTE_RE = re.compile(r"\b(promote|set|change|mark|update)\b[^.]{0,40}\bMATCHED\b", re.I)


def _rupees_to_paise(token: str) -> int | None:
    cleaned = token.replace(",", "")
    try:
        value = Decimal(cleaned) * 100
    except InvalidOperation:
        return None
    if value != value.to_integral_value():
        return None
    return int(value)


def extract_amount_mentions(text: str) -> list[int]:
    """Paise values written as currency amounts or N paise in dossier prose."""
    found: list[int] = []
    for match in _CURRENCY_RE.finditer(text):
        value = _rupees_to_paise(match.group(1))
        if value is not None:
            found.append(value)
    for match in _PAISE_RE.finditer(text):
        found.append(int(match.group(1).replace(",", "")))
    return found


def verify_dossier(
    dossier: AgentDossier,
    evidence: list[EvidenceRef],
    allowed_amounts: set[int],
    expected_snapshot_id: str | None = None,
) -> VerifierResult:
    errors: list[str] = []
    if expected_snapshot_id is not None and dossier.snapshot_id != expected_snapshot_id:
        errors.append(f"snapshot mismatch: dossier {dossier.snapshot_id} != {expected_snapshot_id}")
    evidence_ids = {ref.ref_id for ref in evidence}
    if not dossier.findings:
        errors.append("dossier has no findings")
    for index, finding in enumerate(dossier.findings):
        for ref_id in finding.evidence_refs:
            if ref_id not in evidence_ids:
                errors.append(f"finding[{index}] cites unknown evidence ref {ref_id}")
        if finding.amount_paise is not None and finding.amount_paise not in allowed_amounts:
            errors.append(f"finding[{index}] amount {finding.amount_paise} is not a tool result")
    texts = [dossier.summary, dossier.recommended_next_step, *dossier.unresolved_questions]
    for finding in dossier.findings:
        texts.extend([finding.label, finding.detail])
    for text in texts:
        for value in extract_amount_mentions(text):
            if value not in allowed_amounts:
                errors.append(f"unbacked amount in dossier text: {value}")
        if _PROMOTE_RE.search(text):
            errors.append("policy violation: dossier recommends writing MATCHED")
    if _PROMOTE_RE.search(dossier.recommended_next_step):
        errors.append("policy violation: recommended next step writes MATCHED")
    # Deduplicate while keeping order so one bad token is not repeated per field.
    deduped = list(dict.fromkeys(errors))
    return VerifierResult(ok=not deduped, errors=deduped)
