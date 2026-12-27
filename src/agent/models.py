"""Pydantic contracts shared by the agent tools, verifier and workspace API."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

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

# Every status the published table can carry. Kept here so API filters reject
# typos instead of silently returning nothing.
KNOWN_STATUSES = frozenset(
    {
        MATCHED,
        EXCEPTION_FEE_MISMATCH,
        EXCEPTION_MISSING_WEBHOOK,
        EXCEPTION_DUPLICATE_SETTLEMENT,
        EXCEPTION_DUPLICATE_WEBHOOK,
        EXCEPTION_INVALID,
        EXCEPTION_LATE_UNRESOLVED,
        EXCEPTION_MISSING_BANK_STATEMENT,
        EXCEPTION_CURRENCY_MISMATCH,
        EXCEPTION_REVERSAL,
        PENDING_RECONCILIATION,
    }
)

LegKind = Literal["WEBHOOK", "SETTLEMENT", "BANK"]
EvidenceSource = Literal["PUBLISHED_SNAPSHOT", "WEBHOOK", "SETTLEMENT", "BANK", "FEE_ENGINE"]
Confidence = Literal["high", "medium", "low"]


class SnapshotMeta(BaseModel):
    snapshot_id: str
    batch_date: str | None
    source: str
    case_count: int


class LegRow(BaseModel):
    row_id: str
    leg: LegKind
    amount_paise: int | None = None
    date: str | None = None
    instrument_type: str | None = None
    merchant_id: str | None = None
    currency: str | None = None
    reference: str | None = None
    note: str | None = None


class CaseRecord(BaseModel):
    txn_id: str
    status: str
    webhook: LegRow | None = None
    settlements: list[LegRow] = Field(default_factory=list)
    bank_rows: list[LegRow] = Field(default_factory=list)


class FoldedSettlement(BaseModel):
    total_paise: int
    row_count: int
    distinct_count: int
    collapsed_count: int
    partial: bool
    effective_date: str | None
    bank_ref_ids: list[str]
    instrument_type: str | None
    merchant_id: str | None
    currency: str | None


class FeeQuote(BaseModel):
    gross_paise: int
    rate_bps: int
    fee_before_gst_paise: int
    gst_paise: int
    fee_paise: int
    net_paise: int
    tolerance_paise: int
    rate_version: str
    instrument_type: str
    merchant_id: str | None
    date_used: str | None
    date_source: Literal["settlement", "webhook", "none"]
    instrument_known: bool
    date_in_rate_history: bool


class EvidenceRef(BaseModel):
    ref_id: str
    source: EvidenceSource
    label: str
    detail: str
    amount_paise: int | None = None


class Finding(BaseModel):
    label: str
    detail: str
    evidence_refs: list[str] = Field(min_length=1)
    amount_paise: int | None = None


class AgentDossier(BaseModel):
    snapshot_id: str
    txn_id: str
    status_at_snapshot: str
    root_cause: str
    summary: str
    findings: list[Finding]
    recommended_next_step: str
    unresolved_questions: list[str] = Field(default_factory=list)
    confidence: Confidence
    composer: str = "deterministic"
    model_id: str | None = None
    prompt_version: str | None = None


class VerifierResult(BaseModel):
    ok: bool
    errors: list[str] = Field(default_factory=list)


class CaseSummary(BaseModel):
    txn_id: str
    status: str
    amount_paise: int | None
    settled_paise: int | None
    variance_paise: int | None
    merchant_id: str | None
    instrument_type: str | None
    currency: str | None
    transacted_at: str | None


class CaseInvestigation(BaseModel):
    snapshot: SnapshotMeta
    summary: CaseSummary
    case: CaseRecord
    folded_settlement: FoldedSettlement | None
    fee_quote: FeeQuote | None
    variance_paise: int | None
    within_tolerance: bool | None
    evidence: list[EvidenceRef]
    dossier: AgentDossier
    verification: VerifierResult
    tool_trace: list[str]


class WorkspaceSummary(BaseModel):
    snapshot: SnapshotMeta
    status_counts: dict[str, int]
    total: int
    matched: int
    open_count: int


class CaseListResponse(BaseModel):
    snapshot: SnapshotMeta
    filter: str
    count: int
    cases: list[CaseSummary]
