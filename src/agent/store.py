"""Append-only local store for agent runs, dossiers, proposals and feedback.

SQLite is the local/dev store; the same records map to the Iceberg agent
tables described in docs/AI_AGENT_PLAN.md. Runs, dossiers and feedback reject
UPDATE and DELETE. Proposals keep their agent-authored payload immutable while
allowing only the human maker-checker state machine to advance.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from src.agent.models import AgentDossier, CaseInvestigation
from src.agent.proposals import (
    OPEN_PROPOSAL_STATES,
    PROPOSAL_STATES,
    Proposal,
    validate_transition,
)
from src.agent.safe_actions import (
    SafeAction,
    idempotency_key,
    normalize_action,
    validate_payload,
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_runs (
    run_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    batch_date TEXT,
    kind TEXT NOT NULL,
    composer TEXT NOT NULL,
    model_id TEXT,
    prompt_version TEXT,
    tool_trace TEXT NOT NULL,
    output_hash TEXT NOT NULL,
    verifier_ok INTEGER NOT NULL,
    verifier_errors TEXT NOT NULL,
    tokens INTEGER,
    latency_ms INTEGER NOT NULL,
    case_count INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS agent_dossiers (
    run_id TEXT NOT NULL REFERENCES agent_runs(run_id),
    snapshot_id TEXT NOT NULL,
    txn_id TEXT NOT NULL,
    status_at_snapshot TEXT NOT NULL,
    confidence TEXT NOT NULL,
    composer TEXT NOT NULL,
    dossier_json TEXT NOT NULL,
    verification_ok INTEGER NOT NULL,
    verification_errors TEXT NOT NULL,
    PRIMARY KEY (run_id, txn_id)
);
CREATE TABLE IF NOT EXISTS agent_proposals (
    proposal_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES agent_runs(run_id),
    snapshot_id TEXT NOT NULL,
    tx_id TEXT NOT NULL,
    settlement_row_id TEXT,
    proposed_transition TEXT NOT NULL,
    reason TEXT NOT NULL,
    evidence_refs TEXT NOT NULL,
    created_by TEXT NOT NULL CHECK (created_by = 'agent'),
    state TEXT NOT NULL CHECK (state IN ('DRAFTED', 'ADOPTED', 'APPROVED', 'REJECTED', 'STALE')),
    confidence TEXT,
    composer TEXT NOT NULL,
    created_at TEXT NOT NULL,
    human_maker TEXT,
    human_checker TEXT,
    decided_at TEXT,
    CHECK (state IN ('DRAFTED', 'STALE') OR human_maker IS NOT NULL),
    CHECK (state != 'APPROVED' OR human_checker IS NOT NULL)
);
CREATE TABLE IF NOT EXISTS agent_feedback (
    feedback_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES agent_runs(run_id),
    user_id TEXT NOT NULL,
    verdict TEXT NOT NULL,
    edited_fields TEXT NOT NULL,
    reason TEXT,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS agent_safe_actions (
    action_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES agent_runs(run_id),
    snapshot_id TEXT NOT NULL,
    tx_id TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN (
        'OPEN_TICKET', 'REQUEST_MISSING_BANK_FILE', 'ENQUEUE_IDEMPOTENT_VALIDATION'
    )),
    payload TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    requested_by TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state = 'QUEUED'),
    created_at TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS agent_runs_no_update
BEFORE UPDATE ON agent_runs BEGIN SELECT RAISE(ABORT, 'agent_runs is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_runs_no_delete
BEFORE DELETE ON agent_runs BEGIN SELECT RAISE(ABORT, 'agent_runs is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_dossiers_no_update
BEFORE UPDATE ON agent_dossiers BEGIN SELECT RAISE(ABORT, 'agent_dossiers is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_dossiers_no_delete
BEFORE DELETE ON agent_dossiers BEGIN SELECT RAISE(ABORT, 'agent_dossiers is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_proposals_no_delete
BEFORE DELETE ON agent_proposals BEGIN SELECT RAISE(ABORT, 'agent_proposals is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_proposals_guard
BEFORE UPDATE ON agent_proposals
BEGIN
    SELECT CASE
        WHEN NEW.proposal_id IS NOT OLD.proposal_id
          OR NEW.run_id IS NOT OLD.run_id
          OR NEW.snapshot_id IS NOT OLD.snapshot_id
          OR NEW.tx_id IS NOT OLD.tx_id
          OR NEW.settlement_row_id IS NOT OLD.settlement_row_id
          OR NEW.proposed_transition IS NOT OLD.proposed_transition
          OR NEW.reason IS NOT OLD.reason
          OR NEW.evidence_refs IS NOT OLD.evidence_refs
          OR NEW.created_by IS NOT OLD.created_by
          OR NEW.created_at IS NOT OLD.created_at
            THEN RAISE(ABORT, 'agent_proposals payload is immutable')
        WHEN OLD.state NOT IN ('DRAFTED', 'ADOPTED')
            THEN RAISE(ABORT, 'agent_proposals state is final')
        WHEN OLD.state = 'DRAFTED' AND NEW.state NOT IN ('ADOPTED', 'REJECTED', 'STALE')
            THEN RAISE(ABORT, 'agent_proposals invalid transition')
        WHEN OLD.state = 'ADOPTED' AND NEW.state NOT IN ('APPROVED', 'REJECTED', 'STALE')
            THEN RAISE(ABORT, 'agent_proposals invalid transition')
        WHEN OLD.human_maker IS NOT NULL AND NEW.human_maker IS NOT OLD.human_maker
            THEN RAISE(ABORT, 'agent_proposals human_maker is immutable')
        WHEN OLD.human_checker IS NOT NULL AND NEW.human_checker IS NOT OLD.human_checker
            THEN RAISE(ABORT, 'agent_proposals human_checker is immutable')
    END;
END;
CREATE TRIGGER IF NOT EXISTS agent_feedback_no_update
BEFORE UPDATE ON agent_feedback BEGIN SELECT RAISE(ABORT, 'agent_feedback is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_feedback_no_delete
BEFORE DELETE ON agent_feedback BEGIN SELECT RAISE(ABORT, 'agent_feedback is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_safe_actions_no_update
BEFORE UPDATE ON agent_safe_actions BEGIN SELECT RAISE(ABORT, 'agent_safe_actions is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_safe_actions_no_delete
BEFORE DELETE ON agent_safe_actions BEGIN SELECT RAISE(ABORT, 'agent_safe_actions is append-only'); END;
"""

_AGENT_ACTORS = frozenset(
    {"agent", "system", "bot", "assistant", "auto", "promotion-matcher", "rule-engine"}
)


class StaleProposalError(ValueError):
    """A proposal was bound to a snapshot that is no longer active."""


@dataclass(frozen=True)
class RunRecord:
    run_id: str
    started_at: str
    snapshot_id: str
    batch_date: str | None
    kind: str
    composer: str
    model_id: str | None
    prompt_version: str | None
    tool_trace: list[str]
    output_hash: str
    verifier_ok: bool
    verifier_errors: list[str]
    tokens: int | None
    latency_ms: int
    case_count: int


@dataclass(frozen=True)
class FeedbackRecord:
    feedback_id: int
    run_id: str
    user_id: str
    verdict: str
    edited_fields: list[str] = field(default_factory=list)
    reason: str | None = None
    created_at: str = ""


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _require_human(name: str, role: str) -> str:
    text = (name or "").strip()
    if not text:
        raise ValueError(f"{role} is required (named human)")
    if len(text) < 2 or text.casefold() in _AGENT_ACTORS or text.casefold().startswith("agent:"):
        raise ValueError(f"{role} must be a named human, not {text!r}")
    return text


class AgentStore:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript(_SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    def record_run(
        self,
        investigations: Sequence[CaseInvestigation],
        *,
        kind: str = "investigate",
        started_at: str | None = None,
        tokens: int | None = None,
        latency_ms: int = 0,
    ) -> RunRecord:
        """Append one run and all of its dossiers atomically.

        Callers must pass only verified investigations; the store refuses a
        batch containing an unverified dossier rather than persisting it.
        """
        if not investigations:
            raise ValueError("cannot record an empty run")
        failed = [row.dossier.txn_id for row in investigations if not row.verification.ok]
        if failed:
            raise ValueError(f"refusing to persist unverified dossier: {', '.join(failed)}")
        snapshot_ids = {row.snapshot.snapshot_id for row in investigations}
        if len(snapshot_ids) != 1:
            raise ValueError("a run must contain investigations from one snapshot")

        first = investigations[0].snapshot
        composers = {row.dossier.composer for row in investigations}
        composer = next(iter(composers)) if len(composers) == 1 else "mixed"
        model_ids = {row.dossier.model_id for row in investigations}
        model_id = next(iter(model_ids)) if len(model_ids) == 1 else None
        prompt_versions = {row.dossier.prompt_version for row in investigations}
        prompt_version = next(iter(prompt_versions)) if len(prompt_versions) == 1 else None
        trace: list[str] = []
        for row in investigations:
            trace.extend(row.tool_trace)
        hash_payload = json.dumps(
            [row.model_dump(mode="json") for row in investigations],
            sort_keys=True,
            separators=(",", ":"),
        )
        run_id = uuid.uuid4().hex
        started = started_at or _now()
        record = RunRecord(
            run_id=run_id,
            started_at=started,
            snapshot_id=first.snapshot_id,
            batch_date=first.batch_date,
            kind=kind,
            composer=composer,
            model_id=model_id,
            prompt_version=prompt_version,
            tool_trace=trace,
            output_hash=hashlib.sha256(hash_payload.encode("utf-8")).hexdigest(),
            verifier_ok=True,
            verifier_errors=[],
            tokens=tokens,
            latency_ms=latency_ms,
            case_count=len(investigations),
        )
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO agent_runs (
                    run_id, started_at, snapshot_id, batch_date, kind, composer, model_id,
                    prompt_version, tool_trace, output_hash, verifier_ok, verifier_errors,
                    tokens, latency_ms, case_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.run_id,
                    record.started_at,
                    record.snapshot_id,
                    record.batch_date,
                    record.kind,
                    record.composer,
                    record.model_id,
                    record.prompt_version,
                    json.dumps(record.tool_trace, ensure_ascii=False),
                    record.output_hash,
                    1,
                    "[]",
                    record.tokens,
                    record.latency_ms,
                    record.case_count,
                ),
            )
            conn.executemany(
                """
                INSERT INTO agent_dossiers (
                    run_id, snapshot_id, txn_id, status_at_snapshot, confidence, composer,
                    dossier_json, verification_ok, verification_errors
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        run_id,
                        row.dossier.snapshot_id,
                        row.dossier.txn_id,
                        row.dossier.status_at_snapshot,
                        row.dossier.confidence,
                        row.dossier.composer,
                        row.dossier.model_dump_json(),
                        int(row.verification.ok),
                        json.dumps(row.verification.errors, ensure_ascii=False),
                    )
                    for row in investigations
                ],
            )
        return record

    @staticmethod
    def _run_from_row(row: sqlite3.Row) -> RunRecord:
        return RunRecord(
            run_id=row["run_id"],
            started_at=row["started_at"],
            snapshot_id=row["snapshot_id"],
            batch_date=row["batch_date"],
            kind=row["kind"],
            composer=row["composer"],
            model_id=row["model_id"],
            prompt_version=row["prompt_version"],
            tool_trace=json.loads(row["tool_trace"]),
            output_hash=row["output_hash"],
            verifier_ok=bool(row["verifier_ok"]),
            verifier_errors=json.loads(row["verifier_errors"]),
            tokens=row["tokens"],
            latency_ms=row["latency_ms"],
            case_count=row["case_count"],
        )

    def list_runs(self, limit: int = 20) -> list[RunRecord]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM agent_runs ORDER BY started_at DESC, rowid DESC LIMIT ?",
                (max(limit, 1),),
            ).fetchall()
        return [self._run_from_row(row) for row in rows]

    def get_run(self, run_id: str) -> RunRecord | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM agent_runs WHERE run_id = ?", (run_id,)).fetchone()
        return self._run_from_row(row) if row is not None else None

    def get_dossiers(self, run_id: str) -> list[AgentDossier]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT dossier_json FROM agent_dossiers WHERE run_id = ? ORDER BY txn_id",
                (run_id,),
            ).fetchall()
        return [AgentDossier.model_validate_json(row["dossier_json"]) for row in rows]

    # -- proposals ---------------------------------------------------------

    def add_proposals(self, proposals: Sequence[Proposal]) -> list[Proposal]:
        if not proposals:
            raise ValueError("cannot record an empty proposal batch")
        for proposal in proposals:
            if proposal.created_by != "agent":
                raise ValueError("only the agent may create a proposal")
            if proposal.state != "DRAFTED":
                raise ValueError("new proposals must start in DRAFTED")
            validate_transition(proposal.proposed_transition)
            if not proposal.evidence_refs:
                raise ValueError("a proposal must cite at least one evidence ref")
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO agent_proposals (
                    proposal_id, run_id, snapshot_id, tx_id, settlement_row_id,
                    proposed_transition, reason, evidence_refs, created_by, state,
                    confidence, composer, created_at, human_maker, human_checker,
                    decided_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        item.proposal_id,
                        item.run_id,
                        item.snapshot_id,
                        item.tx_id,
                        item.settlement_row_id,
                        item.proposed_transition,
                        item.reason,
                        json.dumps(item.evidence_refs, ensure_ascii=False),
                        item.created_by,
                        item.state,
                        item.confidence,
                        item.composer,
                        item.created_at,
                        item.human_maker,
                        item.human_checker,
                        item.decided_at,
                    )
                    for item in proposals
                ],
            )
        return list(proposals)

    @staticmethod
    def _proposal_from_row(row: sqlite3.Row) -> Proposal:
        return Proposal(
            proposal_id=row["proposal_id"],
            run_id=row["run_id"],
            snapshot_id=row["snapshot_id"],
            tx_id=row["tx_id"],
            settlement_row_id=row["settlement_row_id"],
            proposed_transition=row["proposed_transition"],
            reason=row["reason"],
            evidence_refs=json.loads(row["evidence_refs"]),
            created_by=row["created_by"],
            state=row["state"],
            confidence=row["confidence"],
            composer=row["composer"],
            created_at=row["created_at"],
            human_maker=row["human_maker"],
            human_checker=row["human_checker"],
            decided_at=row["decided_at"],
        )

    def get_proposal(self, proposal_id: str) -> Proposal | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM agent_proposals WHERE proposal_id = ?", (proposal_id,)
            ).fetchone()
        return self._proposal_from_row(row) if row is not None else None

    def list_proposals(
        self,
        *,
        state: str | None = None,
        run_id: str | None = None,
        limit: int = 100,
    ) -> list[Proposal]:
        if state is not None and state not in PROPOSAL_STATES:
            raise ValueError(f"unknown proposal state: {state}")
        params: list[object] = []
        if state is not None and run_id is not None:
            query = (
                "SELECT * FROM agent_proposals WHERE state = ? AND run_id = ? "
                "ORDER BY created_at DESC, rowid DESC LIMIT ?"
            )
            params.extend([state, run_id])
        elif state is not None:
            query = (
                "SELECT * FROM agent_proposals WHERE state = ? "
                "ORDER BY created_at DESC, rowid DESC LIMIT ?"
            )
            params.append(state)
        elif run_id is not None:
            query = (
                "SELECT * FROM agent_proposals WHERE run_id = ? "
                "ORDER BY created_at DESC, rowid DESC LIMIT ?"
            )
            params.append(run_id)
        else:
            query = "SELECT * FROM agent_proposals ORDER BY created_at DESC, rowid DESC LIMIT ?"
        params.append(max(limit, 1))
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [self._proposal_from_row(row) for row in rows]

    def expire_stale(self, active_snapshot_id: str, *, now: str | None = None) -> int:
        """Mark open proposals bound to any snapshot other than the active one stale."""
        timestamp = now or _now()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE agent_proposals
                   SET state = 'STALE', decided_at = ?
                 WHERE state IN ('DRAFTED', 'ADOPTED') AND snapshot_id != ?
                """,
                (timestamp, active_snapshot_id),
            )
            return cursor.rowcount

    def adopt_proposal(
        self,
        proposal_id: str,
        maker: str,
        *,
        active_snapshot_id: str,
        now: str | None = None,
    ) -> Proposal:
        human = _require_human(maker, "maker")
        timestamp = now or _now()
        self.expire_stale(active_snapshot_id, now=timestamp)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM agent_proposals WHERE proposal_id = ?", (proposal_id,)
            ).fetchone()
            if row is None:
                raise ValueError(f"unknown proposal: {proposal_id}")
            proposal = self._proposal_from_row(row)
            if proposal.snapshot_id != active_snapshot_id:
                raise StaleProposalError(
                    f"proposal {proposal_id} is stale: snapshot {proposal.snapshot_id} "
                    f"!= active {active_snapshot_id}"
                )
            if proposal.state != "DRAFTED":
                raise ValueError(
                    f"proposal {proposal_id} is {proposal.state}; only DRAFTED can be adopted"
                )
            conn.execute(
                """
                UPDATE agent_proposals
                   SET state = 'ADOPTED', human_maker = ?, decided_at = ?
                 WHERE proposal_id = ?
                """,
                (human, timestamp, proposal_id),
            )
        updated = self.get_proposal(proposal_id)
        assert updated is not None
        return updated

    def approve_proposal(
        self,
        proposal_id: str,
        checker: str,
        *,
        active_snapshot_id: str,
        now: str | None = None,
    ) -> Proposal:
        human = _require_human(checker, "checker")
        timestamp = now or _now()
        self.expire_stale(active_snapshot_id, now=timestamp)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM agent_proposals WHERE proposal_id = ?", (proposal_id,)
            ).fetchone()
            if row is None:
                raise ValueError(f"unknown proposal: {proposal_id}")
            proposal = self._proposal_from_row(row)
            if proposal.snapshot_id != active_snapshot_id:
                raise StaleProposalError(
                    f"proposal {proposal_id} is stale: snapshot {proposal.snapshot_id} "
                    f"!= active {active_snapshot_id}"
                )
            if proposal.state != "ADOPTED":
                raise ValueError(
                    f"proposal {proposal_id} is {proposal.state}; only ADOPTED can be approved"
                )
            if not proposal.human_maker or human.casefold() == proposal.human_maker.casefold():
                raise ValueError("checker must be a different named human from the maker")
            conn.execute(
                """
                UPDATE agent_proposals
                   SET state = 'APPROVED', human_checker = ?, decided_at = ?
                 WHERE proposal_id = ?
                """,
                (human, timestamp, proposal_id),
            )
        updated = self.get_proposal(proposal_id)
        assert updated is not None
        return updated

    def reject_proposal(
        self,
        proposal_id: str,
        reviewer: str,
        *,
        active_snapshot_id: str | None = None,
        now: str | None = None,
    ) -> Proposal:
        human = _require_human(reviewer, "reviewer")
        timestamp = now or _now()
        if active_snapshot_id is not None:
            self.expire_stale(active_snapshot_id, now=timestamp)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM agent_proposals WHERE proposal_id = ?", (proposal_id,)
            ).fetchone()
            if row is None:
                raise ValueError(f"unknown proposal: {proposal_id}")
            proposal = self._proposal_from_row(row)
            if active_snapshot_id is not None and proposal.snapshot_id != active_snapshot_id:
                raise StaleProposalError(
                    f"proposal {proposal_id} is stale: snapshot {proposal.snapshot_id} "
                    f"!= active {active_snapshot_id}"
                )
            if proposal.state not in OPEN_PROPOSAL_STATES:
                raise ValueError(f"proposal {proposal_id} is {proposal.state}; cannot reject")
            maker = proposal.human_maker if proposal.human_maker is not None else human
            checker = proposal.human_checker
            if proposal.state == "ADOPTED":
                checker = human
            conn.execute(
                """
                UPDATE agent_proposals
                   SET state = 'REJECTED', human_maker = ?, human_checker = ?, decided_at = ?
                 WHERE proposal_id = ?
                """,
                (maker, checker, timestamp, proposal_id),
            )
        updated = self.get_proposal(proposal_id)
        assert updated is not None
        return updated

    # -- feedback ----------------------------------------------------------

    def record_feedback(
        self,
        run_id: str,
        user_id: str,
        verdict: str,
        *,
        edited_fields: Sequence[str] | None = None,
        reason: str | None = None,
        created_at: str | None = None,
    ) -> FeedbackRecord:
        human = _require_human(user_id, "user_id")
        verdict_text = (verdict or "").strip()
        if not verdict_text:
            raise ValueError("feedback verdict is required")
        if self.get_run(run_id) is None:
            raise ValueError(f"unknown run: {run_id}")
        fields = [str(item) for item in (edited_fields or [])]
        note = reason.strip() if reason and reason.strip() else None
        timestamp = created_at or _now()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                INSERT INTO agent_feedback (
                    run_id, user_id, verdict, edited_fields, reason, created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    human,
                    verdict_text,
                    json.dumps(fields, ensure_ascii=False),
                    note,
                    timestamp,
                ),
            )
            feedback_id = int(cursor.lastrowid or 0)
        return FeedbackRecord(
            feedback_id=feedback_id,
            run_id=run_id,
            user_id=human,
            verdict=verdict_text,
            edited_fields=fields,
            reason=note,
            created_at=timestamp,
        )

    def list_feedback(self, run_id: str | None = None) -> list[FeedbackRecord]:
        with self._connect() as conn:
            if run_id is None:
                rows = conn.execute("SELECT * FROM agent_feedback ORDER BY feedback_id").fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM agent_feedback WHERE run_id = ? ORDER BY feedback_id",
                    (run_id,),
                ).fetchall()
        return [
            FeedbackRecord(
                feedback_id=int(row["feedback_id"]),
                run_id=row["run_id"],
                user_id=row["user_id"],
                verdict=row["verdict"],
                edited_fields=json.loads(row["edited_fields"]),
                reason=row["reason"],
                created_at=row["created_at"],
            )
            for row in rows
        ]

    # -- L2 safe actions ---------------------------------------------------

    @staticmethod
    def _safe_action_from_row(row: sqlite3.Row) -> SafeAction:
        return SafeAction(
            action_id=row["action_id"],
            run_id=row["run_id"],
            snapshot_id=row["snapshot_id"],
            tx_id=row["tx_id"],
            action=row["action"],
            payload=json.loads(row["payload"]),
            idempotency_key=row["idempotency_key"],
            requested_by=row["requested_by"],
            state=row["state"],
            created_at=row["created_at"],
        )

    def request_safe_action(
        self,
        run_id: str,
        tx_id: str,
        action: str,
        *,
        requested_by: str,
        payload: dict | None = None,
        now: str | None = None,
    ) -> SafeAction:
        """Queue an allow-listed side-channel action for a stored dossier.

        Replaying the same request returns the first queued action. The action
        is a request record only: no money or reconciliation status is touched.
        """
        human = _require_human(requested_by, "requested_by")
        name = normalize_action(action)
        clean = validate_payload(name, payload)
        tx = (tx_id or "").strip()
        if not tx:
            raise ValueError("transaction id is required")
        run = self.get_run(run_id)
        if run is None:
            raise ValueError(f"unknown run: {run_id}")
        with self._connect() as conn:
            dossier = conn.execute(
                "SELECT 1 FROM agent_dossiers WHERE run_id = ? AND txn_id = ?",
                (run_id, tx),
            ).fetchone()
            if dossier is None:
                raise ValueError(f"transaction {tx} is not in run {run_id}")
            key = idempotency_key(
                run_id=run_id,
                tx_id=tx,
                action=name,
                payload=clean,
            )
            existing = conn.execute(
                "SELECT * FROM agent_safe_actions WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
            if existing is not None:
                return self._safe_action_from_row(existing)
            action_id = uuid.uuid4().hex
            created_at = now or _now()
            try:
                conn.execute(
                    """
                    INSERT INTO agent_safe_actions (
                        action_id, run_id, snapshot_id, tx_id, action, payload,
                        idempotency_key, requested_by, state, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'QUEUED', ?)
                    """,
                    (
                        action_id,
                        run_id,
                        run.snapshot_id,
                        tx,
                        name,
                        json.dumps(clean, sort_keys=True, ensure_ascii=False),
                        key,
                        human,
                        created_at,
                    ),
                )
            except sqlite3.IntegrityError:
                existing = conn.execute(
                    "SELECT * FROM agent_safe_actions WHERE idempotency_key = ?",
                    (key,),
                ).fetchone()
                if existing is None:
                    raise
                return self._safe_action_from_row(existing)
        return SafeAction(
            action_id=action_id,
            run_id=run_id,
            snapshot_id=run.snapshot_id,
            tx_id=tx,
            action=name,
            payload=clean,
            idempotency_key=key,
            requested_by=human,
            state="QUEUED",
            created_at=created_at,
        )

    def list_safe_actions(
        self,
        *,
        run_id: str | None = None,
        tx_id: str | None = None,
        limit: int = 100,
    ) -> list[SafeAction]:
        params: list[object] = []
        if run_id is not None and tx_id is not None:
            query = (
                "SELECT * FROM agent_safe_actions WHERE run_id = ? AND tx_id = ? "
                "ORDER BY created_at DESC, rowid DESC LIMIT ?"
            )
            params.extend([run_id, tx_id])
        elif run_id is not None:
            query = (
                "SELECT * FROM agent_safe_actions WHERE run_id = ? "
                "ORDER BY created_at DESC, rowid DESC LIMIT ?"
            )
            params.append(run_id)
        elif tx_id is not None:
            query = (
                "SELECT * FROM agent_safe_actions WHERE tx_id = ? "
                "ORDER BY created_at DESC, rowid DESC LIMIT ?"
            )
            params.append(tx_id)
        else:
            query = "SELECT * FROM agent_safe_actions ORDER BY created_at DESC, rowid DESC LIMIT ?"
        params.append(max(limit, 1))
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [self._safe_action_from_row(row) for row in rows]
