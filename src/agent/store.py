"""Append-only local store for agent runs and dossiers.

SQLite is the local/dev store; the same records map to the Iceberg agent
tables described in docs/AI_AGENT_PLAN.md. Triggers reject UPDATE and DELETE so
a stored dossier cannot be silently rewritten; stale snapshots remain visible.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from src.agent.models import AgentDossier, CaseInvestigation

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
CREATE TRIGGER IF NOT EXISTS agent_runs_no_update
BEFORE UPDATE ON agent_runs BEGIN SELECT RAISE(ABORT, 'agent_runs is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_runs_no_delete
BEFORE DELETE ON agent_runs BEGIN SELECT RAISE(ABORT, 'agent_runs is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_dossiers_no_update
BEFORE UPDATE ON agent_dossiers BEGIN SELECT RAISE(ABORT, 'agent_dossiers is append-only'); END;
CREATE TRIGGER IF NOT EXISTS agent_dossiers_no_delete
BEFORE DELETE ON agent_dossiers BEGIN SELECT RAISE(ABORT, 'agent_dossiers is append-only'); END;
"""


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


class AgentStore:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript(_SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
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
        started = started_at or datetime.now(UTC).isoformat(timespec="seconds")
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
