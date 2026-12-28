from __future__ import annotations

import sqlite3

import pytest

from src.agent.investigator import investigate_case
from src.agent.models import VerifierResult
from src.agent.store import AgentStore


def _investigation(fixture_tools, txn_id: str = "a_cc"):
    return investigate_case(fixture_tools, txn_id)


def test_record_run_persists_and_round_trips(fixture_tools, tmp_path):
    store = AgentStore(tmp_path / "nested" / "runs.sqlite")
    first = _investigation(fixture_tools, "a_cc")
    second = _investigation(fixture_tools, "f_cc")
    record = store.record_run(
        [first, second],
        kind="batch-open",
        started_at="2025-01-01T00:00:00+00:00",
        tokens=12,
        latency_ms=34,
    )
    assert len(record.run_id) == 32
    assert record.started_at == "2025-01-01T00:00:00+00:00"
    assert record.snapshot_id == first.snapshot.snapshot_id
    assert record.batch_date == "2025-06-10"
    assert record.kind == "batch-open"
    assert record.composer == "deterministic"
    assert record.model_id is None and record.prompt_version is None
    assert record.verifier_ok is True and record.verifier_errors == []
    assert record.tokens == 12 and record.latency_ms == 34 and record.case_count == 2
    assert len(record.output_hash) == 64
    assert record.tool_trace[:2] == first.tool_trace[:2]

    reopened = AgentStore(tmp_path / "nested" / "runs.sqlite")
    assert reopened.get_run(record.run_id) == record
    assert reopened.get_run("missing") is None
    assert reopened.list_runs() == [record]
    dossiers = reopened.get_dossiers(record.run_id)
    assert [row.txn_id for row in dossiers] == ["a_cc", "f_cc"]
    assert reopened.get_dossiers("missing") == []


def test_record_run_composer_metadata_and_hash(fixture_tools, tmp_path):
    store = AgentStore(tmp_path / "runs.sqlite")
    base = _investigation(fixture_tools, "a_cc")
    llm = base.model_copy(
        update={
            "dossier": base.dossier.model_copy(
                update={"composer": "llm", "model_id": "m1", "prompt_version": "v1"}
            )
        }
    )
    llm2 = llm.model_copy(update={"dossier": llm.dossier.model_copy(update={"txn_id": "a_upi"})})
    record = store.record_run([llm, llm2])
    assert record.composer == "llm"
    assert record.model_id == "m1"
    assert record.prompt_version == "v1"
    assert record.kind == "investigate" and record.case_count == 2

    mixed = store.record_run([base, llm2])
    assert mixed.composer == "mixed"
    assert mixed.model_id is None and mixed.prompt_version is None
    assert mixed.output_hash != record.output_hash
    assert [row.run_id for row in store.list_runs(limit=1)] == [mixed.run_id]


def test_record_run_refuses_bad_batches(fixture_tools, tmp_path):
    store = AgentStore(tmp_path / "runs.sqlite")
    good = _investigation(fixture_tools, "a_cc")
    with pytest.raises(ValueError, match="empty run"):
        store.record_run([])

    unverified = good.model_copy(
        update={"verification": VerifierResult(ok=False, errors=["bad citation"])}
    )
    with pytest.raises(ValueError, match="unverified dossier: a_cc"):
        store.record_run([unverified])

    other_snapshot = good.model_copy(
        update={"snapshot": good.snapshot.model_copy(update={"snapshot_id": "snap_other"})}
    )
    with pytest.raises(ValueError, match="one snapshot"):
        store.record_run([good, other_snapshot])
    assert store.list_runs() == []


def test_store_is_append_only_and_persistent(fixture_tools, tmp_path):
    path = tmp_path / "runs.sqlite"
    store = AgentStore(path)
    record = store.record_run([_investigation(fixture_tools, "a_cc")])
    with sqlite3.connect(path) as conn:
        for statement in (
            "UPDATE agent_runs SET kind = 'tampered'",
            "DELETE FROM agent_runs",
            "UPDATE agent_dossiers SET confidence = 'low'",
            "DELETE FROM agent_dossiers",
        ):
            with pytest.raises(sqlite3.DatabaseError, match="append-only"):
                conn.execute(statement)
    assert AgentStore(path).get_run(record.run_id) == record
