from __future__ import annotations

import sqlite3

import pytest

import src.agent.safe_actions as safe_actions
from src.agent.investigator import investigate_case
from src.agent.safe_actions import (
    idempotency_key,
    l2_enabled,
    normalize_action,
    validate_payload,
)
from src.agent.store import AgentStore


def test_l2_enabled_flag(monkeypatch):
    monkeypatch.delenv("TX_AGENT_L2_ENABLED", raising=False)
    assert not l2_enabled()
    for value in ("1", "true", "Yes", " ON "):
        monkeypatch.setenv("TX_AGENT_L2_ENABLED", value)
        assert l2_enabled()
    monkeypatch.setenv("TX_AGENT_L2_ENABLED", "0")
    assert not l2_enabled()


def test_normalize_action_and_idempotency_key():
    assert normalize_action(" open_ticket ") == "OPEN_TICKET"
    with pytest.raises(ValueError, match="action is required"):
        normalize_action("  ")
    with pytest.raises(ValueError, match="unknown safe action"):
        normalize_action("SET_MATCHED")
    first = idempotency_key(
        run_id="r", tx_id="t", action="open_ticket", payload={"b": "2", "a": "1"}
    )
    second = idempotency_key(
        run_id="r", tx_id="t", action="OPEN_TICKET", payload={"a": "1", "b": "2"}
    )
    assert first == second
    assert first != idempotency_key(run_id="r", tx_id="t", action="OPEN_TICKET", payload={"a": "1"})


def test_validate_payload_clean_and_allowed_fields():
    assert validate_payload("OPEN_TICKET", None) == {}
    assert validate_payload(
        "open_ticket", {"title": "  Review  ", "note": "  ", "priority": "HIGH"}
    ) == {
        "title": "Review",
        "priority": "high",
    }
    assert validate_payload(
        "REQUEST_MISSING_BANK_FILE",
        {"account_ref": "acct-1", "statement_date": "2025-06-10", "note": "need pdf"},
    ) == {"account_ref": "acct-1", "statement_date": "2025-06-10", "note": "need pdf"}
    assert validate_payload("ENQUEUE_IDEMPOTENT_VALIDATION", {"reason": "rerun"}) == {
        "reason": "rerun"
    }


@pytest.mark.parametrize(
    ("action", "payload", "match"),
    [
        ("OPEN_TICKET", ["not", "a", "dict"], "JSON object"),
        ("OPEN_TICKET", {"status": "MATCHED"}, "may not carry money/status"),
        ("OPEN_TICKET", {"title": "x", "amount_paise": 5}, "may not carry money/status"),
        ("OPEN_TICKET", {"bogus": "x"}, "does not allow payload field"),
        ("OPEN_TICKET", {"title": 5}, "must be a string"),
        ("OPEN_TICKET", {"title": "x" * 501}, "exceeds 500"),
        ("OPEN_TICKET", {"priority": "urgent"}, "priority must be"),
        ("REQUEST_MISSING_BANK_FILE", {"statement_date": "2025/06/10"}, "YYYY-MM-DD"),
        ("REQUEST_MISSING_BANK_FILE", {"statement_date": "2025-13-40"}, "YYYY-MM-DD"),
        ("UNKNOWN", {}, "unknown safe action"),
    ],
)
def test_validate_payload_rejections(action, payload, match):
    with pytest.raises(ValueError, match=match):
        validate_payload(action, payload)


def test_validate_payload_size_limit(monkeypatch):
    monkeypatch.setattr(safe_actions, "MAX_TEXT", 2000)
    with pytest.raises(ValueError, match="too large"):
        validate_payload("OPEN_TICKET", {"title": "a" * 1500, "note": "b" * 1500})


def _store_with_run(tmp_path, fixture_tools):
    store = AgentStore(tmp_path / "agent.sqlite")
    investigation = investigate_case(fixture_tools, "d_upi_fee")
    record = store.record_run([investigation], kind="test")
    return store, record, investigation


def test_request_safe_action_persists_and_dedupes(tmp_path, fixture_tools):
    store, record, investigation = _store_with_run(tmp_path, fixture_tools)
    kwargs = {"requested_by": " Asha Rao ", "now": "2025-06-10T01:02:03+00:00"}
    first = store.request_safe_action(
        record.run_id, "d_upi_fee", "open_ticket", payload={"title": " Check fee "}, **kwargs
    )
    assert first.action == "OPEN_TICKET"
    assert first.state == "QUEUED"
    assert first.requested_by == "Asha Rao"
    assert first.payload == {"title": "Check fee"}
    assert first.snapshot_id == investigation.snapshot.snapshot_id
    assert first.created_at == "2025-06-10T01:02:03+00:00"
    replay = store.request_safe_action(
        record.run_id, "d_upi_fee", "OPEN_TICKET", payload={"title": "Check fee"}, **kwargs
    )
    assert replay.action_id == first.action_id
    assert replay.idempotency_key == first.idempotency_key

    bank = store.request_safe_action(
        record.run_id,
        "d_upi_fee",
        "REQUEST_MISSING_BANK_FILE",
        payload={"account_ref": "acct-1", "statement_date": "2025-06-10"},
        requested_by="Asha Rao",
    )
    validation = store.request_safe_action(
        record.run_id,
        "d_upi_fee",
        "ENQUEUE_IDEMPOTENT_VALIDATION",
        payload={"reason": "manual rerun"},
        requested_by="Asha Rao",
    )
    assert len({first.action_id, bank.action_id, validation.action_id}) == 3

    all_rows = store.list_safe_actions()
    assert len(all_rows) == 3
    assert len(store.list_safe_actions(run_id=record.run_id)) == 3
    assert len(store.list_safe_actions(run_id=record.run_id, tx_id="d_upi_fee")) == 3
    assert len(store.list_safe_actions(tx_id="d_upi_fee")) == 3
    assert len(store.list_safe_actions(run_id="missing")) == 0
    assert len(store.list_safe_actions(tx_id="missing")) == 0

    limited = store.list_safe_actions(limit=1)
    assert len(limited) == 1
    assert len(store.list_safe_actions(limit=0)) == 1


def test_request_safe_action_validation_and_guards(tmp_path, fixture_tools):
    store, record, _ = _store_with_run(tmp_path, fixture_tools)
    with pytest.raises(ValueError, match="named human"):
        store.request_safe_action(record.run_id, "d_upi_fee", "OPEN_TICKET", requested_by="agent")
    with pytest.raises(ValueError, match="requested_by is required"):
        store.request_safe_action(record.run_id, "d_upi_fee", "OPEN_TICKET", requested_by=" ")
    with pytest.raises(ValueError, match="unknown safe action"):
        store.request_safe_action(
            record.run_id, "d_upi_fee", "SET_MATCHED", requested_by="Asha Rao"
        )
    with pytest.raises(ValueError, match="transaction id is required"):
        store.request_safe_action(record.run_id, "  ", "OPEN_TICKET", requested_by="Asha Rao")
    with pytest.raises(ValueError, match="unknown run"):
        store.request_safe_action("missing", "d_upi_fee", "OPEN_TICKET", requested_by="Asha Rao")
    with pytest.raises(ValueError, match="not in run"):
        store.request_safe_action(record.run_id, "a_cc", "OPEN_TICKET", requested_by="Asha Rao")
    with pytest.raises(ValueError, match="may not carry money/status"):
        store.request_safe_action(
            record.run_id,
            "d_upi_fee",
            "OPEN_TICKET",
            requested_by="Asha Rao",
            payload={"amount_paise": 100},
        )


def test_safe_actions_table_is_append_only_and_foreign_keyed(tmp_path, fixture_tools):
    store, record, _ = _store_with_run(tmp_path, fixture_tools)
    action = store.request_safe_action(
        record.run_id, "d_upi_fee", "OPEN_TICKET", requested_by="Asha Rao"
    )
    with sqlite3.connect(store.path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            conn.execute(
                "UPDATE agent_safe_actions SET state = 'DONE' WHERE action_id = ?",
                (action.action_id,),
            )
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            conn.execute("DELETE FROM agent_safe_actions WHERE action_id = ?", (action.action_id,))
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO agent_safe_actions (
                    action_id, run_id, snapshot_id, tx_id, action, payload,
                    idempotency_key, requested_by, state, created_at
                ) VALUES ('a', 'missing', 's', 't', 'OPEN_TICKET', '{}', 'k', 'Asha', 'QUEUED', 'now')
                """
            )
