from __future__ import annotations

import sqlite3

import pytest

from src.agent.investigator import investigate_case
from src.agent.proposals import draft_proposal, draft_proposals
from src.agent.store import AgentStore, StaleProposalError


def _run_with_proposal(store: AgentStore, fixture_tools, txn: str = "d_upi_fee"):
    investigation = investigate_case(fixture_tools, txn)
    record = store.record_run([investigation], kind="propose")
    proposal = draft_proposal(investigation, run_id=record.run_id)
    assert proposal is not None
    store.add_proposals([proposal])
    return record, proposal


def _run_with_two_proposals(store: AgentStore, fixture_tools):
    investigations = [
        investigate_case(fixture_tools, "d_upi_fee"),
        investigate_case(fixture_tools, "g_zero"),
    ]
    record = store.record_run(investigations, kind="propose")
    proposals = draft_proposals(investigations, run_id=record.run_id)
    store.add_proposals(proposals)
    return record, proposals


def test_proposals_store_list_and_validation(tmp_path, fixture_tools):
    store = AgentStore(tmp_path / "nested" / "agent.sqlite")
    record, proposal = _run_with_proposal(store, fixture_tools)
    assert store.get_proposal(proposal.proposal_id) == proposal
    assert store.get_proposal("missing") is None
    assert store.list_proposals() == [proposal]
    assert store.list_proposals(state="DRAFTED") == [proposal]
    assert store.list_proposals(run_id=record.run_id) == [proposal]
    assert store.list_proposals(state="DRAFTED", run_id=record.run_id) == [proposal]
    assert store.list_proposals(state="APPROVED") == []
    assert store.list_proposals(run_id="other") == []
    assert store.list_proposals(limit=1) == [proposal]
    with pytest.raises(ValueError, match="unknown proposal state"):
        store.list_proposals(state="BOGUS")

    with pytest.raises(ValueError, match="empty proposal batch"):
        store.add_proposals([])
    invalid_cases = [
        ({"created_by": "human"}, "only the agent"),
        ({"state": "APPROVED"}, "must start in DRAFTED"),
        ({"evidence_refs": []}, "at least one evidence"),
        ({"proposed_transition": "MATCHED"}, "MATCHED"),
    ]
    for index, (updates, match) in enumerate(invalid_cases):
        bad = proposal.model_copy(update={"proposal_id": f"bad-{index}", **updates})
        with pytest.raises(ValueError, match=match):
            store.add_proposals([bad])


def test_maker_checker_adopt_approve_flow(tmp_path, fixture_tools):
    store = AgentStore(tmp_path / "agent.sqlite")
    _, proposal = _run_with_proposal(store, fixture_tools)
    adopted = store.adopt_proposal(
        proposal.proposal_id,
        "Asha Rao",
        active_snapshot_id=proposal.snapshot_id,
        now="2025-06-10T01:00:00+00:00",
    )
    assert adopted.state == "ADOPTED"
    assert adopted.human_maker == "Asha Rao"
    assert adopted.human_checker is None
    assert adopted.decided_at == "2025-06-10T01:00:00+00:00"

    with pytest.raises(ValueError, match="different named human from the maker"):
        store.approve_proposal(
            proposal.proposal_id,
            " asha rao ",
            active_snapshot_id=proposal.snapshot_id,
        )
    approved = store.approve_proposal(
        proposal.proposal_id,
        "Ravi Kumar",
        active_snapshot_id=proposal.snapshot_id,
        now="2025-06-10T02:00:00+00:00",
    )
    assert approved.state == "APPROVED"
    assert approved.human_maker == "Asha Rao"
    assert approved.human_checker == "Ravi Kumar"
    assert approved.decided_at == "2025-06-10T02:00:00+00:00"

    with pytest.raises(ValueError, match="only ADOPTED can be approved"):
        store.approve_proposal(
            proposal.proposal_id,
            "Neha",
            active_snapshot_id=proposal.snapshot_id,
        )
    with pytest.raises(ValueError, match="only DRAFTED can be adopted"):
        store.adopt_proposal(
            proposal.proposal_id,
            "Neha",
            active_snapshot_id=proposal.snapshot_id,
        )
    with pytest.raises(ValueError, match="cannot reject"):
        store.reject_proposal(
            proposal.proposal_id,
            "Neha",
            active_snapshot_id=proposal.snapshot_id,
        )


def test_approve_requires_adoption_and_unknown_proposal(tmp_path, fixture_tools):
    store = AgentStore(tmp_path / "agent.sqlite")
    _, proposal = _run_with_proposal(store, fixture_tools)
    with pytest.raises(ValueError, match="only ADOPTED can be approved"):
        store.approve_proposal(
            proposal.proposal_id,
            "Ravi Kumar",
            active_snapshot_id=proposal.snapshot_id,
        )
    with pytest.raises(ValueError, match="unknown proposal"):
        store.adopt_proposal("missing", "Asha Rao", active_snapshot_id=proposal.snapshot_id)
    with pytest.raises(ValueError, match="unknown proposal"):
        store.approve_proposal("missing", "Ravi Kumar", active_snapshot_id=proposal.snapshot_id)
    with pytest.raises(ValueError, match="unknown proposal"):
        store.reject_proposal("missing", "Meera")


def test_reject_drafted_adopted_and_final(tmp_path, fixture_tools):
    store = AgentStore(tmp_path / "agent.sqlite")
    _, drafted = _run_with_proposal(store, fixture_tools)
    rejected = store.reject_proposal(drafted.proposal_id, "Meera Nair", now="t1")
    assert rejected.state == "REJECTED"
    assert rejected.human_maker == "Meera Nair"
    assert rejected.human_checker is None

    _, proposal = _run_with_proposal(store, fixture_tools, "g_zero")
    store.adopt_proposal(proposal.proposal_id, "Asha Rao", active_snapshot_id=proposal.snapshot_id)
    rejected_adopted = store.reject_proposal(
        proposal.proposal_id,
        "Ravi Kumar",
        active_snapshot_id=proposal.snapshot_id,
        now="t2",
    )
    assert rejected_adopted.state == "REJECTED"
    assert rejected_adopted.human_maker == "Asha Rao"
    assert rejected_adopted.human_checker == "Ravi Kumar"
    with pytest.raises(ValueError, match="cannot reject"):
        store.reject_proposal(proposal.proposal_id, "Ravi Kumar")


def test_stale_snapshot_invalidation(tmp_path, fixture_tools):
    store = AgentStore(tmp_path / "agent.sqlite")
    _, proposal = _run_with_proposal(store, fixture_tools)
    with pytest.raises(StaleProposalError, match="is stale"):
        store.adopt_proposal(
            proposal.proposal_id,
            "Asha Rao",
            active_snapshot_id="snap_other",
            now="t1",
        )
    stale = store.get_proposal(proposal.proposal_id)
    assert stale is not None and stale.state == "STALE"

    _, second = _run_with_proposal(store, fixture_tools, "g_zero")
    store.adopt_proposal(second.proposal_id, "Asha Rao", active_snapshot_id=second.snapshot_id)
    with pytest.raises(StaleProposalError, match="is stale"):
        store.reject_proposal(second.proposal_id, "Ravi Kumar", active_snapshot_id="snap_other")
    assert store.get_proposal(second.proposal_id).state == "STALE"

    store2 = AgentStore(tmp_path / "expire.sqlite")
    _, proposals = _run_with_two_proposals(store2, fixture_tools)
    store2.adopt_proposal(
        proposals[0].proposal_id,
        "Asha Rao",
        active_snapshot_id=proposals[0].snapshot_id,
    )
    assert store2.expire_stale("snap_other") == 2
    assert store2.expire_stale("snap_other") == 0
    assert {p.state for p in store2.list_proposals()} == {"STALE"}


@pytest.mark.parametrize(
    "name", ["", "  ", "a", "agent", "System", "bot", "agent:smith", "rule-engine"]
)
def test_named_human_guard(tmp_path, fixture_tools, name):
    store = AgentStore(tmp_path / "agent.sqlite")
    _, proposal = _run_with_proposal(store, fixture_tools)
    with pytest.raises(ValueError, match="named human"):
        store.adopt_proposal(proposal.proposal_id, name, active_snapshot_id=proposal.snapshot_id)
    with pytest.raises(ValueError, match="named human"):
        store.reject_proposal(proposal.proposal_id, name)


def test_feedback_record_list_and_validation(tmp_path, fixture_tools):
    store = AgentStore(tmp_path / "agent.sqlite")
    record, _ = _run_with_proposal(store, fixture_tools)
    first = store.record_feedback(
        record.run_id,
        "Asha Rao",
        "accepted",
        edited_fields=["root_cause"],
        reason="  looks right  ",
        created_at="2025-06-10T00:00:00+00:00",
    )
    assert first.feedback_id >= 1
    assert first.run_id == record.run_id
    assert first.user_id == "Asha Rao"
    assert first.verdict == "accepted"
    assert first.edited_fields == ["root_cause"]
    assert first.reason == "looks right"
    second = store.record_feedback(record.run_id, "Ravi Kumar", "rejected")
    rows = store.list_feedback(record.run_id)
    assert [row.feedback_id for row in rows] == [first.feedback_id, second.feedback_id]
    assert store.list_feedback("other") == []
    assert len(store.list_feedback()) == 2

    with pytest.raises(ValueError, match="named human"):
        store.record_feedback(record.run_id, "agent", "accepted")
    with pytest.raises(ValueError, match="verdict is required"):
        store.record_feedback(record.run_id, "Asha Rao", "  ")
    with pytest.raises(ValueError, match="unknown run"):
        store.record_feedback("missing", "Asha Rao", "accepted")


def test_proposal_and_feedback_append_only_triggers(tmp_path, fixture_tools):
    store = AgentStore(tmp_path / "agent.sqlite")
    record, proposal = _run_with_proposal(store, fixture_tools)
    feedback = store.record_feedback(record.run_id, "Asha Rao", "accepted")
    with sqlite3.connect(store.path) as conn:
        with pytest.raises(sqlite3.DatabaseError, match="payload is immutable"):
            conn.execute(
                "UPDATE agent_proposals SET reason = 'edited' WHERE proposal_id = ?",
                (proposal.proposal_id,),
            )
        with pytest.raises(sqlite3.DatabaseError):
            conn.execute(
                "DELETE FROM agent_proposals WHERE proposal_id = ?",
                (proposal.proposal_id,),
            )
        with pytest.raises(sqlite3.DatabaseError, match="invalid transition"):
            conn.execute(
                "UPDATE agent_proposals SET state = 'APPROVED' WHERE proposal_id = ?",
                (proposal.proposal_id,),
            )
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            conn.execute(
                "UPDATE agent_feedback SET verdict = 'edited' WHERE feedback_id = ?",
                (feedback.feedback_id,),
            )
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            conn.execute(
                "DELETE FROM agent_feedback WHERE feedback_id = ?",
                (feedback.feedback_id,),
            )
    assert store.get_proposal(proposal.proposal_id).state == "DRAFTED"


def test_proposal_trigger_state_and_human_immutability(tmp_path, fixture_tools):
    store = AgentStore(tmp_path / "agent.sqlite")
    _, proposal = _run_with_proposal(store, fixture_tools)
    with sqlite3.connect(store.path) as conn:
        conn.execute(
            "UPDATE agent_proposals SET state = 'ADOPTED', human_maker = 'Asha Rao' "
            "WHERE proposal_id = ?",
            (proposal.proposal_id,),
        )
        with pytest.raises(sqlite3.DatabaseError, match="human_maker is immutable"):
            conn.execute(
                "UPDATE agent_proposals SET state = 'APPROVED', human_checker = 'Ravi', "
                "human_maker = 'Ravi Kumar' WHERE proposal_id = ?",
                (proposal.proposal_id,),
            )
        with pytest.raises(sqlite3.DatabaseError, match="invalid transition"):
            conn.execute(
                "UPDATE agent_proposals SET state = 'DRAFTED' WHERE proposal_id = ?",
                (proposal.proposal_id,),
            )
        conn.execute(
            "UPDATE agent_proposals SET state = 'REJECTED' WHERE proposal_id = ?",
            (proposal.proposal_id,),
        )
        with pytest.raises(sqlite3.DatabaseError, match="state is final"):
            conn.execute(
                "UPDATE agent_proposals SET state = 'ADOPTED' WHERE proposal_id = ?",
                (proposal.proposal_id,),
            )
