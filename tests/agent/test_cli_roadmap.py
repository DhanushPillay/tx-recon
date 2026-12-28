from __future__ import annotations

import json
from pathlib import Path

import pytest

import src.agent.__main__ as cli
from src.agent.iceberg_snapshot import export_fixture_yaml
from src.agent.investigator import investigate_case
from src.agent.models import VerifierResult
from src.agent.prioritize import PriorityQueue
from src.agent.proposals import draft_proposal
from src.agent.snapshot import Snapshot, load_snapshot
from src.agent.store import AgentStore

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_PATH = REPO_ROOT / "tests" / "fixtures" / "recon_cases.yaml"


def _disable_flags(monkeypatch):
    monkeypatch.delenv("TX_AGENT_L1_ENABLED", raising=False)
    monkeypatch.delenv("TX_AGENT_L2_ENABLED", raising=False)


def _seed_proposal(tmp_path, fixture_tools, txn="d_upi_fee"):
    store = AgentStore(tmp_path / "agent.sqlite")
    investigation = investigate_case(fixture_tools, txn)
    record = store.record_run([investigation], kind="propose")
    proposal = draft_proposal(investigation, run_id=record.run_id)
    assert proposal is not None
    store.add_proposals([proposal])
    return store, record, proposal


def test_prioritize_cli_text_json_and_empty(monkeypatch, capsys):
    code = cli.main(["prioritize", "--data", str(FIXTURE_PATH)])
    out = capsys.readouterr().out
    assert code == 0
    assert "P1" in out and "d_upi_fee" in out and "reasons=" in out

    code = cli.main(["prioritize", "--data", str(FIXTURE_PATH), "--limit", "2", "--json"])
    out = capsys.readouterr().out
    assert code == 0
    data = json.loads(out)
    assert data["count"] == 2
    assert len(data["cases"]) == 2
    assert data["cases"][0]["txn_id"] == "d_upi_fee"

    empty = PriorityQueue(
        snapshot=load_snapshot(FIXTURE_PATH).meta,
        filter="OPEN",
        count=0,
        cases=[],
    )
    monkeypatch.setattr(cli, "prioritize", lambda *args, **kwargs: empty)
    code = cli.main(["prioritize", "--data", str(FIXTURE_PATH)])
    assert code == 0
    assert "no cases to prioritize" in capsys.readouterr().out


def test_shadow_cli_text_json_no_proposals_and_db(tmp_path, fixture_tools, capsys, monkeypatch):
    code = cli.main(["shadow", "--data", str(FIXTURE_PATH), "--limit", "2"])
    out = capsys.readouterr().out
    assert code == 0
    assert "9975 bps" in out
    assert "features=" in out

    code = cli.main(
        [
            "shadow",
            "--data",
            str(FIXTURE_PATH),
            "--threshold-bps",
            "9000",
            "--limit",
            "2",
            "--json",
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    data = json.loads(out)
    assert data["threshold_bps"] == 9000
    assert data["count"] == 2

    code = cli.main(["shadow", "--data", str(FIXTURE_PATH), "--threshold-bps", "10000"])
    out = capsys.readouterr().out
    assert code == 0
    assert "no shadow proposals above 10000 bps" in out

    db = tmp_path / "shadow.db"
    code = cli.main(
        [
            "shadow",
            "--data",
            str(FIXTURE_PATH),
            "--threshold-bps",
            "9500",
            "--limit",
            "1",
            "--db",
            str(db),
        ]
    )
    assert code == 0
    store = AgentStore(db)
    runs = store.list_runs()
    assert len(runs) == 1
    assert runs[0].kind == "shadow-er"
    stored = store.list_proposals(state="DRAFTED", run_id=runs[0].run_id)
    assert len(stored) == 1
    assert stored[0].proposed_transition == "REVIEW_SHADOW_LINK"
    capsys.readouterr()

    with pytest.raises(SystemExit) as exc:
        cli.main(["shadow", "--data", str(FIXTURE_PATH), "--threshold-bps", "10001"])
    assert exc.value.code == 2
    assert "threshold_bps must be between" in capsys.readouterr().err

    investigation = investigate_case(fixture_tools, "d_upi_fee")
    failing = investigation.model_copy(
        update={"verification": VerifierResult(ok=False, errors=["bad"])}
    )
    monkeypatch.setattr(cli, "investigate_case", lambda tools, txn: failing)
    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "shadow",
                "--data",
                str(FIXTURE_PATH),
                "--db",
                str(tmp_path / "shadow_fail.db"),
                "--limit",
                "1",
                "--threshold-bps",
                "9500",
            ]
        )
    assert exc.value.code == 2
    assert "verification failed, nothing stored" in capsys.readouterr().err


def test_propose_cli_feature_flag_and_all_open(tmp_path, monkeypatch, capsys):
    _disable_flags(monkeypatch)
    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "propose",
                "--data",
                str(FIXTURE_PATH),
                "--all-open",
                "--db",
                str(tmp_path / "disabled.db"),
            ]
        )
    assert exc.value.code == 2
    assert "L1 proposals are disabled" in capsys.readouterr().err

    monkeypatch.setenv("TX_AGENT_L1_ENABLED", "1")
    db = tmp_path / "proposals.db"
    code = cli.main(
        [
            "propose",
            "--data",
            str(FIXTURE_PATH),
            "--all-open",
            "--db",
            str(db),
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert "proposal(s)" in out
    assert "DRAFTED" in out
    store = AgentStore(db)
    runs = store.list_runs()
    assert len(runs) == 1 and runs[0].kind == "propose"
    assert len(store.list_proposals(run_id=runs[0].run_id)) == 11

    code = cli.main(["proposals", "--db", str(db), "--limit", "2", "--json"])
    out = capsys.readouterr().out
    assert code == 0
    rows = json.loads(out)
    assert len(rows) == 2 and rows[0]["state"] == "DRAFTED"

    code = cli.main(["proposals", "--db", str(db), "--state", "drafted", "--limit", "1"])
    out = capsys.readouterr().out
    assert code == 0 and "state=DRAFTED" in out
    assert len(out.strip().splitlines()) == 1

    code = cli.main(["proposals", "--db", str(db), "--state", "APPROVED"])
    assert code == 0
    assert "no proposals recorded" in capsys.readouterr().out

    with pytest.raises(SystemExit) as exc:
        cli.main(["proposals", "--db", str(db), "--state", "BOGUS"])
    assert exc.value.code == 2
    assert "unknown proposal state" in capsys.readouterr().err


def test_propose_cli_matched_and_failure_paths(tmp_path, fixture_tools, monkeypatch, capsys):
    _disable_flags(monkeypatch)
    monkeypatch.setenv("TX_AGENT_L1_ENABLED", "1")
    db = tmp_path / "matched.db"
    code = cli.main(["propose", "--data", str(FIXTURE_PATH), "--tx", "a_cc", "--db", str(db)])
    out = capsys.readouterr().out
    assert code == 0
    assert "no proposals (matched cases need no change)" in out
    runs = AgentStore(db).list_runs()
    assert len(runs) == 1 and runs[0].kind == "propose"

    investigation = investigate_case(fixture_tools, "d_upi_fee")
    failing = investigation.model_copy(
        update={"verification": VerifierResult(ok=False, errors=["bad amount"])}
    )
    monkeypatch.setattr(
        cli, "investigate_with_composer", lambda *args, **kwargs: cli.ComposeOutcome(failing)
    )
    fail_db = tmp_path / "failed.db"
    code = cli.main(
        ["propose", "--data", str(FIXTURE_PATH), "--tx", "d_upi_fee", "--db", str(fail_db)]
    )
    out = capsys.readouterr().out
    assert code == 1
    assert "error: verification failed, nothing stored:" in out
    assert "d_upi_fee" in out
    assert AgentStore(fail_db).list_runs() == []

    class NoOpenTools:
        def __init__(self, snapshot):
            self.snapshot = snapshot

        def list_cases(self, status):
            return []

    monkeypatch.setattr(cli, "ReconTools", NoOpenTools)
    code = cli.main(
        ["propose", "--data", str(FIXTURE_PATH), "--all-open", "--db", str(tmp_path / "none.db")]
    )
    assert code == 0
    assert "no open cases to propose" in capsys.readouterr().out


def test_maker_checker_cli_flow_and_stale(tmp_path, fixture_tools, monkeypatch, capsys):
    _disable_flags(monkeypatch)
    store, _, proposal = _seed_proposal(tmp_path, fixture_tools)
    db = store.path
    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "adopt",
                "--db",
                str(db),
                "--proposal",
                proposal.proposal_id,
                "--maker",
                "Asha Rao",
                "--data",
                str(FIXTURE_PATH),
            ]
        )
    assert exc.value.code == 2
    assert "L1 proposals are disabled" in capsys.readouterr().err

    monkeypatch.setenv("TX_AGENT_L1_ENABLED", "1")
    code = cli.main(
        [
            "adopt",
            "--db",
            str(db),
            "--proposal",
            proposal.proposal_id,
            "--maker",
            "Asha Rao",
            "--data",
            str(FIXTURE_PATH),
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert "state=ADOPTED" in out and "maker=Asha Rao" in out
    assert store.get_proposal(proposal.proposal_id).state == "ADOPTED"

    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "approve",
                "--db",
                str(db),
                "--proposal",
                proposal.proposal_id,
                "--checker",
                "asha rao",
                "--data",
                str(FIXTURE_PATH),
            ]
        )
    assert exc.value.code == 2
    assert "different named human from the maker" in capsys.readouterr().err

    code = cli.main(
        [
            "approve",
            "--db",
            str(db),
            "--proposal",
            proposal.proposal_id,
            "--checker",
            "Ravi Kumar",
            "--data",
            str(FIXTURE_PATH),
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert "state=APPROVED" in out and "checker=Ravi Kumar" in out
    assert "approval recorded in the agent store only; no reconciliation status changed" in out
    assert store.get_proposal(proposal.proposal_id).state == "APPROVED"

    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "approve",
                "--db",
                str(db),
                "--proposal",
                proposal.proposal_id,
                "--checker",
                "Neha",
                "--data",
                str(FIXTURE_PATH),
            ]
        )
    assert exc.value.code == 2
    assert "only ADOPTED can be approved" in capsys.readouterr().err

    _, _, stale_proposal = _seed_proposal(tmp_path / "stale", fixture_tools)
    stale_store = AgentStore(tmp_path / "stale" / "agent.sqlite")
    stale_db = stale_store.path
    base = load_snapshot(FIXTURE_PATH)
    cases = dict(base.cases)
    first_id = sorted(cases)[0]
    cases[first_id] = cases[first_id].model_copy(update={"status": "EXCEPTION_FEE_MISMATCH"})
    changed_path = tmp_path / "changed.yaml"
    export_fixture_yaml(Snapshot(meta=base.meta, cases=cases), changed_path)
    assert load_snapshot(changed_path).meta.snapshot_id != base.meta.snapshot_id
    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "adopt",
                "--db",
                str(stale_db),
                "--proposal",
                stale_proposal.proposal_id,
                "--maker",
                "Asha Rao",
                "--data",
                str(changed_path),
            ]
        )
    assert exc.value.code == 2
    assert "stale" in capsys.readouterr().err
    assert stale_store.get_proposal(stale_proposal.proposal_id).state == "STALE"


def test_reject_cli_and_feedback_cli(tmp_path, fixture_tools, monkeypatch, capsys):
    _disable_flags(monkeypatch)
    store, record, proposal = _seed_proposal(tmp_path, fixture_tools)
    db = store.path
    monkeypatch.setenv("TX_AGENT_L1_ENABLED", "1")
    code = cli.main(
        ["reject", "--db", str(db), "--proposal", proposal.proposal_id, "--reviewer", "Meera"]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert "state=REJECTED" in out and "maker=Meera" in out
    with pytest.raises(SystemExit) as exc:
        cli.main(
            ["reject", "--db", str(db), "--proposal", proposal.proposal_id, "--reviewer", "Meera"]
        )
    assert exc.value.code == 2
    assert "cannot reject" in capsys.readouterr().err

    code = cli.main(
        [
            "feedback",
            "--db",
            str(db),
            "--run-id",
            record.run_id,
            "--user",
            "Asha Rao",
            "--verdict",
            "accepted",
            "--edited-fields",
            "root_cause",
            "--reason",
            "ok",
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert "recorded for run" in out
    code = cli.main(
        [
            "feedback",
            "--db",
            str(db),
            "--run-id",
            record.run_id,
            "--user",
            "Ravi Kumar",
            "--verdict",
            "rejected",
            "--json",
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    data = json.loads(out)
    assert data["verdict"] == "rejected"
    assert data["run_id"] == record.run_id
    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "feedback",
                "--db",
                str(db),
                "--run-id",
                record.run_id,
                "--user",
                "Asha Rao",
                "--verdict",
                " ",
            ]
        )
    assert exc.value.code == 2
    assert "verdict is required" in capsys.readouterr().err


def test_safe_action_cli_flow(tmp_path, fixture_tools, monkeypatch, capsys):
    _disable_flags(monkeypatch)
    store, record, _ = _seed_proposal(tmp_path, fixture_tools)
    db = store.path
    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "act",
                "--db",
                str(db),
                "--run-id",
                record.run_id,
                "--tx",
                "d_upi_fee",
                "--action",
                "OPEN_TICKET",
                "--requested-by",
                "Asha Rao",
            ]
        )
    assert exc.value.code == 2
    assert "L2 safe actions are disabled" in capsys.readouterr().err

    monkeypatch.setenv("TX_AGENT_L2_ENABLED", "1")
    code = cli.main(
        [
            "act",
            "--db",
            str(db),
            "--run-id",
            record.run_id,
            "--tx",
            "d_upi_fee",
            "--action",
            "OPEN_TICKET",
            "--requested-by",
            "Asha Rao",
            "--payload",
            '{"title":"Review fee"}',
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert "tx=d_upi_fee action=OPEN_TICKET state=QUEUED requested_by=Asha Rao" in out

    code = cli.main(
        [
            "act",
            "--db",
            str(db),
            "--run-id",
            record.run_id,
            "--tx",
            "d_upi_fee",
            "--action",
            "ENQUEUE_IDEMPOTENT_VALIDATION",
            "--requested-by",
            "Asha Rao",
            "--payload",
            '{"reason":"rerun"}',
            "--json",
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    parsed = json.loads(out)
    assert parsed["action"] == "ENQUEUE_IDEMPOTENT_VALIDATION"
    assert parsed["payload"] == {"reason": "rerun"}
    assert parsed["state"] == "QUEUED"

    code = cli.main(["safe-actions", "--db", str(db)])
    out = capsys.readouterr().out
    assert code == 0
    assert len(out.strip().splitlines()) == 2

    code = cli.main(
        [
            "safe-actions",
            "--db",
            str(db),
            "--run-id",
            record.run_id,
            "--tx",
            "d_upi_fee",
            "--limit",
            "1",
            "--json",
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert len(json.loads(out)) == 1

    fresh_db = tmp_path / "empty.db"
    code = cli.main(["safe-actions", "--db", str(fresh_db)])
    assert code == 0
    assert "no safe actions queued" in capsys.readouterr().out

    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "act",
                "--db",
                str(db),
                "--run-id",
                record.run_id,
                "--tx",
                "d_upi_fee",
                "--action",
                "OPEN_TICKET",
                "--requested-by",
                "Asha Rao",
                "--payload",
                '{"amount":"100"}',
            ]
        )
    assert exc.value.code == 2
    assert "may not carry money/status" in capsys.readouterr().err

    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "act",
                "--db",
                str(db),
                "--run-id",
                record.run_id,
                "--tx",
                "d_upi_fee",
                "--action",
                "OPEN_TICKET",
                "--requested-by",
                "Asha Rao",
                "--payload",
                "{not json",
            ]
        )
    assert exc.value.code == 2
    assert capsys.readouterr().err


class _Frame:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return iter(self.rows)


class _Spark:
    def __init__(self):
        self.calls = []

    def table(self, name):
        self.calls.append(name)
        if name == "nessie.db.webhooks":
            return _Frame(
                [
                    {
                        "transaction_id": "t1",
                        "reconciliation_status": "MATCHED",
                        "amount_paise": 100000,
                    }
                ]
            )
        if name == "nessie.db.settlements":
            return _Frame([{"transaction_id": "t1", "settled_amount_paise": 97640}])
        return _Frame([{"transaction_id": "t1", "amount_paise": -50000}])


def test_iceberg_export_cli(tmp_path, monkeypatch, capsys):
    spark = _Spark()
    monkeypatch.setattr(cli, "_spark_factory", lambda: spark)
    out_path = tmp_path / "nested" / "snapshot.yaml"
    code = cli.main(
        [
            "iceberg-export",
            "--webhooks-table",
            "nessie.db.webhooks",
            "--settlements-table",
            "nessie.db.settlements",
            "--bank-rows-table",
            "nessie.db.bank_rows",
            "--batch-date",
            "2025-06-10",
            "--out",
            str(out_path),
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert "exported snapshot" in out and "(1 cases)" in out
    assert out_path.exists()
    assert spark.calls == [
        "nessie.db.settlements",
        "nessie.db.bank_rows",
        "nessie.db.webhooks",
    ]

    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "iceberg-export",
                "--webhooks-table",
                "bad table",
                "--out",
                str(tmp_path / "bad.yaml"),
            ]
        )
    assert exc.value.code == 2
    assert "invalid table name" in capsys.readouterr().err
