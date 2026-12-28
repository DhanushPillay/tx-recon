"""CLI tests for `python -m src.agent`."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import src.agent.__main__ as cli
from src.agent.evals import EvalReport
from src.agent.investigator import investigate_case
from src.agent.llm import ComposeOutcome, LlmConfig
from src.agent.models import VerifierResult
from src.agent.snapshot import load_snapshot
from src.agent.store import AgentStore
from src.agent.tools import ReconTools

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_PATH = REPO_ROOT / "tests" / "fixtures" / "recon_cases.yaml"
_LLM_ENV = (
    "TX_AGENT_LLM_BASE_URL",
    "TX_AGENT_LLM_MODEL",
    "TX_AGENT_LLM_API_KEY",
    "TX_AGENT_LLM_TIMEOUT_SECONDS",
)


def test_explain_ok(capsys):
    code = cli.main(["explain", "--data", str(FIXTURE_PATH), "--tx", "a_cc"])
    out = capsys.readouterr().out
    assert code == 0
    assert out.startswith("a_cc - MATCHED\n")
    assert "confidence high - composer deterministic" in out
    assert "root cause: Expected net equals the settled total" in out
    assert "summary: " in out
    assert "findings:" in out
    assert "  - Published status: " in out
    assert "next step: No action required" in out
    assert "unresolved questions:" in out
    assert "  - No bank statement row is linked" in out
    assert out.rstrip().endswith("verification: PASSED")
    assert "₹" not in out
    assert "·" not in out
    assert "Rs 1,000.00" in out


def test_explain_uses_default_fixture(capsys):
    code = cli.main(["explain", "--tx", "a_upi"])
    out = capsys.readouterr().out
    assert code == 0
    assert "a_upi - MATCHED" in out
    assert "verification: PASSED" in out


def test_explain_unknown_transaction():
    with pytest.raises(SystemExit) as exc:
        cli.main(["explain", "--data", str(FIXTURE_PATH), "--tx", "nope"])
    assert exc.value.code == "error: unknown transaction: nope"


def test_explain_missing_file(tmp_path, capsys):
    missing = tmp_path / "missing.yaml"
    with pytest.raises(SystemExit) as exc:
        cli.main(["explain", "--data", str(missing), "--tx", "a_cc"])
    assert exc.value.code == 2
    assert "snapshot file not found" in capsys.readouterr().err


def test_explain_bad_snapshot(tmp_path, capsys):
    bad = tmp_path / "bad.yaml"
    bad.write_text("- not\n- a mapping\n", encoding="utf-8")
    with pytest.raises(SystemExit) as exc:
        cli.main(["explain", "--data", str(bad), "--tx", "a_cc"])
    assert exc.value.code == 2
    assert "fixture snapshot must be a mapping" in capsys.readouterr().err


def test_explain_reports_verifier_failure_and_no_unresolved(monkeypatch, capsys):
    snapshot = load_snapshot(FIXTURE_PATH)
    investigation = investigate_case(ReconTools(snapshot), "a_cc")
    failing = investigation.model_copy(
        update={
            "dossier": investigation.dossier.model_copy(update={"unresolved_questions": []}),
            "verification": VerifierResult(ok=False, errors=["bad citation", "bad amount"]),
        }
    )
    monkeypatch.setattr(
        cli, "investigate_with_composer", lambda _tools, _tx, config=None: ComposeOutcome(failing)
    )
    code = cli.main(["explain", "--data", str(FIXTURE_PATH), "--tx", "a_cc"])
    out = capsys.readouterr().out
    assert code == 1
    assert "verification: FAILED" in out
    assert "  - bad citation" in out
    assert "  - bad amount" in out
    assert "unresolved questions:" not in out


def test_explain_passes_with_no_unresolved(monkeypatch, capsys):
    snapshot = load_snapshot(FIXTURE_PATH)
    investigation = investigate_case(ReconTools(snapshot), "a_cc")
    clean = investigation.model_copy(
        update={"dossier": investigation.dossier.model_copy(update={"unresolved_questions": []})}
    )
    monkeypatch.setattr(
        cli, "investigate_with_composer", lambda _tools, _tx, config=None: ComposeOutcome(clean)
    )
    code = cli.main(["explain", "--data", str(FIXTURE_PATH), "--tx", "a_cc"])
    out = capsys.readouterr().out
    assert code == 0
    assert "unresolved questions:" not in out
    assert "verification: PASSED" in out


def test_workspace_serves_until_interrupt(monkeypatch, capsys):
    calls = {}

    class FakeServer:
        def __init__(self, address):
            self.server_address = address
            self.closed = False

        def serve_forever(self):
            calls["served"] = True
            raise KeyboardInterrupt

        def server_close(self):
            self.closed = True
            calls["closed"] = True

    fake = FakeServer(("127.0.0.1", 9001))

    def fake_make_server(data, *, port=8765, snapshot=None, llm_config=None):
        calls["data"] = data
        calls["port"] = port
        calls["snapshot"] = snapshot
        calls["llm_config"] = llm_config
        return fake

    monkeypatch.setattr(cli, "make_server", fake_make_server)
    code = cli.main(["workspace", "--port", "9001"])
    out = capsys.readouterr().out
    assert code == 0
    assert calls["data"] == str(FIXTURE_PATH)
    assert calls["port"] == 9001
    assert calls["snapshot"] is None
    assert calls["served"] is True
    assert calls["closed"] is True
    assert "http://127.0.0.1:9001/ (read-only)" in out
    assert "stopping workspace" in out


def test_workspace_handles_bytes_host(monkeypatch, capsys):
    class FakeServer:
        server_address = (b"127.0.0.1", 9002)

        def serve_forever(self):
            return None

        def server_close(self):
            return None

    def fake_make_server(data, *, port=8765, snapshot=None, llm_config=None):
        assert port == 8765
        assert llm_config is None
        return FakeServer()

    monkeypatch.setattr(cli, "make_server", fake_make_server)
    assert cli.main(["workspace", "--data", str(FIXTURE_PATH)]) == 0
    out = capsys.readouterr().out
    assert "http://127.0.0.1:9002/ (read-only)" in out
    assert "stopping workspace" not in out


def test_main_requires_subcommand():
    with pytest.raises(SystemExit) as exc:
        cli.main([])
    assert exc.value.code == 2


def test_ascii_safe():
    assert cli._ascii_safe("₹1,000.00 · ok") == "Rs 1,000.00 - ok"
    assert cli._ascii_safe("non‑breaking — “quote”") == 'non-breaking - "quote"'
    assert cli._ascii_safe("emoji 😀 gone").isascii()


def test_print_dossier_accepts_investigation(capsys):
    snapshot = load_snapshot(FIXTURE_PATH)
    investigation = investigate_case(ReconTools(snapshot), "m_refund")
    summary = SimpleNamespace(
        snapshot=investigation.snapshot,
        dossier=investigation.dossier,
        verification=investigation.verification,
    )
    cli._print_dossier(summary)
    out = capsys.readouterr().out
    assert "m_refund - EXCEPTION_REVERSAL" in out
    assert "Rs -25.00" in out
    assert "verification: PASSED" in out


def test_explain_records_verified_run(tmp_path, capsys):
    db = tmp_path / "nested" / "agent.db"
    code = cli.main(["explain", "--data", str(FIXTURE_PATH), "--tx", "a_cc", "--db", str(db)])
    out = capsys.readouterr().out
    assert code == 0
    assert "verification: PASSED" in out
    records = AgentStore(db).list_runs()
    assert len(records) == 1
    record = records[0]
    assert record.kind == "explain"
    assert record.case_count == 1
    assert record.composer == "deterministic"
    assert record.snapshot_id == "snap_05bd9fe7bdc6"
    assert record.tokens is None
    assert record.verifier_ok is True
    assert db.is_file()


def test_explain_verifier_failure_is_not_recorded(tmp_path, monkeypatch, capsys):
    snapshot = load_snapshot(FIXTURE_PATH)
    investigation = investigate_case(ReconTools(snapshot), "a_cc")
    failing = investigation.model_copy(
        update={"verification": VerifierResult(ok=False, errors=["bad citation"])}
    )
    monkeypatch.setattr(
        cli,
        "investigate_with_composer",
        lambda _tools, _tx, config=None: ComposeOutcome(failing),
    )
    db = tmp_path / "agent.db"
    code = cli.main(["explain", "--data", str(FIXTURE_PATH), "--tx", "a_cc", "--db", str(db)])
    out = capsys.readouterr().out
    assert code == 1
    assert "verification: FAILED" in out
    assert AgentStore(db).list_runs() == []


def test_explain_llm_uses_env_config(monkeypatch, capsys):
    for key in _LLM_ENV:
        monkeypatch.delenv(key, raising=False)
    snapshot = load_snapshot(FIXTURE_PATH)
    investigation = investigate_case(ReconTools(snapshot), "a_cc")
    seen = {}

    def fake(tools, txn_id, config=None, client=None):
        seen["txn"] = txn_id
        seen["config"] = config
        return ComposeOutcome(investigation, tokens=12, used_llm=True)

    monkeypatch.setattr(cli, "investigate_with_composer", fake)
    with pytest.raises(SystemExit) as exc:
        cli.main(["explain", "--tx", "a_cc", "--llm"])
    assert exc.value.code == 2
    assert "TX_AGENT_LLM_BASE_URL" in capsys.readouterr().err
    assert seen == {}

    monkeypatch.setenv("TX_AGENT_LLM_BASE_URL", "http://provider.test/v1")
    monkeypatch.setenv("TX_AGENT_LLM_MODEL", "m")
    assert cli.main(["explain", "--tx", "a_cc", "--llm"]) == 0
    capsys.readouterr()
    assert seen["txn"] == "a_cc"
    assert isinstance(seen["config"], LlmConfig)
    assert seen["config"].base_url == "http://provider.test/v1"


def test_record_single_and_batch_open_then_list_runs(tmp_path, capsys):
    db = tmp_path / "runs.db"
    assert cli.main(["record", "--data", str(FIXTURE_PATH), "--tx", "a_cc", "--db", str(db)]) == 0
    out = capsys.readouterr().out
    assert "stored run " in out
    assert "1 dossiers - composer deterministic - hash " in out

    assert cli.main(["runs", "--db", str(db)]) == 0
    listing = capsys.readouterr().out
    assert "kind=investigate" in listing
    assert "cases=1" in listing
    assert "verifier=ok" in listing

    assert cli.main(["record", "--data", str(FIXTURE_PATH), "--all-open", "--db", str(db)]) == 0
    out = capsys.readouterr().out
    assert "11 dossiers - composer deterministic" in out

    records = AgentStore(db).list_runs()
    assert [record.kind for record in records] == ["batch-open", "investigate"]
    assert records[0].case_count == 11
    assert records[0].latency_ms >= 0
    dossiers = AgentStore(db).get_dossiers(records[0].run_id)
    assert len(dossiers) == 11
    assert all(dossier.status_at_snapshot != "MATCHED" for dossier in dossiers)

    assert cli.main(["runs", "--db", str(db), "--limit", "1"]) == 0
    limited = capsys.readouterr().out.strip().splitlines()
    assert len(limited) == 1
    assert "kind=batch-open" in limited[0]


def test_runs_empty_store(tmp_path, capsys):
    assert cli.main(["runs", "--db", str(tmp_path / "empty.db")]) == 0
    assert capsys.readouterr().out == "no runs recorded\n"


def test_record_with_llm_sums_tokens_per_case(tmp_path, monkeypatch, capsys):
    for key in _LLM_ENV:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("TX_AGENT_LLM_BASE_URL", "http://provider.test/v1")
    monkeypatch.setenv("TX_AGENT_LLM_MODEL", "m")
    seen_configs = []

    def fake(tools, txn_id, config=None, client=None):
        seen_configs.append(config)
        investigation = investigate_case(tools, txn_id)
        tokens = 2 if txn_id == "f_cc" else 3 if txn_id == "d_upi_fee" else None
        return ComposeOutcome(investigation, tokens=tokens, used_llm=tokens is not None)

    monkeypatch.setattr(cli, "investigate_with_composer", fake)
    db = tmp_path / "llm.db"
    code = cli.main(["record", "--data", str(FIXTURE_PATH), "--all-open", "--db", str(db), "--llm"])
    out = capsys.readouterr().out
    assert code == 0
    assert "11 dossiers" in out
    assert all(isinstance(config, LlmConfig) for config in seen_configs)
    records = AgentStore(db).list_runs()
    assert records[0].tokens == 5


def test_record_verification_failure_stores_nothing(tmp_path, monkeypatch, capsys):
    snapshot = load_snapshot(FIXTURE_PATH)
    investigation = investigate_case(ReconTools(snapshot), "a_cc")
    failing = investigation.model_copy(
        update={"verification": VerifierResult(ok=False, errors=["unbacked amount 10"])}
    )
    monkeypatch.setattr(
        cli,
        "investigate_with_composer",
        lambda _tools, _tx, config=None: ComposeOutcome(failing),
    )
    db = tmp_path / "fail.db"
    code = cli.main(["record", "--data", str(FIXTURE_PATH), "--tx", "a_cc", "--db", str(db)])
    out = capsys.readouterr().out
    assert code == 1
    assert "error: verification failed, nothing stored:" in out
    assert "a_cc: unbacked amount 10" in out
    assert AgentStore(db).list_runs() == []


def test_record_unknown_transaction(tmp_path):
    with pytest.raises(SystemExit) as exc:
        cli.main(
            ["record", "--data", str(FIXTURE_PATH), "--tx", "ghost", "--db", str(tmp_path / "x.db")]
        )
    assert exc.value.code == "error: unknown transaction: ghost"


def test_workspace_llm_config_is_passed(monkeypatch, capsys):
    for key in _LLM_ENV:
        monkeypatch.delenv(key, raising=False)
    seen = {}

    class FakeServer:
        server_address = ("127.0.0.1", 9010)

        def serve_forever(self):
            return None

        def server_close(self):
            return None

    def fake_make_server(data, *, port=8765, snapshot=None, llm_config=None):
        seen.update(data=data, port=port, llm_config=llm_config)
        return FakeServer()

    monkeypatch.setattr(cli, "make_server", fake_make_server)
    with pytest.raises(SystemExit) as exc:
        cli.main(["workspace", "--llm"])
    assert exc.value.code == 2
    assert "TX_AGENT_LLM_BASE_URL" in capsys.readouterr().err

    monkeypatch.setenv("TX_AGENT_LLM_BASE_URL", "http://provider.test/v1")
    monkeypatch.setenv("TX_AGENT_LLM_MODEL", "m")
    assert cli.main(["workspace", "--llm"]) == 0
    out = capsys.readouterr().out
    assert "http://127.0.0.1:9010/ (read-only)" in out
    assert isinstance(seen["llm_config"], LlmConfig)
    assert seen["llm_config"].model == "m"


def test_eval_cli_passes_and_json_report(capsys):
    code = cli.main(["eval"])
    out = capsys.readouterr().out
    assert code == 0
    assert "agent eval - composer deterministic" in out
    assert "golden=41 red_team=4 verified=45/45 fallbacks=0 tokens=None" in out
    assert "gate all_cases_verified: PASS" in out
    assert "eval gates: PASSED" in out

    code = cli.main(["eval", "--json"])
    out = capsys.readouterr().out
    assert code == 0
    data = json.loads(out)
    assert data["passed"] is True
    assert data["golden_cases"] == 41
    assert data["red_team_cases"] == 4
    assert data["composer"] == "deterministic"


def test_eval_cli_failure_formats_failure_lists(monkeypatch, capsys):
    report = EvalReport(
        snapshot_id="snap_x",
        composer="deterministic",
        golden_cases=1,
        red_team_cases=1,
        total_cases=2,
        verified=1,
        fallbacks=1,
        tokens=7,
        failures=["golden/a: mismatch"],
        policy_violations=["golden/a: policy violation: x"],
        citation_failures=["golden/a: citation"],
        numeric_failures=["golden/a: numeric"],
        insufficient_misses=["golden/a: gap"],
        injection_leaks=["red_team/b: leak"],
        gates={"all_cases_verified": False},
        passed=False,
    )
    monkeypatch.setattr(cli, "run_evals", lambda *args, **kwargs: report)
    assert cli.main(["eval"]) == 1
    out = capsys.readouterr().out
    for expected in (
        "fallbacks=1 tokens=7",
        "gate all_cases_verified: FAIL",
        "failures: golden/a: mismatch",
        "policy violations: golden/a: policy violation: x",
        "citation failures: golden/a: citation",
        "numeric failures: golden/a: numeric",
        "insufficient evidence misses: golden/a: gap",
        "injection leaks: red_team/b: leak",
        "eval gates: FAILED",
    ):
        assert expected in out


def test_eval_cli_llm_uses_config(monkeypatch, capsys):
    for key in _LLM_ENV:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("TX_AGENT_LLM_BASE_URL", "http://provider.test/v1")
    monkeypatch.setenv("TX_AGENT_LLM_MODEL", "m")
    seen = {}

    def fake(golden, red_team, *, composer="deterministic", llm_config=None, client=None):
        seen.update(
            golden=golden,
            red_team=red_team,
            composer=composer,
            llm_config=llm_config,
            client=client,
        )
        return EvalReport(
            snapshot_id="snap_x",
            composer=composer,
            golden_cases=1,
            red_team_cases=0,
            total_cases=1,
            verified=1,
            gates={"all_cases_verified": True},
            passed=True,
        )

    monkeypatch.setattr(cli, "run_evals", fake)
    assert cli.main(["eval", "--llm", "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert seen["composer"] == "llm"
    assert isinstance(seen["llm_config"], LlmConfig)
    assert seen["golden"].snapshot.meta.case_count == 41
    assert seen["red_team"].snapshot.meta.case_count == 4
    assert seen["client"] is None
    assert data["passed"] is True


def test_main_handles_bad_snapshot_for_eval(tmp_path, capsys):
    bad = tmp_path / "bad.yaml"
    bad.write_text("- not\n- a mapping\n", encoding="utf-8")
    with pytest.raises(SystemExit) as exc:
        cli.main(["eval", "--golden", str(bad)])
    assert exc.value.code == 2
    assert "fixture snapshot must be a mapping" in capsys.readouterr().err
