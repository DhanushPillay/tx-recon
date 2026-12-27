"""CLI tests for `python -m src.agent`."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

import src.agent.__main__ as cli
from src.agent.investigator import investigate_case
from src.agent.models import VerifierResult
from src.agent.snapshot import load_snapshot
from src.agent.tools import ReconTools

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_PATH = REPO_ROOT / "tests" / "fixtures" / "recon_cases.yaml"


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
    monkeypatch.setattr(cli, "investigate_case", lambda _tools, _tx: failing)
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
    monkeypatch.setattr(cli, "investigate_case", lambda _tools, _tx: clean)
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

    def fake_make_server(data, *, port=8765, snapshot=None):
        calls["data"] = data
        calls["port"] = port
        calls["snapshot"] = snapshot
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

    def fake_make_server(data, *, port=8765, snapshot=None):
        assert port == 8765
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
