"""Read-only workspace HTTP API and static asset tests."""

from __future__ import annotations

import http.client
import json
import logging
from pathlib import Path

import pytest

import src.agent.workspace as workspace
from src.agent.llm import ComposeOutcome, LlmConfig
from src.agent.snapshot import load_snapshot
from src.agent.workspace import case_list, make_server, workspace_summary

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_PATH = REPO_ROOT / "tests" / "fixtures" / "recon_cases.yaml"


def _request(server, method: str, path: str, body: bytes | None = None):
    host, port = server.server_address[:2]
    conn = http.client.HTTPConnection(str(host), port, timeout=5)
    try:
        conn.request(method, path, body=body, headers={"Accept": "application/json"})
        response = conn.getresponse()
        payload = response.read()
        headers = dict(response.getheaders())
        return response.status, headers, payload
    finally:
        conn.close()


def _json(server, method: str, path: str, body: bytes | None = None):
    status, headers, payload = _request(server, method, path, body=body)
    return status, headers, json.loads(payload.decode("utf-8"))


def test_workspace_summary_and_case_list(fixture_tools):
    summary = workspace_summary(fixture_tools)
    assert summary.total == 41
    assert summary.matched == 30
    assert summary.open_count == 11
    assert summary.status_counts["MATCHED"] == 30
    assert summary.status_counts["EXCEPTION_FEE_MISMATCH"] == 7
    assert summary.snapshot.batch_date == "2025-06-10"
    assert summary.snapshot.source == "fixture:recon_cases.yaml"

    opened = case_list(fixture_tools, "OPEN")
    assert opened.filter == "OPEN"
    assert opened.count == 11
    assert all(row.status != "MATCHED" for row in opened.cases)
    mags = [abs(row.variance_paise or 0) for row in opened.cases]
    assert mags == sorted(mags, reverse=True)

    every = case_list(fixture_tools, "ALL")
    assert every.count == 41

    fee = case_list(fixture_tools, "EXCEPTION_FEE_MISMATCH")
    assert fee.count == 7
    assert {row.status for row in fee.cases} == {"EXCEPTION_FEE_MISMATCH"}

    with pytest.raises(ValueError, match="unknown status filter"):
        case_list(fixture_tools, "NOPE")


def test_summary_endpoint(live_server, caplog):
    caplog.set_level(logging.INFO, logger="src.agent.workspace")
    status, headers, body = _json(live_server, "GET", "/api/summary")
    assert status == 200
    assert headers["Content-Type"] == "application/json; charset=utf-8"
    assert headers["X-Content-Type-Options"] == "nosniff"
    assert headers["Referrer-Policy"] == "no-referrer"
    assert headers["Cache-Control"] == "no-store"
    assert body["total"] == 41
    assert body["matched"] == 30
    assert body["open_count"] == 11
    assert body["snapshot"]["snapshot_id"].startswith("snap_")
    assert body["status_counts"]["EXCEPTION_REVERSAL"] == 1
    assert "GET /api/summary" in caplog.text


def test_cases_listing_filters(live_server):
    status, _headers, body = _json(live_server, "GET", "/api/cases")
    assert status == 200
    assert body["filter"] == "OPEN"
    assert body["count"] == 11
    assert all(row["status"] != "MATCHED" for row in body["cases"])

    status, _headers, body = _json(live_server, "GET", "/api/cases?status=ALL")
    assert status == 200
    assert body["count"] == 41

    status, _headers, body = _json(live_server, "GET", "/api/cases?status=exception_fee_mismatch")
    assert status == 200
    assert body["filter"] == "EXCEPTION_FEE_MISMATCH"
    assert body["count"] == 7

    status, _headers, body = _json(live_server, "GET", "/api/cases?status=")
    assert status == 200
    assert body["filter"] == "OPEN"
    assert body["count"] == 11

    status, _headers, body = _json(live_server, "GET", "/api/cases?status=%20%20")
    assert status == 200
    assert body["filter"] == "OPEN"

    status, _headers, body = _json(live_server, "GET", "/api/cases?status=BOGUS")
    assert status == 400
    assert "unknown status filter: BOGUS" in body["error"]


def test_case_detail_and_errors(live_server, fixture_snapshot):
    status, _headers, body = _json(live_server, "GET", "/api/cases/a_cc")
    assert status == 200
    assert body["snapshot"]["snapshot_id"] == fixture_snapshot.meta.snapshot_id
    assert body["case"]["txn_id"] == "a_cc"
    assert body["summary"]["status"] == "MATCHED"
    assert body["fee_quote"]["net_paise"] == 97640
    assert body["fee_quote"]["fee_paise"] == 2360
    assert body["variance_paise"] == 0
    assert body["within_tolerance"] is True
    assert body["dossier"]["composer"] == "deterministic"
    assert body["dossier"]["confidence"] == "high"
    assert body["verification"] == {"ok": True, "errors": []}
    assert [item["ref_id"] for item in body["evidence"]][:2] == [
        "snapshot:a_cc",
        "webhook:a_cc",
    ]
    assert body["tool_trace"][0].startswith("get_transaction(a_cc)")

    status, _headers, body = _json(live_server, "GET", "/api/cases/nope")
    assert status == 404
    assert body == {"error": "unknown transaction: nope"}

    status, _headers, body = _json(live_server, "GET", "/api/cases/")
    assert status == 400
    assert body == {"error": "transaction id is required"}

    status, _headers, body = _json(live_server, "GET", "/api/cases/a%2Fb")
    assert status == 400
    assert body == {"error": "transaction id is required"}

    status, _headers, body = _json(live_server, "GET", "/api/other")
    assert status == 404
    assert body == {"error": "not found"}

    status, _headers, body = _json(live_server, "GET", "/api/cases")
    assert status == 200
    assert body["filter"] == "OPEN"


def test_static_assets_and_security_headers(live_server):
    status, headers, payload = _request(live_server, "GET", "/")
    assert status == 200
    assert headers["Content-Type"] == "text/html; charset=utf-8"
    assert headers["X-Content-Type-Options"] == "nosniff"
    assert headers["Referrer-Policy"] == "no-referrer"
    assert headers["Cache-Control"] == "no-store"
    csp = headers["Content-Security-Policy"]
    assert "default-src 'self'" in csp
    assert "script-src 'self'" in csp
    assert "style-src 'self'" in csp
    html = payload.decode("utf-8")
    assert "/styles.css" in html
    assert "/app.js" in html
    assert "READ ONLY" in html
    assert "<script>" not in html

    status, headers, payload = _request(live_server, "GET", "/index.html")
    assert status == 200
    assert headers["Content-Security-Policy"] == csp

    status, headers, payload = _request(live_server, "GET", "/styles.css")
    assert status == 200
    assert headers["Content-Type"] == "text/css; charset=utf-8"
    assert "Content-Security-Policy" not in headers
    assert b"--bg" in payload

    status, headers, payload = _request(live_server, "GET", "/app.js")
    assert status == 200
    assert headers["Content-Type"] == "text/javascript; charset=utf-8"
    script = payload.decode("utf-8")
    assert "textContent" in script
    assert "innerHTML" not in script

    status, _headers, payload = _request(live_server, "GET", "/favicon.ico")
    assert status == 204
    assert payload == b""

    for missing in ("/nope", "/../src/agent/workspace.py", "/static/index.html"):
        status, _headers, body = _json(live_server, "GET", missing)
        assert status == 404
        assert body == {"error": "not found"}


def test_missing_static_file_returns_json_404(live_server, tmp_path, monkeypatch):
    monkeypatch.setattr(live_server, "static_dir", tmp_path)
    status, _headers, body = _json(live_server, "GET", "/")
    assert status == 404
    assert body == {"error": "static asset missing"}


def test_write_methods_rejected(live_server):
    for method in ("POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"):
        status, headers, payload = _request(live_server, method, "/api/summary", body=b"{}")
        assert status == 405, method
        assert headers["Allow"] == "GET"
        if method != "HEAD":
            assert json.loads(payload.decode("utf-8")) == {
                "error": "read-only workspace: only GET is allowed"
            }
        else:
            assert payload == b""


def test_unexpected_error_is_500_without_details(live_server, monkeypatch):
    def boom(_tools):
        raise RuntimeError("secret internal detail")

    monkeypatch.setattr(workspace, "workspace_summary", boom)
    status, _headers, body = _json(live_server, "GET", "/api/summary")
    assert status == 500
    assert body == {"error": "internal error"}


def test_broken_pipe_is_swallowed(live_server, monkeypatch):
    def drop(_tools):
        raise BrokenPipeError("client went away")

    monkeypatch.setattr(workspace, "workspace_summary", drop)
    with pytest.raises((http.client.RemoteDisconnected, ConnectionError)):
        _request(live_server, "GET", "/api/summary")
    monkeypatch.undo()
    status, _headers, body = _json(live_server, "GET", "/api/summary")
    assert status == 200
    assert body["total"] == 41


def test_make_server_variants():
    from_path = make_server(str(FIXTURE_PATH), port=0)
    try:
        assert from_path.server_address[0] == "127.0.0.1"
        assert from_path.tools.snapshot.meta.case_count == 41
        assert from_path.static_dir == workspace._STATIC_DIR
    finally:
        from_path.server_close()

    default_server = make_server(port=0)
    try:
        assert default_server.tools.snapshot.meta.case_count == 41
        assert default_server.tools.snapshot.meta.source == "fixture:recon_cases.yaml"
    finally:
        default_server.server_close()

    snapshot = load_snapshot(FIXTURE_PATH)
    from_snapshot = make_server(port=0, snapshot=snapshot)
    try:
        assert from_snapshot.tools.snapshot is snapshot
        assert from_snapshot.llm_config is None
    finally:
        from_snapshot.server_close()

    config = LlmConfig(base_url="http://x/v1", model="m")
    with_llm = make_server(port=0, snapshot=snapshot, llm_config=config)
    try:
        assert with_llm.llm_config is config
    finally:
        with_llm.server_close()


def test_case_detail_uses_llm_composer_when_configured(live_server, monkeypatch):
    calls = {}
    baseline = workspace.investigate_case(live_server.tools, "a_cc")

    def fake_investigate(tools, txn_id, config=None, client=None):
        calls["txn"] = txn_id
        calls["config"] = config
        calls["client"] = client
        return ComposeOutcome(investigation=baseline, tokens=9, used_llm=True)

    monkeypatch.setattr(workspace, "investigate_with_composer", fake_investigate)
    live_server.llm_config = LlmConfig(base_url="http://x/v1", model="m")
    status, _headers, body = _json(live_server, "GET", "/api/cases/a_cc")
    assert status == 200
    assert body["case"]["txn_id"] == "a_cc"
    assert calls["txn"] == "a_cc"
    assert calls["config"] is live_server.llm_config
    assert calls["client"] is None
