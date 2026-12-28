from __future__ import annotations

import http.client


def _get(server, path: str):
    host, port = server.server_address[:2]
    conn = http.client.HTTPConnection(str(host), port, timeout=5)
    try:
        conn.request("GET", path, headers={"Accept": "application/json"})
        response = conn.getresponse()
        payload = response.read()
        headers = dict(response.getheaders())
        return response.status, headers, payload
    finally:
        conn.close()


def _json(server, path: str):
    status, headers, payload = _get(server, path)
    return status, headers, payload.decode("utf-8")


def test_priority_endpoint_filters_and_errors(live_server):
    status, headers, body = _json(live_server, "/api/priority")
    assert status == 200
    data = __import__("json").loads(body)
    assert data["filter"] == "OPEN"
    assert data["count"] == 11
    assert data["policy"] == "deterministic-priority-v1"
    assert data["cases"][0]["txn_id"] == "d_upi_fee"
    assert data["cases"][0]["band"] == "P1"
    assert data["cases"][0]["score"] == 85

    status, _, body = _json(live_server, "/api/priority?limit=2")
    assert status == 200
    limited = __import__("json").loads(body)
    assert limited["count"] == 2
    assert len(limited["cases"]) == 2

    status, _, body = _json(live_server, "/api/priority?status=all")
    assert status == 200
    assert __import__("json").loads(body)["count"] == 41

    status, _, body = _json(live_server, "/api/priority?status=&limit=")
    assert status == 200
    assert __import__("json").loads(body)["filter"] == "OPEN"

    for path in (
        "/api/priority?status=bogus",
        "/api/priority?limit=abc",
        "/api/priority?limit=0",
        "/api/priority?limit=-3",
    ):
        status, _, body = _json(live_server, path)
        assert status == 400, path
        assert "error" in __import__("json").loads(body)


def test_shadow_endpoint_filters_and_errors(live_server):
    status, _, body = _json(live_server, "/api/shadow")
    assert status == 200
    data = __import__("json").loads(body)
    assert data["open_cases"] == 11
    assert data["pairs_scanned"] == 90
    assert data["threshold_bps"] == 7000
    assert data["count"] == 25
    assert len(data["proposals"]) == 25

    status, _, body = _json(live_server, "/api/shadow?threshold_bps=9000&limit=2")
    assert status == 200
    limited = __import__("json").loads(body)
    assert limited["threshold_bps"] == 9000
    assert limited["count"] == 2
    assert len(limited["proposals"]) == 2

    status, _, body = _json(live_server, "/api/shadow?threshold_bps=&limit=")
    assert status == 200
    assert __import__("json").loads(body)["count"] == 25

    for path in (
        "/api/shadow?threshold_bps=abc",
        "/api/shadow?threshold_bps=-1",
        "/api/shadow?threshold_bps=10001",
        "/api/shadow?limit=abc",
        "/api/shadow?limit=0",
    ):
        status, _, body = _json(live_server, path)
        assert status == 400, path
        assert "error" in __import__("json").loads(body)


def test_priority_endpoint_remains_read_only(live_server):
    host, port = live_server.server_address[:2]
    conn = http.client.HTTPConnection(str(host), port, timeout=5)
    try:
        conn.request("POST", "/api/priority")
        response = conn.getresponse()
        body = response.read()
        assert response.status == 405
        assert response.getheader("Allow") == "GET"
        assert body == b'{"error": "read-only workspace: only GET is allowed"}'
    finally:
        conn.close()
