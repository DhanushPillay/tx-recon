"""Sync sql/questions/*.sql into Metabase native cards + rebuild the dashboard.

One command forever: card SQL always matches the committed files, so the
dashboard can never drift from the repo. Login via env (documented in
.env.example, values stay out of git):
  METABASE_URL, METABASE_USER, METABASE_PASSWORD, METABASE_DB_ID
Usage: python scripts/refresh_dashboard.py [--dashboard-id ID]
If --dashboard-id is omitted, the script reuses a dashboard named
DASHBOARD_NAME (creating it when none exists).
"""

import os
import sys
from pathlib import Path

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent

DASHBOARD_NAME = "tx-recon reconciliation"

DISP = {
    "kpi_match_rate": "scalar",
    "kpi_volume_rupees": "scalar",
    "kpi_at_risk_rupees": "scalar",
    "kpi_exception_count": "scalar",
    "dlq_depth": "scalar",
    "kpi_data_through": "scalar",
    "daily_match_rate": "line",
    "exception_mix": "pie",
    "merchant_risk": "bar",
    "instrument_quality": "bar",
    "volume_trend": "bar",
    "top_exceptions": "table",
    "dlq_recent": "table",
}

LAYOUT = {
    "kpi_match_rate": (0, 0, 4, 4),
    "kpi_volume_rupees": (0, 4, 4, 4),
    "kpi_at_risk_rupees": (0, 8, 4, 4),
    "kpi_exception_count": (0, 12, 4, 4),
    "dlq_depth": (0, 16, 4, 4),
    "kpi_data_through": (0, 20, 4, 4),
    "daily_match_rate": (4, 0, 12, 8),
    "exception_mix": (4, 12, 12, 8),
    "merchant_risk": (12, 0, 12, 8),
    "instrument_quality": (12, 12, 12, 8),
    "volume_trend": (20, 0, 24, 8),
    "top_exceptions": (28, 0, 12, 8),
    "dlq_recent": (28, 12, 12, 8),
}

TITLES = {
    "kpi_match_rate": "Match rate",
    "kpi_volume_rupees": "Gross volume",
    "kpi_at_risk_rupees": "At risk",
    "kpi_exception_count": "Exceptions",
    "dlq_depth": "DLQ depth",
    "kpi_data_through": "Data through",
    "daily_match_rate": "Match rate (rolling 90 days)",
    "exception_mix": "Exception mix",
    "merchant_risk": "Top merchants by at-risk value",
    "instrument_quality": "Match rate by instrument",
    "volume_trend": "Monthly volume",
    "top_exceptions": "Top exceptions",
    "dlq_recent": "Recent DLQ",
}

VIZ = {
    "kpi_match_rate": {
        "scalar.field": "match_rate",
        "column_settings": {'["name","match_rate"]': {"number_style": "percent", "decimals": 2}},
    },
    "kpi_volume_rupees": {
        "column_settings": {
            '["name","volume_rupees"]': {
                "currency": "INR",
                "number_style": "currency",
                "decimals": 0,
            }
        },
    },
    "kpi_at_risk_rupees": {
        "column_settings": {
            '["name","at_risk_rupees"]': {
                "currency": "INR",
                "number_style": "currency",
                "decimals": 0,
            }
        },
    },
    "kpi_exception_count": {
        "column_settings": {'["name","exceptions"]': {"number_style": "decimal", "decimals": 0}},
    },
    "dlq_depth": {},
    "kpi_data_through": {},
    "daily_match_rate": {
        "graph.metrics": ["match_rate_pct"],
        "graph.show_goal": True,
        "graph.goal_value": 85,
        "graph.goal_label": "SLO 85%",
        "graph.x_axis.title_text": "Day",
        "graph.y_axis.title_text": "Match rate (%)",
    },
    "exception_mix": {
        "pie.show_legend": True,
        "pie.show_total": True,
        "pie.percent_visibility": "legend",
        "graph.dimensions": ["status_group"],
        "graph.metrics": ["n"],
    },
    "merchant_risk": {
        "graph.orientation": "horizontal",
        "graph.metrics": ["at_risk_rupees"],
        "graph.dimensions": ["merchant_id"],
        "graph.show_values": True,
        "graph.x_axis.title_text": "At risk (INR)",
    },
    "instrument_quality": {
        "graph.metrics": ["match_rate_pct"],
        "graph.show_goal": True,
        "graph.goal_value": 85,
        "graph.goal_label": "SLO 85%",
        "graph.show_values": True,
        "graph.x_axis.title_text": "Instrument",
        "graph.y_axis.title_text": "Match rate (%)",
    },
    "volume_trend": {
        "stackable.stack_type": "stacked",
        "graph.metrics": ["matched_rupees", "exception_rupees"],
        "graph.dimensions": ["month"],
        "graph.x_axis.title_text": "Month",
        "graph.y_axis.title_text": "Volume (INR)",
    },
    "top_exceptions": {
        "table.columns": [
            {"name": "transaction_id"},
            {"name": "merchant_id"},
            {"name": "instrument_type"},
            {"name": "amount_rupees"},
            {"name": "reconciliation_status"},
            {"name": "timestamp_utc"},
            {"name": "bank_ref_id"},
        ]
    },
    "dlq_recent": {
        "table.columns": [
            {"name": "transaction_id"},
            {"name": "merchant_id"},
            {"name": "amount_rupees"},
            {"name": "timestamp_utc"},
            {"name": "payload_hash"},
        ]
    },
}

ORDER = [
    "kpi_match_rate",
    "kpi_volume_rupees",
    "kpi_at_risk_rupees",
    "kpi_exception_count",
    "dlq_depth",
    "kpi_data_through",
    "daily_match_rate",
    "exception_mix",
    "merchant_risk",
    "instrument_quality",
    "volume_trend",
    "top_exceptions",
    "dlq_recent",
]


def _dashboard_id() -> int | None:
    if "--dashboard-id" in sys.argv:
        i = sys.argv.index("--dashboard-id")
        if i + 1 >= len(sys.argv):
            raise SystemExit(
                "--dashboard-id needs a value: python scripts/refresh_dashboard.py --dashboard-id 12"
            )
        try:
            return int(sys.argv[i + 1])
        except ValueError:
            raise SystemExit(
                f"--dashboard-id must be an integer, got {sys.argv[i + 1]!r}"
            ) from None
    return None


def _require_env(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        raise SystemExit(f"{name} is not set; export it or put it in .env (see .env.example)")
    return value


def _ensure_dashboard(client, base, headers, db_id, name):
    r = client.get(f"{base}/api/search", headers=headers, params={"models": "dashboard", "q": name})
    r.raise_for_status()
    for c in r.json().get("data", []):
        if c.get("name") == name:
            return c["id"]
    body = {"name": name, "description": "tx-recon reconciliation overview"}
    r = client.post(f"{base}/api/dashboard", headers=headers, json=body, timeout=60)
    r.raise_for_status()
    return r.json()["id"]


def main() -> None:
    base = os.environ.get("METABASE_URL", "http://127.0.0.1:3001")
    db = int(os.environ.get("METABASE_DB_ID", "2"))
    dash = _dashboard_id()
    s = httpx.Client(timeout=60)
    login = s.post(
        f"{base}/api/session",
        json={
            "username": _require_env("METABASE_USER"),
            "password": _require_env("METABASE_PASSWORD"),
        },
    )
    login.raise_for_status()
    tok = login.json()["id"]
    h = {"X-Metabase-Session": tok}
    existing = {
        c["name"]: c["id"]
        for c in s.get(f"{base}/api/search", headers=h, params={"models": "card"}).json()["data"]
    }
    ids = {}
    for n in sorted(DISP):
        with open(REPO_ROOT / "sql" / "questions" / f"{n}.sql", encoding="utf-8") as fh:
            sql = fh.read()
        sql = sql.rstrip()
        if sql.endswith(";"):
            sql = sql[:-1]
        name = TITLES.get(n, n)
        body = {
            "name": name,
            "dataset_query": {"database": db, "type": "native", "native": {"query": sql}},
            "display": DISP[n],
            "visualization_settings": VIZ.get(n, {}),
        }
        if name in existing:
            cid = existing[name]
            resp = s.put(f"{base}/api/card/{cid}", headers=h, json=body, timeout=300)
        else:
            resp = s.post(f"{base}/api/card", headers=h, json=body, timeout=300)
        if resp.status_code >= 400:
            print(f"{n}: HTTP {resp.status_code} {resp.text[:300]}")
            raise SystemExit(1)
        cid = resp.json()["id"]
        back = s.get(f"{base}/api/card/{cid}", headers=h, timeout=120).json()
        assert back["dataset_query"]["native"]["query"] == sql, f"{n} drift!"
        ids[n] = cid
        print(f"{n} -> card {cid}")
    if dash is None:
        dash = _ensure_dashboard(s, base, h, db, DASHBOARD_NAME)
    cards = [
        {
            "id": -i,
            "card_id": ids[n],
            "row": LAYOUT[n][0],
            "col": LAYOUT[n][1],
            "size_x": LAYOUT[n][2],
            "size_y": LAYOUT[n][3],
            "series": [],
            "visualization_settings": {},
            "parameter_mappings": [],
        }
        for i, n in enumerate(ORDER, 1)
    ]
    r = s.put(f"{base}/api/dashboard/{dash}", headers=h, json={"dashcards": cards}, timeout=600)
    r.raise_for_status()
    print(f"dashboard {dash}: {len(r.json()['dashcards'])} cards")


if __name__ == "__main__":
    main()
