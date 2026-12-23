"""Export the tx-recon console seed.

Generates the fee-math parity fixture and resolved rate card from
config/fee_rates.yaml, and optionally a capped transaction export from the
Trino mart plus a demo settlement CSV whose rows reference that export.

The mart export must come from a run over synthetic data: the repo license
excludes redistribution of rows derived from upstream payment data.

Usage:
    python -m scripts.export_console_seed --out-dir console/seed \
        --fixtures-dir console/fixtures
    python -m scripts.export_console_seed --out-dir console/seed \
        --fixtures-dir console/fixtures --trino-url http://localhost:8082
"""

from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path

import httpx

from src.processing.fee_engine import FeeEngine, gst_pct_to_bps

INSTRUMENTS = [
    "UPI",
    "CREDIT_CARD",
    "DEBIT_CARD",
    "NETBANKING",
    "WALLET",
    "INTERNATIONAL",
]
AMOUNTS = [0, 1, 99, 5000, 100000, 123457, 999999999]
MART_COLUMNS = [
    "transaction_id",
    "amount_paise",
    "merchant_id",
    "instrument_type",
    "gateway_status",
    "status",
    "bank_ref_id",
    "transacted_at",
    "matched_amount_paise",
]
SETTLEMENT_HEADER = [
    "bank_ref_id",
    "transaction_id",
    "settled_amount_paise",
    "settlement_date",
    "instrument_type",
    "merchant_id",
    "fee_paise",
    "gst_paise",
    "settlement_id",
    "utr",
    "currency",
    "gross_amount_paise",
]
KNOWN_STATUSES = {
    "MATCHED",
    "EXCEPTION_FEE_MISMATCH",
    "EXCEPTION_MISSING_WEBHOOK",
    "EXCEPTION_MISSING_BANK_STATEMENT",
    "EXCEPTION_DUPLICATE_SETTLEMENT",
    "EXCEPTION_DUPLICATE_WEBHOOK",
    "EXCEPTION_INVALID",
    "EXCEPTION_CURRENCY_MISMATCH",
    "EXCEPTION_LATE_UNRESOLVED",
    "EXCEPTION_REVERSAL",
    "PENDING_RECONCILIATION",
}
_HEADERS = {"X-Trino-User": "console-export", "X-Trino-Catalog": "nessie", "X-Trino-Schema": "db"}


def build_fee_cases(engine: FeeEngine) -> list[dict]:
    """Fee-math cases the Dart console must reproduce exactly."""
    cases = []
    for instrument in INSTRUMENTS:
        rate = engine.get_rate(instrument)
        gst_bps = gst_pct_to_bps(rate.get("gst_on_mdr", engine.default_gst_pct))
        for amount in AMOUNTS:
            result = engine.compute_fee(amount, instrument)
            cases.append(
                {
                    "instrumentType": instrument,
                    "amountPaise": amount,
                    "mdrBps": result.rate_bps,
                    "gstBps": gst_bps,
                    "feePaise": result.fee_paise,
                    "gstPaise": result.gst_paise,
                    "netPaise": result.net_paise,
                }
            )
    return cases


def build_rate_card(engine: FeeEngine) -> dict:
    """Resolved rates per instrument and merchant, as used by the demo matcher."""
    instruments = {}
    for instrument in INSTRUMENTS:
        rate = engine.get_rate(instrument)
        instruments[instrument] = {
            "mdrBps": int(rate.get("mdr_rate_bps", engine.default_mdr_bps)),
            "gstBps": gst_pct_to_bps(rate.get("gst_on_mdr", engine.default_gst_pct)),
            "tolerancePaise": int(rate.get("tolerance_paise", 1)),
        }
    merchants: dict[str, dict] = {}
    for merchant_id in engine.config.get("merchants", {}):
        for instrument in INSTRUMENTS:
            rate = engine.get_rate(instrument, merchant_id)
            merchants[f"{merchant_id}/{instrument}"] = {
                "mdrBps": int(rate.get("mdr_rate_bps", engine.default_mdr_bps)),
                "gstBps": gst_pct_to_bps(rate.get("gst_on_mdr", engine.default_gst_pct)),
                "tolerancePaise": int(rate.get("tolerance_paise", 1)),
            }
    return {
        "version": engine.config_version,
        "defaultTolerancePaise": engine.default_tolerance_paise,
        "instruments": instruments,
        "merchants": merchants,
    }


def run_trino(trino_url: str, sql: str, timeout_s: int = 120) -> list[list]:
    """POST one statement and follow nextUri until it finishes."""
    with httpx.Client(timeout=30) as client:
        info = client.post(f"{trino_url}/v1/statement", headers=_HEADERS, content=sql).json()
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            if "error" in info:
                raise RuntimeError(f"trino failed {sql!r}: {info['error']}")
            if "data" in info:
                return info["data"]
            if info.get("stats", {}).get("state") == "FINISHED" or "nextUri" not in info:
                return []
            time.sleep(1)
            info = client.get(info["nextUri"]).json()
    raise RuntimeError(f"trino timed out on {sql!r}")


def fetch_mart_rows(trino_url: str, limit: int) -> list[dict]:
    sql = (
        f"SELECT {', '.join(MART_COLUMNS)} "  # noqa: S608 - constants and an int
        f"FROM nessie.db.fact_reconciliation LIMIT {int(limit)}"
    )
    return [dict(zip(MART_COLUMNS, row, strict=True)) for row in run_trino(trino_url, sql)]


def build_seed(mart_rows: list[dict], engine: FeeEngine) -> list[dict]:
    """Enrich mart rows with the fee breakdown the console displays."""
    seed = []
    for row in mart_rows:
        amount = int(row["amount_paise"])
        instrument = row.get("instrument_type") or "UPI"
        result = engine.compute_fee(amount, instrument, row.get("merchant_id"))
        status = row.get("status") or "PENDING_RECONCILIATION"
        settled = row.get("matched_amount_paise")
        seed.append(
            {
                "txnId": row["transaction_id"],
                "amountPaise": amount,
                "feePaise": result.fee_paise,
                "gstPaise": result.gst_paise,
                "netPaise": result.net_paise,
                "settledPaise": int(settled) if settled is not None else None,
                "currency": "INR",
                "status": status if status in KNOWN_STATUSES else "PENDING_RECONCILIATION",
                "merchantId": row.get("merchant_id") or "unknown",
                "instrumentType": instrument,
                "bankRefId": row.get("bank_ref_id"),
                "transactedAt": row.get("transacted_at"),
                "isDemo": False,
            }
        )
    return seed


def build_summary(seed: list[dict]) -> dict:
    """Mirror sql/questions/kpi_match_rate.sql: PENDING rows are out of the rate."""
    matched = sum(1 for r in seed if r["status"] == "MATCHED")
    exceptions = sum(1 for r in seed if r["status"].startswith("EXCEPTION_"))
    resolved = matched + exceptions
    residual = sum(
        abs(r["amountPaise"] - (r["settledPaise"] or 0))
        for r in seed
        if r["status"].startswith("EXCEPTION_")
    )
    return {
        "matched": matched,
        "exceptions": exceptions,
        "matchRate": round(matched / resolved, 4) if resolved else 0.0,
        "residualPaise": residual,
    }


def build_demo_csv(seed: list[dict]) -> list[list]:
    """Settlement rows over seeded transactions, with injected faults."""
    usable = [r for r in seed if r["status"] in ("MATCHED", "EXCEPTION_FEE_MISMATCH")][:3]
    if len(usable) < 2:
        return []
    rows = []
    for i, r in enumerate(usable):
        settled = r["netPaise"] + (500 if i == 1 else 0)
        rows.append(
            [
                r["bankRefId"] or f"DEMO-BANK-{i}",
                r["txnId"],
                settled,
                "2026-12-20",
                r["instrumentType"],
                r["merchantId"],
                r["feePaise"] - r["gstPaise"],
                r["gstPaise"],
                f"SETTLE-DEMO-{i}",
                f"UTR-DEMO-{i}",
                "INR",
                r["amountPaise"],
            ]
        )
    first = rows[0]
    rows.append(
        [
            first[0],
            first[1],
            first[2],
            first[3],
            first[4],
            first[5],
            first[6],
            first[7],
            "SETTLE-DEMO-DUP",
            "UTR-DEMO-DUP",
            "INR",
            first[11],
        ]
    )
    rows.append(
        [
            "DEMO-BANK-USD",
            "TXN-DOES-NOT-EXIST",
            1000,
            "2026-12-20",
            "UPI",
            first[5],
            0,
            0,
            "SETTLE-DEMO-USD",
            "UTR-DEMO-USD",
            "USD",
            1000,
        ]
    )
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("console/seed"),
        help="directory for transactions.json, summary.json and rate_card.json",
    )
    parser.add_argument(
        "--fixtures-dir",
        type=Path,
        default=Path("console/fixtures"),
        help="directory for fee_cases.json and demo_settlement.csv",
    )
    parser.add_argument(
        "--trino-url", default=None, help="Trino base URL; enables the mart transaction export"
    )
    parser.add_argument("--limit", type=int, default=2000, help="maximum mart rows to export")
    args = parser.parse_args()

    engine = FeeEngine()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    args.fixtures_dir.mkdir(parents=True, exist_ok=True)

    fee_cases = build_fee_cases(engine)
    (args.fixtures_dir / "fee_cases.json").write_text(json.dumps(fee_cases, indent=2) + "\n")
    print(f"fee cases: {len(fee_cases)} -> {args.fixtures_dir / 'fee_cases.json'}")

    rate_card = build_rate_card(engine)
    (args.out_dir / "rate_card.json").write_text(json.dumps(rate_card, indent=2) + "\n")
    print(f"rate card: {rate_card['version']} -> {args.out_dir / 'rate_card.json'}")

    if not args.trino_url:
        print("no --trino-url: skipping mart export")
        return

    mart_rows = fetch_mart_rows(args.trino_url, args.limit)
    seed = build_seed(mart_rows, engine)
    summary = build_summary(seed)
    (args.out_dir / "transactions.json").write_text(json.dumps(seed, indent=2) + "\n")
    (args.out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"transactions: {len(seed)} -> {args.out_dir / 'transactions.json'}")
    print(f"summary: {summary}")

    demo_rows = build_demo_csv(seed)
    if demo_rows:
        path = args.fixtures_dir / "demo_settlement.csv"
        with open(path, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(SETTLEMENT_HEADER)
            writer.writerows(demo_rows)
        print(f"demo settlement csv: {len(demo_rows)} rows -> {path}")


if __name__ == "__main__":
    main()
