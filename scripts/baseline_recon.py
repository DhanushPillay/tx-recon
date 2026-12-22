"""In-memory polars baseline for the same reconciliation the Spark MERGE does.

Scope is deliberately narrow: fold settlements (redelivery dedup, then sum
instalments per transaction, mirroring reconcile.fold_settlements), left join
gateway hooks, recompute the expected net with the repo's own FeeEngine rate
lookup, and classify MATCHED / EXCEPTION_FEE_MISMATCH / EXCEPTION_MISSING_WEBHOOK.
No Iceberg write, no idempotent upsert, no WAP gate: that difference is the
point of the comparison. Timing covers the classify step only (CSV read timed
separately); report median of reps.

Usage: .venv\\Scripts\\python.exe -m scripts.baseline_recon [--sizes 10000,1000000]
"""

import argparse
import json
import os
import statistics
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_SETTLEMENT = os.path.join(ROOT, "data", "samples", "real_10k_settlement.csv")
DEFAULT_HOOKS = os.path.join(ROOT, "data", "samples", "real_10k_hooks.csv")
BANKEXP = os.path.join(ROOT, "results", "bank_leg_experiment.json")
OUT_PATH = os.path.join(ROOT, "results", "baseline_polars.json")


def bps_amount(amount, bps):
    """Vectorised twin of fee_engine.bps_amount (ties away from zero)."""
    import polars as pl

    num = amount * bps
    return pl.when(num < 0).then(-((-num + 5000) // 10000)).otherwise((num + 5000) // 10000)


def rate_lookup(folded_distinct):
    """(instrument, merchant, date) -> (mdr_bps, gst_bps, tolerance) via FeeEngine."""
    from src.processing.fee_engine import FeeEngine, gst_pct_to_bps

    engine = FeeEngine()
    combos = folded_distinct.select(["instrument_type", "merchant_id", "settlement_date"]).unique()
    rows = []
    for r in combos.iter_rows(named=True):
        rate = engine.get_rate_for_date(
            r["instrument_type"], r["merchant_id"], r["settlement_date"]
        )
        rows.append(
            {
                **r,
                "mdr_bps": int(rate.get("mdr_rate_bps", 150)),
                "gst_bps": gst_pct_to_bps(rate.get("gst_on_mdr", 18.0)),
                "tolerance_paise": int(rate.get("tolerance_paise", 1)),
            }
        )
    import polars as pl

    return pl.DataFrame(rows)


def classify(settlement_path: str, hooks_path: str, size: int | None) -> dict:
    import polars as pl

    settlement = pl.read_csv(settlement_path, n_rows=size) if size else pl.read_csv(settlement_path)
    t0 = time.perf_counter()
    deduped = settlement.unique(
        subset=["transaction_id", "settled_amount_paise", "settlement_date", "bank_ref_id"]
    )
    folded = deduped.group_by("transaction_id").agg(
        pl.col("settled_amount_paise").sum().alias("settled_amount_paise"),
        pl.col("settlement_date").max().alias("settlement_date"),
        pl.col("instrument_type").first().alias("instrument_type"),
        pl.col("merchant_id").first().alias("merchant_id"),
    )
    hooks = pl.read_csv(hooks_path).unique(subset=["transaction_id"], keep="first")
    rates = rate_lookup(
        folded.select(["instrument_type", "merchant_id", "settlement_date"]).unique()
    )
    joined = (
        folded.join(
            hooks.select(["transaction_id", "amount_paise"]), on="transaction_id", how="left"
        )
        .join(rates, on=["instrument_type", "merchant_id", "settlement_date"], how="left")
        .with_columns(
            fee=bps_amount(pl.col("amount_paise"), pl.col("mdr_bps")),
        )
        .with_columns(
            pl.when(pl.col("gst_bps") > 0)
            .then(bps_amount(pl.col("fee"), pl.col("gst_bps")))
            .otherwise(0)
            .alias("gst_paise")
        )
        .with_columns(
            (pl.col("amount_paise") - pl.col("fee") - pl.col("gst_paise")).alias("expected_net")
        )
        .select(
            pl.when(pl.col("amount_paise").is_null())
            .then(pl.lit("EXCEPTION_MISSING_WEBHOOK"))
            .when(
                (pl.col("expected_net") - pl.col("settled_amount_paise")).abs()
                <= pl.col("tolerance_paise")
            )
            .then(pl.lit("MATCHED"))
            .otherwise(pl.lit("EXCEPTION_FEE_MISMATCH"))
            .alias("status")
        )
        .group_by("status")
        .len()
    )
    counts = {r["status"]: r["len"] for r in joined.iter_rows(named=True)}
    elapsed = time.perf_counter() - t0
    return {"rows_in": settlement.height, "folded": folded.height, "elapsed_s": elapsed, **counts}


def main() -> dict:
    ap = argparse.ArgumentParser()
    ap.add_argument("--settlement", default=DEFAULT_SETTLEMENT)
    ap.add_argument("--hooks", default=DEFAULT_HOOKS)
    ap.add_argument("--sizes", default="10000")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--out", default=OUT_PATH)
    args = ap.parse_args()

    results = {}
    for size in [int(s) for s in args.sizes.split(",") if s.strip()]:
        runs = [classify(args.settlement, args.hooks, size) for _ in range(args.reps)]
        med = statistics.median(r["elapsed_s"] for r in runs)
        first = runs[0]
        results[str(size)] = {
            "rows_in": first["rows_in"],
            "folded": first["folded"],
            "median_classify_s": med,
            "rows_per_s": first["folded"] / med if med else None,
            "MATCHED": first.get("MATCHED", 0),
            "EXCEPTION_FEE_MISMATCH": first.get("EXCEPTION_FEE_MISMATCH", 0),
            "EXCEPTION_MISSING_WEBHOOK": first.get("EXCEPTION_MISSING_WEBHOOK", 0),
        }
        print(size, results[str(size)])

    if os.path.exists(BANKEXP):
        with open(BANKEXP, encoding="utf-8") as fh:
            bankexp = json.load(fh)["run_a_no_bank"]
        sample = results.get("10000")
        if sample:
            for key in ("MATCHED", "EXCEPTION_FEE_MISMATCH", "EXCEPTION_MISSING_WEBHOOK"):
                expected = bankexp.get(f"batch_{key}")
                assert sample[key] == expected, (
                    f"parity {key}: baseline {sample[key]} != MERGE {expected}"
                )
            print("parity vs bank-leg run A: OK")

    out = {"engine": "polars", "results": results}
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, sort_keys=True)
    return out


if __name__ == "__main__":
    main()
