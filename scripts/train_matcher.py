"""Phase 3: train/calibrate the logistic promotion scorer, kill-gate it.

Mandatory protocol order (never tune on test seeds):
  1. train on seeds 1-3 (realistic profile, --n per seed, default 20000)
  2. choose tau_auto/margin_delta on dev seed 4 ONLY, for both the logistic
     scorer and the hand-weighted rules scorer, targeting auto precision
     >= 99.9% under the stricter of the two false-match definitions below
  3. freeze coefficients + thresholds to the coeffs JSON
  4. evaluate held-out seeds 5-7 (+ unseen-merchant seed 8) exactly once

Pre-registered kill gate (defined here, before any held-out run): at the
same target precision 0.999, on the pooled held-out population (seeds 5-7
plus the unseen-merchant seed 8), if logistic promotion recall <= rules
promotion recall, the gate TRIGGERS: do not enable logistic in the
pipeline; the recommendation becomes a benchmark-only pivot. Per-population
sub-verdicts (seeds 5-7 only, unseen only) are reported alongside.

Definitions (candidate/promotion level, mirroring scorer.py's names):
  precision                  tp / (tp + fp) over auto promotions (top row
                             per settlement decided auto by decide())
  false_match_rate           fp / (tp + fp)  (= 1 - precision)
  false_promotion_rate       fp / (fp + tn) over truth-nonmatched
                             *candidate rows* (fp + tn = all negative rows)
  recall                     tp / promotable settlements (settlements with
                             >= 1 positive candidate row)
Threshold search picks the stricter constraint: auto sets must satisfy
BOTH false-match rates <= 0.1%. Ties break by (more tp, fewer fp, higher
tau_auto, higher margin_delta).

Harness caveats:
  - Webhook views are populated with provider/utr/currency/timestamp_utc
    reconstructed from generator rows (provider/utr live on truth/settlement
    rows). Production webhook rows have NULL provider/utr until producers
    populate them (see promotion.py), so harness candidate counts are an
    upper bound on what production blocking would surface today.
  - Settlements are folded per transaction (split instalments summed) and
    schema-drifted rows dropped, mirroring the folded bank_settlements view
    promotion.py feeds the matcher.
  - Labels: a candidate pair is positive iff (settlement_transaction_id,
    webhook_transaction_id) equals (true_transaction_id,
    observed_webhook_id) of the same truth row. observed_settlement_id is
    the settlement_id (set_tx_...), not a transaction_id, so the settlement
    side is matched via the truth row's true_transaction_id -- the tx whose
    first settlement row carries that settlement_id. F3/F5 rows (no webhook)
    therefore contribute only negative candidates.
  - The candidate population includes exact-id pairs that production would
    already have matched and excluded; promotion metrics here are
    candidate-ranking metrics over all candidates, with per-fault recall
    reported so the F1/F2 (typo/truncation) subset stays visible.
  - sklearn is not installed in the project venv, so logistic regression is
    a small numpy full-batch gradient descent (L2), no new dependencies.

Logistic replaces only the ranking score: decide()'s hard guards (currency
mismatch, zero cards within tolerance), mutual-best and margin logic are
unchanged and gate every auto promotion for both scorers.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
from pathlib import Path

import numpy as np

from src.benchmark.generator import BenchmarkConfig, generate_dataset
from src.benchmark.scorer import metrics as scorer_metrics
from src.benchmark.scorer import predict_statuses
from src.processing.matcher import (
    LOGISTIC_FEATURES,
    MatcherConfig,
    candidate_pairs_sql,
    decide,
    score_candidates,
)

TRAIN_SEEDS = (1, 2, 3)
DEV_SEED = 4
HELDOUT_SEEDS = (5, 6, 7)
UNSEEN_SEED = 8
UNSEEN_MERCHANTS = tuple(f"merch_{i}" for i in range(201, 209))
TARGET_PRECISION = 0.999
TOLERANCE_PAISE = 1
WIDE_BAND_PAISE = 1000
RULES_DEFAULT_TAU = 0.85
RULES_DEFAULT_MARGIN = 0.10
DELTA_GRID = (0.0, 0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.3, 0.5)
LEARNING_RATE = 0.5
EPOCHS = 2000
L2_REG = 0.01
SETTLEMENT_VIEW = "phase3_settlements"
WEBHOOK_VIEW = "phase3_webhooks"
LABEL_DEFINITION = (
    "positive iff (settlement_transaction_id, webhook_transaction_id) == "
    "(true_transaction_id, observed_webhook_id) of the same truth row; "
    "observed_settlement_id is the settlement_id (set_tx_...), so the "
    "settlement side matches via true_transaction_id"
)
PROTOCOL = (
    "train seeds 1-3 -> thresholds on dev seed 4 only -> freeze JSON -> "
    "held-out seeds 5-7 + unseen-merchant seed 8 evaluated once after freeze"
)


def _spark_session(master: str):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master(master)
        .appName("TxRecon-MatcherPhase3")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.python.worker.reuse", "true")
        .getOrCreate()
    )


def _is_int_amount(value: object) -> bool:
    try:
        int(str(value))
    except ValueError:
        return False
    return True


def _fold_settlements(ds: dict) -> list[dict]:
    """One row per transaction: split instalments summed, drifted dropped."""
    groups: dict[str, list[dict]] = {}
    for row in ds["settlements"]:
        groups.setdefault(row["transaction_id"], []).append(row)
    folded = []
    for tx, rows in groups.items():
        if any(not _is_int_amount(r["settled_amount_paise"]) for r in rows):
            continue  # schema-drifted: quarantined upstream, never a candidate
        first = rows[0]
        folded.append(
            {
                "transaction_id": tx,
                "settled_amount_paise": sum(int(r["settled_amount_paise"]) for r in rows),
                "settlement_date": max(str(r["settlement_date"]) for r in rows),
                "instrument_type": first["instrument_type"],
                "merchant_id": first["merchant_id"],
                "currency": first["currency"],
                "provider": first["provider"],
                "utr": first["utr"],
            }
        )
    return folded


def _webhook_view_rows(ds: dict) -> list[dict]:
    """Generator webhook rows plus producer columns, aligned in emission order."""
    utr_by_true: dict[str, str] = {}
    for row in ds["settlements"]:
        utr_by_true.setdefault(row["transaction_id"], row["utr"])
    out: list[dict] = []
    idx = 0
    for truth in ds["truth"]:
        if not truth["observed_webhook_id"]:
            continue
        copies = 2 if truth["fault_type"] == "F6_duplicate_redelivery" else 1
        for _ in range(copies):
            if idx >= len(ds["webhooks"]):
                raise RuntimeError("webhook rows exhausted while aligning to truth")
            hook = ds["webhooks"][idx]
            idx += 1
            if (
                hook["transaction_id"] != truth["observed_webhook_id"]
                or hook["merchant_id"] != truth["merchant_id"]
                or int(hook["amount_paise"]) != int(truth["gross_paise"])
                or hook["day"] != truth["webhook_date"]
            ):
                raise RuntimeError(f"webhook/truth alignment broke at {truth['truth_id']}")
            out.append(
                {
                    "transaction_id": hook["transaction_id"],
                    "amount_paise": int(hook["amount_paise"]),
                    "timestamp_utc": f"{hook['day']}T00:00:00",
                    "merchant_id": hook["merchant_id"],
                    "instrument_type": hook["instrument_type"],
                    "currency": truth["currency"],
                    "provider": truth["provider"],
                    "utr": utr_by_true[truth["true_transaction_id"]],
                }
            )
    if idx != len(ds["webhooks"]):
        raise RuntimeError(f"aligned {idx} of {len(ds['webhooks'])} webhook rows")
    return out


def collect_candidates(spark, config: BenchmarkConfig):
    """Generate one dataset, run candidate_pairs_sql on temp views, label rows."""
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    ds = generate_dataset(config)
    settlements = _fold_settlements(ds)
    webhooks = _webhook_view_rows(ds)
    settlement_schema = StructType(
        [
            StructField("transaction_id", StringType()),
            StructField("settled_amount_paise", LongType()),
            StructField("settlement_date", StringType()),
            StructField("instrument_type", StringType()),
            StructField("merchant_id", StringType()),
            StructField("currency", StringType()),
            StructField("provider", StringType()),
            StructField("utr", StringType()),
        ]
    )
    webhook_schema = StructType(
        [
            StructField("transaction_id", StringType()),
            StructField("amount_paise", LongType()),
            StructField("timestamp_utc", StringType()),
            StructField("merchant_id", StringType()),
            StructField("instrument_type", StringType()),
            StructField("currency", StringType()),
            StructField("provider", StringType()),
            StructField("utr", StringType()),
        ]
    )
    spark.createDataFrame(
        [
            (
                r["transaction_id"],
                r["settled_amount_paise"],
                r["settlement_date"],
                r["instrument_type"],
                r["merchant_id"],
                r["currency"],
                r["provider"],
                r["utr"],
            )
            for r in settlements
        ],
        schema=settlement_schema,
    ).createOrReplaceTempView(SETTLEMENT_VIEW)
    spark.createDataFrame(
        [
            (
                r["transaction_id"],
                r["amount_paise"],
                r["timestamp_utc"],
                r["merchant_id"],
                r["instrument_type"],
                r["currency"],
                r["provider"],
                r["utr"],
            )
            for r in webhooks
        ],
        schema=webhook_schema,
    ).createOrReplaceTempView(WEBHOOK_VIEW)
    sql = candidate_pairs_sql(
        SETTLEMENT_VIEW,
        WEBHOOK_VIEW,
        batch_date=config.batch_date,
        tolerance_paise=config.tolerance_paise,
        wide_band_paise=WIDE_BAND_PAISE,
    )
    positive_pairs = {
        (t["true_transaction_id"], t["observed_webhook_id"])
        for t in ds["truth"]
        if t["observed_webhook_id"]
    }
    fault_by_tx = {t["true_transaction_id"]: t["fault_type"] for t in ds["truth"]}
    rows = []
    for raw in spark.sql(sql).collect():
        row = raw.asDict()
        pair = (str(row["settlement_transaction_id"]), str(row["webhook_transaction_id"]))
        row["label"] = 1 if pair in positive_pairs else 0
        row["fault_type"] = fault_by_tx.get(pair[0], "")
        rows.append(row)
    rows.sort(
        key=lambda r: (
            str(r["settlement_transaction_id"]),
            str(r["webhook_transaction_id"]),
            float(r["residual_paise_best"] or 0),
            float(r["residual_bps_best"] or 0),
        )
    )
    return rows, ds


def _raw_matrix(rows: list[dict], features) -> np.ndarray:
    matrix = np.full((len(rows), len(features)), np.nan, dtype=float)
    for j, feat in enumerate(features):
        for i, row in enumerate(rows):
            value = row.get(feat)
            if value is not None:
                with contextlib.suppress(TypeError, ValueError):
                    matrix[i, j] = float(value)  # type: ignore[arg-type]
    return matrix


def _sigmoid(z: np.ndarray) -> np.ndarray:
    out = np.empty_like(z, dtype=float)
    pos = z >= 0
    out[pos] = 1.0 / (1.0 + np.exp(-z[pos]))
    exp_z = np.exp(z[~pos])
    out[~pos] = exp_z / (1.0 + exp_z)
    return out


def fit_logistic(rows: list[dict]) -> tuple[dict, dict]:
    """Numpy full-batch GD logistic regression on standardized raw features."""
    features = list(LOGISTIC_FEATURES)
    x = _raw_matrix(rows, features)
    y = np.array([float(r["label"]) for r in rows], dtype=float)
    means = np.nanmean(x, axis=0)
    stds = np.nanstd(x, axis=0)
    stds = np.where(stds > 0, stds, 1.0)  # constant features (e.g. currency_match)
    filled = np.where(np.isnan(x), means, x)
    zmat = (filled - means) / stds
    weights = np.zeros(len(features), dtype=float)
    intercept = 0.0
    n = len(y)
    for _ in range(EPOCHS):
        err = _sigmoid(zmat @ weights + intercept) - y
        weights -= LEARNING_RATE * (zmat.T @ err / n + L2_REG * weights)
        intercept -= LEARNING_RATE * float(err.mean())
    logits = zmat @ weights + intercept
    loss = float(np.mean(np.logaddexp(0.0, logits) - y * logits) + 0.5 * L2_REG * weights @ weights)
    coeffs = {
        "intercept": float(intercept),
        "feature_order": features,
        "coefficients": {f: float(w) for f, w in zip(features, weights, strict=True)},
        "means": {f: float(m) for f, m in zip(features, means, strict=True)},
        "stds": {f: float(s) for f, s in zip(features, stds, strict=True)},
    }
    info = {
        "implementation": "numpy gradient descent (sklearn not in venv)",
        "epochs": EPOCHS,
        "learning_rate": LEARNING_RATE,
        "l2_reg": L2_REG,
        "final_train_loss": loss,
        "train_candidate_rows": int(n),
        "train_positive_rows": int(y.sum()),
    }
    return coeffs, info


def predict_proba(rows: list[dict], coeffs: dict) -> np.ndarray:
    features = list(coeffs["feature_order"])
    x = _raw_matrix(rows, features)
    means = np.array([float(coeffs["means"][f]) for f in features])
    stds = np.array([float(coeffs["stds"][f]) for f in features])
    weights = np.array([float(coeffs["coefficients"][f]) for f in features])
    filled = np.where(np.isnan(x), means, x)
    return _sigmoid(((filled - means) / stds) @ weights + float(coeffs["intercept"]))


def _score_with(rows: list[dict], scores) -> list[dict]:
    """score_candidates' margin/mutual-best machinery over supplied scores."""
    scored = [{**row, "score": float(s)} for row, s in zip(rows, scores, strict=True)]

    def groups(key: str) -> dict:
        out: dict = {}
        for row in scored:
            out.setdefault(row.get(key), []).append(float(row["score"]))
        return out

    def margin(values: list[float]) -> float:
        ordered = sorted(values, reverse=True)
        return ordered[0] - ordered[1] if len(ordered) > 1 else ordered[0]

    by_settlement = groups("settlement_transaction_id")
    by_webhook = groups("webhook_transaction_id")
    for row in scored:
        s_scores = by_settlement[row.get("settlement_transaction_id")]
        w_scores = by_webhook[row.get("webhook_transaction_id")]
        score = float(row["score"])
        row["margin"] = margin(s_scores)
        row["webhook_margin"] = margin(w_scores)
        row["is_best_for_settlement"] = score == max(s_scores)
        row["is_best_for_webhook"] = score == max(w_scores)
        row["mutual_best"] = bool(
            row["is_best_for_settlement"]
            and row["is_best_for_webhook"]
            and row["margin"] > 0
            and row["webhook_margin"] > 0
        )
    return scored


def _tops(scored: list[dict]) -> dict[str, dict]:
    tops: dict[str, dict] = {}
    for row in scored:
        sid = str(row.get("settlement_transaction_id"))
        key = (-float(row.get("score", 0.0)), str(row.get("webhook_transaction_id", "")))
        cur = tops.get(sid)
        if cur is None or key < (
            -float(cur.get("score", 0.0)),
            str(cur.get("webhook_transaction_id", "")),
        ):
            tops[sid] = row
    return tops


def _currency_ok(row: dict) -> bool:
    if row.get("currency_match") is not None:
        return float(row["currency_match"]) > 0  # type: ignore[arg-type]
    return True


def _cards_ok(row: dict) -> bool:
    if row.get("cards_within_tolerance") is None:
        return True
    return float(row["cards_within_tolerance"]) > 0  # type: ignore[arg-type]


def _promotion_metrics(scored: list[dict], tau_auto: float, margin_delta: float) -> dict:
    decisions = decide(scored, MatcherConfig(tau_auto=tau_auto, margin_delta=margin_delta))
    tops = _tops(scored)
    tp = fp = 0
    tp_by_fault: dict[str, int] = {}
    for sid, tier in decisions.items():
        if tier != "auto":
            continue
        top = tops[sid]
        if int(top["label"]) == 1:
            tp += 1
            tp_by_fault[str(top.get("fault_type", ""))] = (
                tp_by_fault.get(str(top.get("fault_type", "")), 0) + 1
            )
        else:
            fp += 1
    promotable: dict[str, str] = {}
    for row in scored:
        if int(row["label"]) == 1:
            promotable[str(row["settlement_transaction_id"])] = str(row.get("fault_type", ""))
    promotable_by_fault: dict[str, int] = {}
    for fault in promotable.values():
        promotable_by_fault[fault] = promotable_by_fault.get(fault, 0) + 1
    positive_rows = sum(int(r["label"]) for r in scored)
    negative_rows = len(scored) - positive_rows

    def ratio(num: float, den: float) -> float:
        return float(num / den) if den else 0.0

    return {
        "tau_auto": float(tau_auto),
        "margin_delta": float(margin_delta),
        "tp": tp,
        "fp": fp,
        "fn_promotable_settlements": len(promotable) - tp,
        "promotable_settlements": len(promotable),
        "positive_candidate_rows": positive_rows,
        "negative_candidate_rows": negative_rows,
        "tn_negative_candidates": negative_rows - fp,
        "auto_promotions": tp + fp,
        "precision": ratio(tp, tp + fp),
        "recall": ratio(tp, len(promotable)),
        "false_match_rate_over_predicted": ratio(fp, tp + fp),
        "false_promotion_rate_over_truth_nonmatched_candidates": ratio(fp, negative_rows),
        "tp_by_fault": tp_by_fault,
        "promotable_by_fault": promotable_by_fault,
        "recall_by_fault": {
            fault: ratio(tp_by_fault.get(fault, 0), count)
            for fault, count in sorted(promotable_by_fault.items())
        },
        "decisions": {
            tier: sum(1 for d in decisions.values() if d == tier)
            for tier in ("auto", "review", "none")
        },
    }


def _choose_thresholds(scored: list[dict]) -> tuple[float, float, dict]:
    """Dev-only search: max recall s.t. BOTH false-match rates <= 0.1%."""
    tops = _tops(scored)
    eligible = [
        row
        for row in tops.values()
        if bool(row.get("mutual_best")) and _currency_ok(row) and _cards_ok(row)
    ]
    negative_rows = sum(1 for r in scored if int(r["label"]) == 0)
    max_fp_rate = 1.0 - TARGET_PRECISION
    best: tuple[tuple, float, float] | None = None
    for delta in DELTA_GRID:
        subset = sorted(
            (r for r in eligible if float(r["margin"]) >= delta),
            key=lambda r: -float(r["score"]),
        )
        tp = fp = 0
        i = 0
        while i < len(subset):
            tau = float(subset[i]["score"])
            j = i
            while j < len(subset) and float(subset[j]["score"]) == tau:
                if int(subset[j]["label"]) == 1:
                    tp += 1
                else:
                    fp += 1
                j += 1
            i = j
            if tp == 0:
                continue
            if fp / (tp + fp) > max_fp_rate or (negative_rows and fp / negative_rows > max_fp_rate):
                continue
            key = (tp, -fp, tau, delta)
            if best is None or key > best[0]:
                best = (key, tau, delta)
    if best is None:
        raise RuntimeError("no (tau_auto, margin_delta) on dev meets the 99.9% target")
    _, tau, delta = best
    return tau, delta, _promotion_metrics(scored, tau, delta)


def _reliability_bins(rows: list[dict], probs: np.ndarray) -> tuple[list[dict], float]:
    bins: list[dict] = []
    total = len(rows)
    ece = 0.0
    for k in range(10):
        lo, hi = k / 10, (k + 1) / 10
        idx = [
            i
            for i, p in enumerate(probs)
            if float(p) >= lo and (float(p) < hi or (k == 9 and float(p) <= hi))
        ]
        if idx:
            mean_pred = float(np.mean([float(probs[i]) for i in idx]))
            observed = float(np.mean([float(rows[i]["label"]) for i in idx]))
            ece += (len(idx) / total) * abs(mean_pred - observed) if total else 0.0
        else:
            mean_pred = observed = None
        bins.append(
            {
                "bin_start": lo,
                "bin_end": hi,
                "n": len(idx),
                "mean_predicted": mean_pred,
                "observed_positive_rate": observed,
            }
        )
    return bins, float(ece)


def _exact_candidate_metrics(rows: list[dict]) -> dict:
    tp = fp = fn = tn = 0
    for row in rows:
        pred = (
            str(row["settlement_transaction_id"]) == str(row["webhook_transaction_id"])
            and _cards_ok(row)
            and _currency_ok(row)
        )
        gold = int(row["label"]) == 1
        if pred and gold:
            tp += 1
        elif pred:
            fp += 1
        elif gold:
            fn += 1
        else:
            tn += 1

    def ratio(num: float, den: float) -> float:
        return float(num / den) if den else 0.0

    return {
        "definition": "candidate rows with identical ids passing currency/card guards",
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": ratio(tp, tp + fp),
        "recall": ratio(tp, tp + fn),
        "false_match_rate_over_predicted": ratio(fp, tp + fp),
        "false_promotion_rate_over_truth_nonmatched_candidates": ratio(fp, fp + tn),
    }


def _exact_truth_metrics(ds: dict, config: BenchmarkConfig) -> dict:
    pred = predict_statuses(
        ds["webhooks"],
        ds["settlements"],
        ds["bank_rows"],
        batch_date=config.batch_date,
        tolerance_paise=config.tolerance_paise,
    )
    return scorer_metrics(ds["truth"], pred)


def _evaluate(rows, ds, config, *, rules_tau, rules_delta, coeffs, tau_auto, margin_delta):
    rules_scored = score_candidates(rows)
    logistic_scored = _score_with(rows, predict_proba(rows, coeffs))
    return {
        "exact_only_truth_level": _exact_truth_metrics(ds, config),
        "exact_only_candidate_rows": _exact_candidate_metrics(rows),
        "rules_at_target_precision": _promotion_metrics(rules_scored, rules_tau, rules_delta),
        "rules_default_wiring": _promotion_metrics(
            rules_scored, RULES_DEFAULT_TAU, RULES_DEFAULT_MARGIN
        ),
        "logistic_frozen": _promotion_metrics(logistic_scored, tau_auto, margin_delta),
    }


def _pool_promotion(metrics_list: list[dict]) -> dict:
    def total(key: str) -> int:
        return sum(int(m.get(key, 0)) for m in metrics_list)

    def ratio(num: float, den: float) -> float:
        return float(num / den) if den else 0.0

    tp_by_fault: dict[str, int] = {}
    promotable_by_fault: dict[str, int] = {}
    for m in metrics_list:
        for src, dst in (
            (m["tp_by_fault"], tp_by_fault),
            (m["promotable_by_fault"], promotable_by_fault),
        ):
            for fault, count in src.items():
                dst[fault] = dst.get(fault, 0) + int(count)
    tp, fp = total("tp"), total("fp")
    promotable = total("promotable_settlements")
    negative_rows = total("negative_candidate_rows")
    return {
        "tp": tp,
        "fp": fp,
        "fn_promotable_settlements": promotable - tp,
        "promotable_settlements": promotable,
        "positive_candidate_rows": total("positive_candidate_rows"),
        "negative_candidate_rows": negative_rows,
        "tn_negative_candidates": negative_rows - fp,
        "auto_promotions": tp + fp,
        "precision": ratio(tp, tp + fp),
        "recall": ratio(tp, promotable),
        "false_match_rate_over_predicted": ratio(fp, tp + fp),
        "false_promotion_rate_over_truth_nonmatched_candidates": ratio(fp, negative_rows),
        "tp_by_fault": tp_by_fault,
        "promotable_by_fault": promotable_by_fault,
        "recall_by_fault": {
            fault: ratio(tp_by_fault.get(fault, 0), count)
            for fault, count in sorted(promotable_by_fault.items())
        },
    }


def _pool_exact_candidate(metrics_list: list[dict]) -> dict:
    out = {k: sum(int(m[k]) for m in metrics_list) for k in ("tp", "fp", "fn", "tn")}

    def ratio(num: float, den: float) -> float:
        return float(num / den) if den else 0.0

    out["precision"] = ratio(out["tp"], out["tp"] + out["fp"])
    out["recall"] = ratio(out["tp"], out["tp"] + out["fn"])
    out["false_match_rate_over_predicted"] = ratio(out["fp"], out["tp"] + out["fp"])
    out["false_promotion_rate_over_truth_nonmatched_candidates"] = ratio(
        out["fp"], out["fp"] + out["tn"]
    )
    return out


def _pool_exact_truth(metrics_list: list[dict]) -> dict:
    out = {k: sum(int(m[k]) for m in metrics_list) for k in ("n", "tp", "fp", "fn", "tn")}
    per_fault: dict[str, dict] = {}
    for m in metrics_list:
        for fault, bucket in m["per_fault"].items():
            agg = per_fault.setdefault(fault, {"n": 0, "correct": 0})
            agg["n"] += int(bucket["n"])
            agg["correct"] += int(bucket["correct"])
    for bucket in per_fault.values():
        bucket["recall"] = float(bucket["correct"] / bucket["n"]) if bucket["n"] else 0.0

    def ratio(num: float, den: float) -> float:
        return float(num / den) if den else 0.0

    out["precision"] = ratio(out["tp"], out["tp"] + out["fp"])
    out["recall"] = ratio(out["tp"], out["tp"] + out["fn"])
    out["f1"] = ratio(2 * out["tp"], 2 * out["tp"] + out["fp"] + out["fn"])
    out["false_match_rate_over_predicted"] = ratio(out["fp"], out["tp"] + out["fp"])
    out["false_promotion_rate_over_truth_nonmatched"] = ratio(out["fp"], out["fp"] + out["tn"])
    out["false_promotions"] = out["fp"]
    out["per_fault"] = per_fault
    return out


def _pool(evaluations: list[dict]) -> dict:
    return {
        "exact_only_truth_level": _pool_exact_truth(
            [e["exact_only_truth_level"] for e in evaluations]
        ),
        "exact_only_candidate_rows": _pool_exact_candidate(
            [e["exact_only_candidate_rows"] for e in evaluations]
        ),
        "rules_at_target_precision": _pool_promotion(
            [e["rules_at_target_precision"] for e in evaluations]
        ),
        "rules_default_wiring": _pool_promotion([e["rules_default_wiring"] for e in evaluations]),
        "logistic_frozen": _pool_promotion([e["logistic_frozen"] for e in evaluations]),
    }


def _gate_entry(rules: dict, logistic: dict) -> dict:
    triggered = float(logistic["recall"]) <= float(rules["recall"])
    return {
        "rules_recall": float(rules["recall"]),
        "logistic_recall": float(logistic["recall"]),
        "recall_delta_logistic_minus_rules": float(logistic["recall"]) - float(rules["recall"]),
        "rules_precision": float(rules["precision"]),
        "logistic_precision": float(logistic["precision"]),
        "rules_fp": int(rules["fp"]),
        "logistic_fp": int(logistic["fp"]),
        "triggered": triggered,
    }


def _heldout_evaluations(
    spark, profile: str, n: int, frozen: dict
) -> tuple[dict, dict, dict, dict]:
    rules_dev = frozen["dev_rules_thresholds"]
    evals: dict[str, dict] = {}
    for seed in HELDOUT_SEEDS:
        cfg = BenchmarkConfig(n=n, seed=seed, profile=profile)
        print(f"[heldout] seed={seed} n={n} profile={profile}", flush=True)
        rows, ds = collect_candidates(spark, cfg)
        evals[str(seed)] = _evaluate(
            rows,
            ds,
            cfg,
            rules_tau=float(rules_dev["tau_auto"]),
            rules_delta=float(rules_dev["margin_delta"]),
            coeffs=frozen,
            tau_auto=float(frozen["tau_auto"]),
            margin_delta=float(frozen["margin_delta"]),
        )
    unseen_cfg = BenchmarkConfig(
        n=n, seed=UNSEEN_SEED, profile=profile, merchant_pool=UNSEEN_MERCHANTS
    )
    print(f"[heldout] unseen-merchant seed={UNSEEN_SEED} merchants={UNSEEN_MERCHANTS}", flush=True)
    rows, ds = collect_candidates(spark, unseen_cfg)
    evals["unseen"] = _evaluate(
        rows,
        ds,
        unseen_cfg,
        rules_tau=float(rules_dev["tau_auto"]),
        rules_delta=float(rules_dev["margin_delta"]),
        coeffs=frozen,
        tau_auto=float(frozen["tau_auto"]),
        margin_delta=float(frozen["margin_delta"]),
    )
    pooled_5_7 = _pool([evals[str(s)] for s in HELDOUT_SEEDS])
    pooled_unseen = _pool([evals["unseen"]])
    pooled_all = _pool([evals[str(s)] for s in HELDOUT_SEEDS] + [evals["unseen"]])
    return evals, pooled_5_7, pooled_unseen, pooled_all


def _write_results(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--n", type=int, default=20000)
    parser.add_argument("--profile", default="realistic")
    parser.add_argument("--coeffs-out", default="configs/matcher_logistic.json")
    parser.add_argument("--results-out", default="results/matcher_phase3.json")
    parser.add_argument("--spark-master", default="local[*]")
    stage = parser.add_mutually_exclusive_group()
    stage.add_argument("--skip-heldout", action="store_true", help="train/dev/freeze only")
    stage.add_argument(
        "--heldout-only",
        action="store_true",
        help="load frozen coeffs JSON and evaluate held-out sets only",
    )
    args = parser.parse_args(argv)
    if args.n <= 0:
        parser.error("--n must be positive")
    os.environ.setdefault("PROJECT_ROOT", str(Path(__file__).resolve().parent.parent))
    coeffs_path = Path(args.coeffs_out)
    results_path = Path(args.results_out)
    spark = _spark_session(args.spark_master)
    try:
        if args.heldout_only:
            frozen = json.loads(coeffs_path.read_text(encoding="utf-8"))
        else:
            train_rows: list[dict] = []
            for seed in TRAIN_SEEDS:
                cfg = BenchmarkConfig(n=args.n, seed=seed, profile=args.profile)
                print(f"[train] seed={seed} n={args.n} profile={args.profile}", flush=True)
                rows, _ds = collect_candidates(spark, cfg)
                print(f"[train] seed={seed} candidates={len(rows)}", flush=True)
                train_rows.extend(rows)
            coeffs, fit_info = fit_logistic(train_rows)
            print(f"[train] fit {fit_info}", flush=True)

            dev_cfg = BenchmarkConfig(n=args.n, seed=DEV_SEED, profile=args.profile)
            print(f"[dev] seed={DEV_SEED}", flush=True)
            dev_rows, _dev_ds = collect_candidates(spark, dev_cfg)
            dev_probs = predict_proba(dev_rows, coeffs)
            bins, ece = _reliability_bins(dev_rows, dev_probs)
            logistic_tau, logistic_delta, logistic_dev_metrics = _choose_thresholds(
                _score_with(dev_rows, dev_probs)
            )
            rules_tau, rules_delta, rules_dev_metrics = _choose_thresholds(
                score_candidates(dev_rows)
            )
            print(
                f"[dev] logistic tau={logistic_tau:.6f} delta={logistic_delta} "
                f"precision={logistic_dev_metrics['precision']:.6f} "
                f"recall={logistic_dev_metrics['recall']:.6f}",
                flush=True,
            )
            print(
                f"[dev] rules    tau={rules_tau:.6f} delta={rules_delta} "
                f"precision={rules_dev_metrics['precision']:.6f} "
                f"recall={rules_dev_metrics['recall']:.6f}",
                flush=True,
            )
            frozen = {
                **coeffs,
                "model_type": "logistic_regression",
                "implementation": fit_info["implementation"],
                "tau_auto": float(logistic_tau),
                "margin_delta": float(logistic_delta),
                "target_precision": TARGET_PRECISION,
                "protocol": PROTOCOL,
                "label_definition": LABEL_DEFINITION,
                "training": {
                    "seeds": list(TRAIN_SEEDS),
                    "profile": args.profile,
                    "n_per_seed": args.n,
                    "candidate_rows": len(train_rows),
                    "positive_candidate_rows": sum(int(r["label"]) for r in train_rows),
                    **fit_info,
                },
                "dev": {
                    "seed": DEV_SEED,
                    "profile": args.profile,
                    "n_per_seed": args.n,
                    "candidate_rows": len(dev_rows),
                    "positive_candidate_rows": sum(int(r["label"]) for r in dev_rows),
                    "target_precision": TARGET_PRECISION,
                    "metrics_at_frozen_thresholds": logistic_dev_metrics,
                    "reliability_bins": bins,
                    "expected_calibration_error": ece,
                },
                "dev_rules_thresholds": {
                    "tau_auto": float(rules_tau),
                    "margin_delta": float(rules_delta),
                    "metrics_at_frozen_thresholds": rules_dev_metrics,
                },
                "notes": [
                    "tau_auto/margin_delta are the logistic scorer's frozen thresholds",
                    "dev_rules_thresholds freezes the rules scorer at the same dev target",
                    "webhook provider/utr are generator-populated in this harness; "
                    "production webhook rows are NULL there until producers populate them",
                    "decide() hard guards (currency, cards_within_tolerance), "
                    "mutual-best and margin logic gate both scorers unchanged",
                ],
            }
            coeffs_path.parent.mkdir(parents=True, exist_ok=True)
            coeffs_path.write_text(
                json.dumps(frozen, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
            print(f"[freeze] wrote {coeffs_path}", flush=True)
            if args.skip_heldout:
                return frozen

        per_seed, pooled_5_7, pooled_unseen, pooled_all = _heldout_evaluations(
            spark, args.profile, args.n, frozen
        )
        gate_primary = _gate_entry(
            pooled_all["rules_at_target_precision"], pooled_all["logistic_frozen"]
        )
        gate_5_7 = _gate_entry(
            pooled_5_7["rules_at_target_precision"], pooled_5_7["logistic_frozen"]
        )
        gate_unseen = _gate_entry(
            pooled_unseen["rules_at_target_precision"], pooled_unseen["logistic_frozen"]
        )
        triggered = bool(gate_primary["triggered"])
        results = {
            "protocol_order_followed": PROTOCOL,
            "kill_gate_definition": (
                "Pre-registered in scripts/train_matcher.py before held-out evaluation: "
                "at target precision >= 0.999 (thresholds derived on dev seed 4 only), "
                "on pooled held-out seeds 5-7 + unseen-merchant seed 8, if logistic "
                "recall <= rules recall the gate triggers and logistic must not be "
                "enabled in the pipeline."
            ),
            "kill_gate": {
                "target_precision": TARGET_PRECISION,
                "primary_pooled_5_7_plus_unseen": gate_primary,
                "seeds_5_7_only": gate_5_7,
                "unseen_merchants_only": gate_unseen,
                "triggered": triggered,
                "verdict": (
                    "KILL GATE TRIGGERED: logistic recall <= rules recall at target "
                    "precision on pooled held-out data; do not enable logistic in the "
                    "pipeline (benchmark-only pivot)."
                    if triggered
                    else "KILL GATE PASSED: logistic recall > rules recall at target "
                    "precision on pooled held-out data (see recall deltas)."
                ),
                "recommendation": (
                    "benchmark-only paper pivot; do not enable logistic in pipeline"
                    if triggered
                    else "logistic beats rules at target precision on held-out data; "
                    "pipeline enablement still requires a separate wiring decision"
                ),
            },
            "definitions": {
                "precision": "tp/(tp+fp) among auto promotions (top row per settlement)",
                "false_match_rate_over_predicted": "fp/(tp+fp) among auto promotions",
                "false_promotion_rate_over_truth_nonmatched_candidates": (
                    "fp/(fp+tn) over truth-nonmatched candidate rows"
                ),
                "recall": "tp / promotable settlements (>=1 positive candidate row)",
                "exact_only_truth_level": "benchmark scorer.metrics over truth MATCHED gold",
                "exact_only_candidate_rows": "identical-id candidate rows passing guards",
                "label_definition": LABEL_DEFINITION,
            },
            "config": {
                "profile": args.profile,
                "n_per_seed": args.n,
                "tolerance_paise": TOLERANCE_PAISE,
                "wide_band_paise": WIDE_BAND_PAISE,
                "target_precision": TARGET_PRECISION,
                "train_seeds": list(TRAIN_SEEDS),
                "dev_seed": DEV_SEED,
                "heldout_seeds": list(HELDOUT_SEEDS),
                "unseen_seed": UNSEEN_SEED,
                "unseen_merchants": list(UNSEEN_MERCHANTS),
                "frozen_logistic": {
                    "tau_auto": float(frozen["tau_auto"]),
                    "margin_delta": float(frozen["margin_delta"]),
                },
                "frozen_rules_at_target_precision": {
                    "tau_auto": float(frozen["dev_rules_thresholds"]["tau_auto"]),
                    "margin_delta": float(frozen["dev_rules_thresholds"]["margin_delta"]),
                },
                "dev_metrics_at_frozen_thresholds": frozen["dev"]["metrics_at_frozen_thresholds"],
                "dev_rules_metrics_at_frozen_thresholds": frozen["dev_rules_thresholds"][
                    "metrics_at_frozen_thresholds"
                ],
            },
            "per_seed": per_seed,
            "pooled_seeds_5_7": pooled_5_7,
            "pooled_unseen_merchants": pooled_unseen,
            "pooled_all_heldout": pooled_all,
        }
        _write_results(results_path, results)
        print(f"[heldout] wrote {results_path} kill_gate_triggered={triggered}", flush=True)
        print(f"[heldout] verdict: {results['kill_gate']['verdict']}", flush=True)
        return results
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
