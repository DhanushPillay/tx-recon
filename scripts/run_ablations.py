"""Phase 4 ablation harness: exact-only vs bank-fuzzy vs rules vs logistic.

Four arms on one generated dataset (realistic profile, seed 31, n=200000 by
default), each scored against ground truth as a binary MATCHED-vs-not label
per truth row (gold = expected_final_status == "MATCHED", looked up by
true_transaction_id). That arm-level population differs from Phase 3's
candidate-level population in results/matcher_phase3.json (label = true
settlement/webhook pair, recall over promotable settlements), so Phase 4
numbers are not directly comparable to Phase 3 candidate metrics.

Candidate generation mirrors scripts/train_matcher.py / matcher.candidate_pairs_sql
in pure Python: folded settlements, webhook views reconstructed from
generator rows, fees via the generator's fee_gst_net under both card
versions (v1, v2), and the SQL feature definitions. Blocking is a dict
keyed by (provider, merchant_id, currency), then by webhook day within the
provider lag window (generator PROVIDER_WINDOWS), then an amount range
derived from the wide band, so generation is indexed, not O(n^2).

The logistic arm is a measurement only. The Phase 3 kill gate triggered
(logistic held-out recall 0.953101 did not beat rules 0.953136 at >=99.9%
precision), so nothing here enables it: promotion_matcher_enabled stays
False and this script writes only results JSON.
"""

from __future__ import annotations

import argparse
import bisect
import json
import math
import shutil
import statistics
import subprocess
import time
from collections import Counter
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from src.benchmark.generator import (
    DEFAULT_WINDOW,
    GENERATOR_VERSION,
    PROVIDER_WINDOWS,
    BenchmarkConfig,
    fee_gst_net,
    generate_dataset,
)
from src.benchmark.scorer import metrics as scorer_metrics
from src.benchmark.scorer import predict_statuses
from src.processing.matcher import (
    LOGISTIC_FEATURES,
    MatcherConfig,
    decide,
    score_candidates,
)

DEFAULT_N = 200000
DEFAULT_SEED = 31
DEFAULT_PROFILE = "realistic"
TOLERANCE_PAISE = 1
WIDE_BAND_PAISE = 1000
CARD_VERSIONS = ("v1", "v2")

POPULATION = (
    "One binary MATCHED-vs-not label per generated truth row (n rows). Gold = "
    "(expected_final_status == 'MATCHED'). Predicted label is looked up by "
    "true_transaction_id in scorer.predict_statuses output for arms (a)/(b), "
    "and after arm-specific promotions keyed by settlement transaction_id for "
    "arms (c)/(d). Promotions are applied only to settlements still unmatched "
    "after arm (b). This arm-level population (all truth rows) differs from "
    "Phase 3's candidate-level population in results/matcher_phase3.json "
    "(label = true settlement/webhook pair; recall over promotable "
    "settlements), so these numbers are not directly comparable to Phase 3."
)

ARMS_NOTE = {
    "a_exact_only": "scorer.predict_statuses with bank_rows=[] (bank evidence ignored)",
    "b_bank_fuzzy": "scorer.predict_statuses with generated bank_rows (linked + fuzzy evidence)",
    "c_rules_promotion": (
        "arm (b) plus matcher.score_candidates + matcher.decide on unmatched "
        "settlement/webhook pairs with Phase-3 rules thresholds; auto => MATCHED"
    ),
    "d_logistic_promotion": (
        "same candidates as (c), score = sigmoid over frozen configs/matcher_logistic.json "
        "coefficients (standardized), Phase-3 logistic tau/margin; decide() hard guards "
        "unchanged (currency mismatch or cards_within_tolerance==0 never auto); auto => MATCHED"
    ),
}

WAP_EVIDENCE_TESTS = [
    "tests/test_pipeline_residual_counts.py::test_a_failure_with_the_wap_leg_off_surfaces_as_itself",
    "tests/test_pipeline_residual_counts.py::test_the_cleanup_runs_when_it_can",
    "tests/processing/test_matcher_wiring.py::test_apply_promotions_auto_review_none",
]
WAP_EVIDENCE_NOTE = (
    "Found by grep: test_a_failure_with_the_wap_leg_off_surfaces_as_itself sets "
    "WIRED_LEGS='' (WAP off) and asserts the batch's own error surfaces through "
    "the finally cleanup instead of UnboundLocalError on an unbound spark; "
    "test_the_cleanup_runs_when_it_can asserts drop_batch_temp_views is called; "
    "test_apply_promotions_auto_review_none asserts the promotion temp views "
    "are dropped in the finally. tests/test_mart_publish_gate.py covers the "
    "mart not being published on gate failure but has no temp-view drop assertion."
)


def _is_int_amount(value: object) -> bool:
    try:
        int(str(value))
    except ValueError:
        return False
    return True


def _levenshtein(a: str, b: str) -> int:
    if a == b:
        return 0
    previous = list(range(len(b) + 1))
    for i, ca in enumerate(a, start=1):
        current = [i]
        for j, cb in enumerate(b, start=1):
            current.append(
                min(
                    previous[j] + 1,
                    current[j - 1] + 1,
                    previous[j - 1] + (0 if ca == cb else 1),
                )
            )
        previous = current
    return previous[-1]


def id_similarity(a: str, b: str) -> float:
    """Pure-Python mirror of matcher._ID_SIMILARITY_SQL."""
    if not a or not b:
        return 0.0
    sim = 1.0 - _levenshtein(a, b) / max(len(a), len(b), 1)
    if len(a) >= 8 and len(b) >= 8 and a[:8] == b[:8]:
        sim += 0.04
    elif len(a) >= 4 and len(b) >= 4 and a[:4] == b[:4]:
        sim += 0.02
    if len(a) >= 4 and len(b) >= 4 and a[-4:] == b[-4:]:
        sim += 0.02
    return min(1.0, max(0.0, sim))


def fold_settlements(settlements: list[dict]) -> list[dict]:
    """One row per transaction: split instalments summed, drifted dropped.

    Mirrors scripts/train_matcher.py ``_fold_settlements``.
    """
    groups: dict[str, list[dict]] = {}
    for row in settlements:
        groups.setdefault(str(row["transaction_id"]), []).append(row)
    folded = []
    for tx, rows in groups.items():
        if any(not _is_int_amount(r["settled_amount_paise"]) for r in rows):
            continue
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


def build_webhook_view(ds: dict) -> list[dict]:
    """Generator webhook rows plus producer columns, aligned in emission order.

    Mirrors scripts/train_matcher.py ``_webhook_view_rows``.
    """
    utr_by_true: dict[str, str] = {}
    for row in ds["settlements"]:
        utr_by_true.setdefault(str(row["transaction_id"]), str(row["utr"]))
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
                    "day": hook["day"],
                    "timestamp_utc": f"{hook['day']}T00:00:00",
                    "merchant_id": hook["merchant_id"],
                    "instrument_type": hook["instrument_type"],
                    "currency": truth["currency"],
                    "provider": truth["provider"],
                    "utr": utr_by_true[str(truth["true_transaction_id"])],
                }
            )
    if idx != len(ds["webhooks"]):
        raise RuntimeError(f"aligned {idx} of {len(ds['webhooks'])} webhook rows")
    return out


def _webhook_day(webhook: dict) -> str:
    return str(webhook.get("day") or str(webhook.get("timestamp_utc", ""))[:10])


def candidate_row(
    settlement: dict, webhook: dict, *, tolerance_paise: int = TOLERANCE_PAISE
) -> dict:
    """One (settlement, webhook) candidate with candidate_pairs_sql features."""
    settled = int(settlement["settled_amount_paise"])
    amount = int(webhook["amount_paise"])
    residuals: list[int] = []
    for version in CARD_VERSIONS:
        _fee, _gst, expected_net = fee_gst_net(
            amount,
            str(settlement["instrument_type"]),
            str(settlement["merchant_id"]),
            version,
        )
        residuals.append(settled - expected_net)
    best = residuals[0]
    for residual in residuals[1:]:
        if abs(residual) < abs(best):
            best = residual
    s_utr = settlement.get("utr")
    w_utr = webhook.get("utr")
    utr_match = (
        1
        if s_utr is not None
        and w_utr is not None
        and len(str(s_utr)) >= 4
        and len(str(w_utr)) >= 4
        and str(s_utr)[-4:] == str(w_utr)[-4:]
        else 0
    )
    s_inst, w_inst = settlement.get("instrument_type"), webhook.get("instrument_type")
    s_cur, w_cur = settlement.get("currency"), webhook.get("currency")
    date_delta = abs(
        (
            date.fromisoformat(str(settlement["settlement_date"]))
            - date.fromisoformat(_webhook_day(webhook))
        ).days
    )
    return {
        "settlement_transaction_id": str(settlement["transaction_id"]),
        "webhook_transaction_id": str(webhook["transaction_id"]),
        "residual_paise_best": best,
        "residual_bps_best": (best * 10000.0 / amount) if amount else 0.0,
        "cards_within_tolerance": sum(1 for r in residuals if abs(r) <= tolerance_paise),
        "date_delta_days": date_delta,
        "id_similarity": id_similarity(
            str(settlement["transaction_id"]), str(webhook["transaction_id"])
        ),
        "utr_suffix_match": utr_match,
        "instrument_match": 1
        if s_inst is not None and w_inst is not None and s_inst == w_inst
        else 0,
        "currency_match": 1 if s_cur is not None and w_cur is not None and s_cur == w_cur else 0,
    }


def generate_candidates(
    settlements: list[dict],
    webhooks: list[dict],
    *,
    batch_date: str,
    tolerance_paise: int = TOLERANCE_PAISE,
    wide_band_paise: int = WIDE_BAND_PAISE,
) -> list[dict]:
    """Blocking-indexed candidate generation (no O(n^2) nested scan).

    Index: (provider, merchant_id, currency) -> webhook day -> webhook rows
    sorted by amount. A settlement only probes days within its provider lag
    window (generator PROVIDER_WINDOWS) and, per day, the gross-amount range
    that can price within wide_band_paise of the settled amount: gross is at
    least settled - wide (fees are >= 0, so net <= gross) and at most
    (settled + wide + 2) / 0.96 (max combined MDR+GST deduction in the
    generator tables is 354 bps, so 0.96 is a safe divisor bound). Exact
    residuals are then computed per probed pair and the wide-band, lag and
    batch-date filters applied, mirroring candidate_pairs_sql.
    """
    batch = date.fromisoformat(batch_date)
    raw_index: dict[tuple[Any, Any, Any], dict[str, list[dict]]] = {}
    for hook in webhooks:
        key = (hook.get("provider"), hook.get("merchant_id"), hook.get("currency"))
        raw_index.setdefault(key, {}).setdefault(_webhook_day(hook), []).append(hook)
    index: dict[tuple[Any, Any, Any], dict[str, tuple[list[int], list[dict]]]] = {}
    for key, raw_by_day in raw_index.items():
        day_index: dict[str, tuple[list[int], list[dict]]] = {}
        for day, rows in raw_by_day.items():
            sorted_rows = sorted(rows, key=lambda r: int(r["amount_paise"]))
            day_index[day] = ([int(r["amount_paise"]) for r in sorted_rows], sorted_rows)
        index[key] = day_index

    candidates: list[dict] = []
    for settlement in settlements:
        s_date = date.fromisoformat(str(settlement["settlement_date"]))
        if s_date > batch:
            continue
        lag_days = PROVIDER_WINDOWS.get(str(settlement.get("provider", "")), DEFAULT_WINDOW)[0]
        key = (
            settlement.get("provider"),
            settlement.get("merchant_id"),
            settlement.get("currency"),
        )
        settlement_days = index.get(key)
        if not settlement_days:
            continue
        settled = int(settlement["settled_amount_paise"])
        gross_low = max(0, settled - wide_band_paise)
        gross_high = int((settled + wide_band_paise + 2) / 0.96) + 1
        for offset in range(-lag_days, lag_days + 1):
            day = (s_date + timedelta(days=offset)).isoformat()
            if date.fromisoformat(day) > batch:
                continue
            bucket = settlement_days.get(day)
            if not bucket:
                continue
            amounts, rows = bucket
            lo = bisect.bisect_left(amounts, gross_low)
            hi = bisect.bisect_right(amounts, gross_high)
            for hook in rows[lo:hi]:
                row = candidate_row(settlement, hook, tolerance_paise=tolerance_paise)
                if row["date_delta_days"] > lag_days:
                    continue
                if abs(int(row["residual_paise_best"])) > wide_band_paise:
                    continue
                candidates.append(row)
    return candidates


def logistic_score(row: dict, coeffs: dict) -> float:
    """Sigmoid over frozen coefficients; a None feature coalesces to its mean."""
    linear = float(coeffs.get("intercept", 0.0))
    for feat in coeffs["feature_order"]:
        mean = float(coeffs["means"][feat])
        std = float(coeffs["stds"][feat])
        value = row.get(feat)
        x = mean if value is None else float(value)
        linear += float(coeffs["coefficients"][feat]) * ((x - mean) / std)
    if linear >= 0:
        return 1.0 / (1.0 + math.exp(-linear))
    exp_z = math.exp(linear)
    return exp_z / (1.0 + exp_z)


def score_with_scores(rows: list[dict], scores: list[float]) -> list[dict]:
    """score_candidates' margin/mutual-best machinery over supplied scores.

    Mirrors scripts/train_matcher.py ``_score_with``.
    """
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


def rules_decisions(candidates: list[dict], config: MatcherConfig) -> dict[str, str]:
    if not candidates:
        return {}
    return decide(score_candidates(candidates), config)


def logistic_decisions(
    candidates: list[dict], coeffs: dict, config: MatcherConfig
) -> dict[str, str]:
    """decide() over logistic scores; its hard guards gate every auto promotion."""
    if not candidates:
        return {}
    scored = score_with_scores(candidates, [logistic_score(row, coeffs) for row in candidates])
    return decide(scored, config)


def _arm_metrics(truth: list[dict], pred: dict[str, str]) -> dict:
    m = scorer_metrics(truth, pred)
    return {
        "n": int(m["n"]),
        "precision": float(m["precision"]),
        "recall": float(m["recall"]),
        "f1": float(m["f1"]),
        "tp": int(m["tp"]),
        "fp": int(m["fp"]),
        "fn": int(m["fn"]),
        "tn": int(m["tn"]),
        "false_promotions": int(m["false_promotions"]),
    }


def _promotion_summary(decisions: dict[str, str], truth_by_tx: dict[str, dict]) -> dict:
    auto_ids = [sid for sid, tier in decisions.items() if tier == "auto"]
    promo_tp = sum(
        1 for sid in auto_ids if truth_by_tx.get(sid, {}).get("expected_final_status") == "MATCHED"
    )
    return {
        "decisions": {
            tier: sum(1 for d in decisions.values() if d == tier)
            for tier in ("auto", "review", "none")
        },
        "promoted_auto": len(auto_ids),
        "promotion_tp_gold_matched": promo_tp,
        "promotion_fp_gold_not_matched": len(auto_ids) - promo_tp,
    }


def run_arms(
    ds: dict,
    *,
    coeffs: dict,
    rules_config: MatcherConfig,
    logistic_config: MatcherConfig,
    batch_date: str,
    tolerance_paise: int = TOLERANCE_PAISE,
    wide_band_paise: int = WIDE_BAND_PAISE,
) -> dict:
    """Run the four arms over one generated dataset dict and score each."""
    truth: list[dict] = ds["truth"]
    pred_a = predict_statuses(
        ds["webhooks"],
        ds["settlements"],
        [],
        batch_date=batch_date,
        tolerance_paise=tolerance_paise,
    )
    pred_b = predict_statuses(
        ds["webhooks"],
        ds["settlements"],
        ds["bank_rows"],
        batch_date=batch_date,
        tolerance_paise=tolerance_paise,
    )

    matched_ids = {tx for tx, status in pred_b.items() if status == "MATCHED"}
    folded = fold_settlements(ds["settlements"])
    unmatched_settlements = [s for s in folded if s["transaction_id"] not in matched_ids]

    seen_webhooks: set[str] = set()
    unmatched_webhooks: list[dict] = []
    for hook in build_webhook_view(ds):
        wid = str(hook["transaction_id"])
        if wid in matched_ids or wid in seen_webhooks:
            continue
        seen_webhooks.add(wid)
        unmatched_webhooks.append(hook)

    candidates = generate_candidates(
        unmatched_settlements,
        unmatched_webhooks,
        batch_date=batch_date,
        tolerance_paise=tolerance_paise,
        wide_band_paise=wide_band_paise,
    )
    truth_by_tx = {str(t["true_transaction_id"]): t for t in truth}
    r_decisions = rules_decisions(candidates, rules_config)
    l_decisions = logistic_decisions(candidates, coeffs, logistic_config)

    pred_c = dict(pred_b)
    for sid, tier in r_decisions.items():
        if tier == "auto":
            pred_c[sid] = "MATCHED"
    pred_d = dict(pred_b)
    for sid, tier in l_decisions.items():
        if tier == "auto":
            pred_d[sid] = "MATCHED"

    arms = {
        "a_exact_only": _arm_metrics(truth, pred_a),
        "b_bank_fuzzy": _arm_metrics(truth, pred_b),
        "c_rules_promotion": _arm_metrics(truth, pred_c),
        "d_logistic_promotion": _arm_metrics(truth, pred_d),
    }
    arms["c_rules_promotion"].update(_promotion_summary(r_decisions, truth_by_tx))
    arms["d_logistic_promotion"].update(_promotion_summary(l_decisions, truth_by_tx))
    return {
        "arms": arms,
        "candidate_generation": {
            "unmatched_settlements": len(unmatched_settlements),
            "unmatched_webhooks": len(unmatched_webhooks),
            "candidate_rows": len(candidates),
        },
    }


def _valid_settlement_rows(rows: list[dict]) -> list[dict]:
    """Rows both settlement schemas can accept: int amount > 0, currency INR.

    The full generated frame intentionally contains F12 schema-drift rows
    (decimal-string amounts) and F10 USD rows, which both schemas reject by
    design; timing over rows that fail validation on the first check would
    measure failure speed, not validation throughput.
    """
    out = []
    for row in rows:
        amount = row.get("settled_amount_paise")
        if row.get("currency") != "INR" or not _is_int_amount(amount) or int(str(amount)) <= 0:
            continue
        out.append({**row, "settled_amount_paise": int(str(amount))})
    return out


def time_validation(settlement_rows: list[dict], *, reps: int = 3) -> dict:
    """Time pandera-pandas vs pandera-polars settlement validation, median of reps."""
    import pandas as pd
    import polars as pl

    from src.validation.settlement_schema import settlement_schema
    from src.validation.settlement_schema_pl import settlement_schema_pl

    valid_rows = _valid_settlement_rows(settlement_rows)
    full_attempt: dict[str, Any] = {}
    for name, frame, schema in (
        ("pandas", pd.DataFrame(settlement_rows), settlement_schema),
        ("polars", pl.DataFrame(settlement_rows), settlement_schema_pl),
    ):
        try:
            schema.validate(frame, lazy=True)
            full_attempt[name] = {"ok": True, "error": None}
        except Exception as exc:  # recorded as evidence below, not swallowed silently
            full_attempt[name] = {"ok": False, "error": type(exc).__name__}

    pd_frame = pd.DataFrame(valid_rows)
    pl_frame = pl.DataFrame(valid_rows)

    def timed(schema: Any, frame: Any) -> dict:
        times: list[float] = []
        for _ in range(reps):
            start = time.perf_counter()
            schema.validate(frame, lazy=True)
            times.append(time.perf_counter() - start)
        median = statistics.median(times)
        return {
            "times_s": times,
            "median_s": median,
            "rows_timed": len(valid_rows),
            "rows_per_sec": (len(valid_rows) / median) if median > 0 else 0.0,
        }

    pandas_result = timed(settlement_schema, pd_frame)
    polars_result = timed(settlement_schema_pl, pl_frame)
    return {
        "reps": reps,
        "rows_total": len(settlement_rows),
        "rows_timed_valid": len(valid_rows),
        "rows_dropped_not_schema_valid": len(settlement_rows) - len(valid_rows),
        "filter": (
            "timed over generated settlement rows with int-convertible "
            "settled_amount_paise > 0 and currency == 'INR' (the rows both "
            "schemas accept); dropped rows are the injected F12 drift and "
            "F10 USD rows"
        ),
        "pandas_pandera": {
            "schema": "src/validation/settlement_schema.py:settlement_schema",
            **pandas_result,
        },
        "polars_pandera": {
            "schema": "src/validation/settlement_schema_pl.py:settlement_schema_pl",
            **polars_result,
        },
        "speedup_polars_vs_pandas_median": (
            pandas_result["median_s"] / polars_result["median_s"]
            if polars_result["median_s"] > 0
            else 0.0
        ),
        "full_frame_attempt": {
            **full_attempt,
            "note": (
                "validating the unfiltered generated frame fails for both schemas "
                "(F12 decimal-string amounts / F10 USD currency violate the schemas "
                "by design); primary timing above uses the schema-valid subset"
            ),
        },
    }


def bucket_partitioning_check() -> dict:
    """Task 4: measure only if docker is available and a <10min Iceberg write is straightforward."""
    docker = shutil.which("docker")
    if docker is None:
        return {
            "status": "skipped",
            "reason": "docker daemon unavailable locally",
            "detail": "docker executable not found on PATH",
        }
    try:
        proc = subprocess.run(  # noqa: S603 - PATH-resolved docker, fixed argv, no shell
            [docker, "ps"], capture_output=True, text=True, timeout=20, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {
            "status": "skipped",
            "reason": "docker daemon unavailable locally",
            "detail": f"docker ps could not run: {type(exc).__name__}",
        }
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip().splitlines()
        return {
            "status": "skipped",
            "reason": "docker daemon unavailable locally",
            "detail": detail[0][:300] if detail else f"docker ps exit {proc.returncode}",
        }
    return {
        "status": "skipped",
        "reason": (
            "docker daemon available, but no <10 min local Iceberg mart write "
            "measurement was performed in this harness"
        ),
    }


def load_thresholds(phase3_path: Path, coeffs_path: Path) -> tuple[dict, dict, dict]:
    """Frozen Phase-3 thresholds from results/matcher_phase3.json, cross-checked vs coeffs."""
    phase3 = json.loads(phase3_path.read_text(encoding="utf-8"))
    coeffs = json.loads(coeffs_path.read_text(encoding="utf-8"))
    rules = phase3["config"]["frozen_rules_at_target_precision"]
    logistic = phase3["config"]["frozen_logistic"]
    if float(coeffs["tau_auto"]) != float(logistic["tau_auto"]) or float(
        coeffs["margin_delta"]
    ) != float(logistic["margin_delta"]):
        raise ValueError("logistic thresholds disagree between phase3 results and coeffs JSON")
    dev_rules = coeffs.get("dev_rules_thresholds") or {}
    if float(dev_rules.get("tau_auto", rules["tau_auto"])) != float(rules["tau_auto"]) or float(
        dev_rules.get("margin_delta", rules["margin_delta"])
    ) != float(rules["margin_delta"]):
        raise ValueError("rules thresholds disagree between phase3 results and coeffs JSON")
    return coeffs, rules, logistic


def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--n", type=int, default=DEFAULT_N)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--profile", default=DEFAULT_PROFILE)
    parser.add_argument("--out", default="results/phase4_ablations.json")
    parser.add_argument("--pandera-out", default="results/phase4_pandera_polars.json")
    parser.add_argument("--coeffs", default="configs/matcher_logistic.json")
    parser.add_argument("--phase3-results", default="results/matcher_phase3.json")
    parser.add_argument(
        "--wap-result",
        default="not_run",
        choices=["pass", "fail", "gap", "not_run"],
        help="outcome of running the WAP temp-view targeted tests separately (see notes)",
    )
    parser.add_argument("--skip-pandera", action="store_true", help="skip the validation timing")
    args = parser.parse_args(argv)
    if args.n <= 0:
        parser.error("--n must be positive")

    coeffs, rules_thresholds, logistic_thresholds = load_thresholds(
        Path(args.phase3_results), Path(args.coeffs)
    )
    rules_config = MatcherConfig(
        tau_auto=float(rules_thresholds["tau_auto"]),
        margin_delta=float(rules_thresholds["margin_delta"]),
        tolerance_paise=TOLERANCE_PAISE,
        wide_band_paise=WIDE_BAND_PAISE,
    )
    logistic_config = MatcherConfig(
        tau_auto=float(logistic_thresholds["tau_auto"]),
        margin_delta=float(logistic_thresholds["margin_delta"]),
        tolerance_paise=TOLERANCE_PAISE,
        wide_band_paise=WIDE_BAND_PAISE,
    )

    config = BenchmarkConfig(n=args.n, seed=args.seed, profile=args.profile)
    print(f"[ablations] generating n={args.n} seed={args.seed} profile={args.profile}", flush=True)
    ds = generate_dataset(config)
    print(
        f"[ablations] rows webhooks={len(ds['webhooks'])} settlements={len(ds['settlements'])} "
        f"bank={len(ds['bank_rows'])} truth={len(ds['truth'])}",
        flush=True,
    )
    result = run_arms(
        ds,
        coeffs=coeffs,
        rules_config=rules_config,
        logistic_config=logistic_config,
        batch_date=config.batch_date,
        tolerance_paise=config.tolerance_paise,
        wide_band_paise=WIDE_BAND_PAISE,
    )
    for name, arm in result["arms"].items():
        print(
            f"[ablations] {name}: precision={arm['precision']:.6f} recall={arm['recall']:.6f} "
            f"f1={arm['f1']:.6f} tp={arm['tp']} fp={arm['fp']} fn={arm['fn']}",
            flush=True,
        )
    print(f"[ablations] candidates={result['candidate_generation']}", flush=True)

    pandera_payload: dict | None = None
    if not args.skip_pandera:
        print("[ablations] timing pandera pandas vs polars (3 reps)", flush=True)
        timing = time_validation(ds["settlements"], reps=3)
        pandera_payload = {
            "dataset": {
                "n": args.n,
                "seed": args.seed,
                "profile": args.profile,
                "settlement_rows_total": timing["rows_total"],
            },
            **timing,
        }
        _write_json(Path(args.pandera_out), pandera_payload)
        print(
            f"[ablations] pandas median={timing['pandas_pandera']['median_s']:.4f}s "
            f"polars median={timing['polars_pandera']['median_s']:.4f}s "
            f"speedup={timing['speedup_polars_vs_pandas_median']:.2f}x",
            flush=True,
        )

    wap_ran = args.wap_result != "not_run"
    payload = {
        "dataset": {
            "n": args.n,
            "seed": args.seed,
            "profile": args.profile,
            "batch_date": config.batch_date,
            "period_start": config.period_start,
            "period_days": config.period_days,
            "tolerance_paise": config.tolerance_paise,
            "wide_band_paise": WIDE_BAND_PAISE,
            "generator_version": GENERATOR_VERSION,
            "rows": {
                "webhooks": len(ds["webhooks"]),
                "settlements": len(ds["settlements"]),
                "bank_rows": len(ds["bank_rows"]),
                "truth": len(ds["truth"]),
            },
            "counts_by_expected_status": dict(
                Counter(t["expected_final_status"] for t in ds["truth"])
            ),
            "counts_by_fault": dict(Counter(t["fault_type"] for t in ds["truth"])),
        },
        "population": POPULATION,
        "arms_definition": ARMS_NOTE,
        "thresholds": {
            "rules": {
                "tau_auto": float(rules_thresholds["tau_auto"]),
                "margin_delta": float(rules_thresholds["margin_delta"]),
                "source": "results/matcher_phase3.json config.frozen_rules_at_target_precision",
            },
            "logistic": {
                "tau_auto": float(logistic_thresholds["tau_auto"]),
                "margin_delta": float(logistic_thresholds["margin_delta"]),
                "source": "results/matcher_phase3.json config.frozen_logistic (cross-checked vs configs/matcher_logistic.json)",
            },
        },
        "kill_gate_note": (
            "Phase 3 kill gate already triggered: logistic held-out R 0.953101 did not "
            "beat rules 0.953136 at >=99.9% precision. The logistic arm here is a "
            "measurement only; promotion_matcher_enabled stays False and nothing in "
            "this script enables it."
        ),
        "arms": result["arms"],
        "candidate_generation": {
            **result["candidate_generation"],
            "blocking": "(provider, merchant_id, currency) -> webhook day within provider lag window (generator PROVIDER_WINDOWS) -> gross-amount range from wide band; exact residuals via generator fee_gst_net under v1 and v2 cards",
            "lag_source": "src.benchmark.generator.PROVIDER_WINDOWS",
            "webhook_pool_note": (
                "webhook views reconstructed from generator rows (provider/utr/currency "
                "from truth/settlement rows, as in scripts/train_matcher.py), "
                "deduplicated by webhook transaction_id, restricted to ids not "
                "already MATCHED after arm (b)"
            ),
            "feature_order": list(LOGISTIC_FEATURES),
        },
        "wap_leak_evidence": {
            "evidence": WAP_EVIDENCE_TESTS if args.wap_result != "gap" else [],
            "ran": wap_ran,
            "result": args.wap_result,
            "note": WAP_EVIDENCE_NOTE,
        },
        "bucket_partitioning": bucket_partitioning_check(),
        "pandera_polars_results_file": args.pandera_out if pandera_payload else None,
        "notes": [
            "Synthetic generator data only (realistic profile); honest arm-level numbers, see population note.",
            "false_promotions per arm = FP count from scorer.metrics (predicted MATCHED where gold is not MATCHED); arms (c)/(d) also report promotion_tp_gold_matched / promotion_fp_gold_not_matched separately.",
            "WAP result is recorded via --wap-result from a separate targeted pytest run of the listed tests; this script does not run pipeline tests itself.",
        ],
    }
    _write_json(Path(args.out), payload)
    print(f"[ablations] wrote {args.out}", flush=True)
    if pandera_payload:
        print(f"[ablations] wrote {args.pandera_out}", flush=True)
    return payload


if __name__ == "__main__":
    main()
