"""Offline exact-only reference evaluator for benchmark datasets.

Mirrors the pipeline's exact-logic routing (exact id join, fee tolerance,
currency guard, bank evidence, lag/SLA ageing) in plain Python so Phase 1
metrics can run without Spark/Iceberg services. This is an EVALUATOR: it
predicts statuses from OBSERVED rows only. It never writes ground truth —
truth comes from src/benchmark/generator.py. Phase 2's matcher will add a
promotion stage downstream of this exact logic; Phase 4 runs the real
pipeline at scale.
"""

from __future__ import annotations

import csv
from collections.abc import Iterable, Iterator
from datetime import date

from src.benchmark.generator import DEFAULT_WINDOW, PROVIDER_WINDOWS, fee_gst_net, version_for_date


def _is_drifted(amount) -> bool:
    try:
        int(str(amount))
    except ValueError:
        return True
    return False


def predict_statuses(
    webhooks: list[dict],
    settlements: list[dict],
    bank_rows: list[dict],
    *,
    batch_date: str,
    tolerance_paise: int = 1,
) -> dict[str, str]:
    """Predict final status per observed settlement transaction_id.

    Drifted settlements are quarantined upstream (never reach the join), so
    their webhooks stay PENDING_RECONCILIATION. Webhook-only ids likewise
    stay pending. Bank evidence: a linked row (link_tx) or an unlinked row
    with equal amount/merchant/instrument (the bank leg's fuzzy arm).
    """
    hooks: dict[str, dict] = {}
    for h in webhooks:
        hooks.setdefault(h["transaction_id"], h)

    grouped: dict[str, list[dict]] = {}
    for s in settlements:
        grouped.setdefault(s["transaction_id"], []).append(s)

    linked = {b["link_tx"] for b in bank_rows if b.get("link_tx")}
    fuzzy_pool: dict[tuple, int] = {}
    for b in bank_rows:
        if not b.get("link_tx"):
            key = (b["amount_paise"], b["merchant_id"], b["instrument_type"])
            fuzzy_pool[key] = fuzzy_pool.get(key, 0) + 1

    batch = date.fromisoformat(batch_date)
    pred: dict[str, str] = {}

    for tx, rows in grouped.items():
        if any(_is_drifted(r["settled_amount_paise"]) for r in rows):
            if tx in hooks:
                pred[tx] = "PENDING_RECONCILIATION"
            continue
        first = rows[0]
        hook = hooks.get(tx)
        if hook is None:
            sla = PROVIDER_WINDOWS.get(first.get("provider", ""), DEFAULT_WINDOW)[1]
            age = (batch - date.fromisoformat(first["settlement_date"])).days
            pred[tx] = "EXCEPTION_LATE_UNRESOLVED" if age > sla else "EXCEPTION_MISSING_WEBHOOK"
            continue
        if first.get("currency", "INR") != hook.get("currency", "INR"):
            pred[tx] = "EXCEPTION_CURRENCY_MISMATCH"
            continue
        settled_sum = sum(int(r["settled_amount_paise"]) for r in rows)
        fee, gst, expected_net = fee_gst_net(
            int(hook["amount_paise"]),
            first["instrument_type"],
            first["merchant_id"],
            version_for_date(first["settlement_date"]),
        )
        del fee, gst  # expected_net already nets them out
        if abs(expected_net - settled_sum) > tolerance_paise:
            pred[tx] = "EXCEPTION_FEE_MISMATCH"
            continue
        if tx in linked:
            pred[tx] = "MATCHED"
            continue
        key = (settled_sum, first["merchant_id"], first["instrument_type"])
        if fuzzy_pool.get(key, 0) > 0:
            fuzzy_pool[key] -= 1
            pred[tx] = "MATCHED"
        else:
            pred[tx] = "EXCEPTION_MISSING_BANK_STATEMENT"

    for tx in hooks:
        pred.setdefault(tx, "PENDING_RECONCILIATION")
    return pred


def _ratio(num: int, den: int) -> float:
    return num / den if den else 0.0


def metrics(truth: list[dict], pred: dict[str, str]) -> dict:
    """MATCHED-class P/R/F1 plus per-fault routing recall.

    false_match_rate_over_predicted = FP / predicted MATCHED (= 1 - precision)
    false_promotion_rate_over_truth_nonmatched = FP / truth-not-MATCHED
    review_rate = fraction predicted not MATCHED (needs human attention)
    """
    tp = fp = fn = tn = 0
    per_fault: dict[str, dict] = {}
    for t in truth:
        p = pred.get(t["true_transaction_id"], "PREDICTION_MISSING")
        gold_matched = t["expected_final_status"] == "MATCHED"
        pred_matched = p == "MATCHED"
        if gold_matched and pred_matched:
            tp += 1
        elif pred_matched:
            fp += 1
        elif gold_matched:
            fn += 1
        else:
            tn += 1
        bucket = per_fault.setdefault(t["fault_type"], {"n": 0, "correct": 0})
        bucket["n"] += 1
        if p == t["expected_final_status"]:
            bucket["correct"] += 1

    for bucket in per_fault.values():
        bucket["recall"] = _ratio(bucket["correct"], bucket["n"])

    precision = _ratio(tp, tp + fp)
    recall = _ratio(tp, tp + fn)
    f1 = _ratio(2 * tp, 2 * tp + fp + fn)
    total = len(truth)
    return {
        "n": total,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "false_match_rate_over_predicted": _ratio(fp, tp + fp),
        "false_promotion_rate_over_truth_nonmatched": _ratio(fp, fp + tn),
        "false_promotions": fp,
        "review_rate": _ratio(total - (tp + fp), total),
        "per_fault": per_fault,
    }


def _amount_key(value) -> object:
    try:
        return int(str(value))
    except ValueError:
        return str(value)


def _iter_settlement_groups(path: str) -> Iterator[tuple[str, list[dict]]]:
    """Yield consecutive same-transaction settlement rows from a CSV.

    Generator CSVs keep a transaction's rows adjacent; this is the streaming
    precondition (``predict_statuses`` groups non-consecutive rows too).
    """
    with open(path, newline="", encoding="utf-8") as fh:
        current_id: str | None = None
        current: list[dict] = []
        for row in csv.DictReader(fh):
            tid = row["transaction_id"]
            if current and tid != current_id:
                yield current_id or "", current
                current = []
            current_id = tid
            current.append(row)
        if current:
            yield current_id or "", current


def iter_predicted_statuses(
    webhooks_path: str,
    settlements_path: str,
    bank_rows_path: str,
    *,
    batch_date: str,
    tolerance_paise: int = 1,
    include_pending: bool = True,
) -> Iterator[tuple[str, str]]:
    """Streaming twin of ``predict_statuses`` over generator-ordered CSVs.

    The three CSVs are streamed row by row; nothing holds the row lists
    ``predict_statuses`` builds. Only compact indexes remain: hooks as
    ``id -> (amount, currency)`` (first hook wins), linked bank ids as a
    set, and the unlinked fuzzy pool as an amount/merchant/instrument
    multiset of counts. Settlements are consumed one consecutive group at
    a time in file order -- the same order ``predict_statuses`` iterates
    its groups, so fuzzy-pool consumption matches exactly. Yields
    ``(transaction_id, status)``; drifted settlements without a hook are
    omitted, as in ``predict_statuses``. With ``include_pending``
    (default) hook-only ids are yielded last as PENDING_RECONCILIATION,
    matching the in-memory function.
    """
    batch = date.fromisoformat(batch_date)
    hooks: dict[str, tuple[str, str]] = {}
    with open(webhooks_path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            currency = row.get("currency")
            hooks.setdefault(
                row["transaction_id"],
                (row["amount_paise"], "INR" if currency is None else currency),
            )

    linked: set[str] = set()
    fuzzy_pool: dict[tuple, int] = {}
    with open(bank_rows_path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if row.get("link_tx"):
                linked.add(row["link_tx"])
            else:
                key = (
                    _amount_key(row["amount_paise"]),
                    row["merchant_id"],
                    row["instrument_type"],
                )
                fuzzy_pool[key] = fuzzy_pool.get(key, 0) + 1

    predicted: set[str] = set()

    def emit(tx: str, status: str) -> tuple[str, str]:
        if include_pending:
            predicted.add(tx)
        return tx, status

    for tx, rows in _iter_settlement_groups(settlements_path):
        hook = hooks.get(tx)
        if any(_is_drifted(r["settled_amount_paise"]) for r in rows):
            if hook is not None:
                yield emit(tx, "PENDING_RECONCILIATION")
            continue
        first = rows[0]
        if hook is None:
            sla = PROVIDER_WINDOWS.get(first.get("provider") or "", DEFAULT_WINDOW)[1]
            age = (batch - date.fromisoformat(first["settlement_date"])).days
            status = "EXCEPTION_LATE_UNRESOLVED" if age > sla else "EXCEPTION_MISSING_WEBHOOK"
            yield emit(tx, status)
            continue
        hook_amount, hook_currency = hook
        settlement_currency = first.get("currency")
        if settlement_currency is None:
            settlement_currency = "INR"
        if settlement_currency != hook_currency:
            yield emit(tx, "EXCEPTION_CURRENCY_MISMATCH")
            continue
        settled_sum = sum(int(r["settled_amount_paise"]) for r in rows)
        _fee, _gst, expected_net = fee_gst_net(
            int(hook_amount),
            first["instrument_type"],
            first["merchant_id"],
            version_for_date(first["settlement_date"]),
        )
        if abs(expected_net - settled_sum) > tolerance_paise:
            yield emit(tx, "EXCEPTION_FEE_MISMATCH")
            continue
        if tx in linked:
            yield emit(tx, "MATCHED")
            continue
        key = (settled_sum, first["merchant_id"], first["instrument_type"])
        if fuzzy_pool.get(key, 0) > 0:
            fuzzy_pool[key] -= 1
            yield emit(tx, "MATCHED")
        else:
            yield emit(tx, "EXCEPTION_MISSING_BANK_STATEMENT")

    if include_pending:
        for hook_id in hooks:
            if hook_id not in predicted:
                yield hook_id, "PENDING_RECONCILIATION"


def predict_statuses_streaming(
    webhooks_path: str,
    settlements_path: str,
    bank_rows_path: str,
    *,
    batch_date: str,
    tolerance_paise: int = 1,
) -> dict[str, str]:
    """``predict_statuses`` over CSVs, without holding row lists in memory."""
    return dict(
        iter_predicted_statuses(
            webhooks_path,
            settlements_path,
            bank_rows_path,
            batch_date=batch_date,
            tolerance_paise=tolerance_paise,
            include_pending=True,
        )
    )


def metrics_streaming(truth_rows: Iterable[dict], pred_rows: Iterable[tuple[str, str]]) -> dict:
    """``metrics`` merging a truth stream with a prediction stream.

    Both streams must be in generator order (truth by true_transaction_id,
    predictions by settlement transaction), predictions a subsequence of
    truth ids -- the shape ``iter_predicted_statuses(..., include_pending=False)``
    yields for generator CSVs. A truth id with no prediction next in line
    is scored PREDICTION_MISSING, exactly as ``metrics`` scores a missing key.
    """
    pred_iter = iter(pred_rows)
    next_pred = next(pred_iter, None)
    tp = fp = fn = tn = 0
    per_fault: dict[str, dict] = {}
    total = 0
    for t in truth_rows:
        total += 1
        tx = t["true_transaction_id"]
        if next_pred is not None and next_pred[0] == tx:
            p = next_pred[1]
            next_pred = next(pred_iter, None)
        else:
            p = "PREDICTION_MISSING"
        gold_matched = t["expected_final_status"] == "MATCHED"
        pred_matched = p == "MATCHED"
        if gold_matched and pred_matched:
            tp += 1
        elif pred_matched:
            fp += 1
        elif gold_matched:
            fn += 1
        else:
            tn += 1
        bucket = per_fault.setdefault(t["fault_type"], {"n": 0, "correct": 0})
        bucket["n"] += 1
        if p == t["expected_final_status"]:
            bucket["correct"] += 1
    for bucket in per_fault.values():
        bucket["recall"] = _ratio(bucket["correct"], bucket["n"])
    return {
        "n": total,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": _ratio(tp, tp + fp),
        "recall": _ratio(tp, tp + fn),
        "f1": _ratio(2 * tp, 2 * tp + fp + fn),
        "false_match_rate_over_predicted": _ratio(fp, tp + fp),
        "false_promotion_rate_over_truth_nonmatched": _ratio(fp, fp + tn),
        "false_promotions": fp,
        "review_rate": _ratio(total - (tp + fp), total),
        "per_fault": per_fault,
    }
