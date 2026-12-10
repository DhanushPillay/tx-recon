# ruff: noqa: S608 -- candidate SQL interpolates only validated identifiers,
# regex-checked/escaped dates, coerced ints, and helper-built fee CASEs.
"""Promotion matcher core: candidate SQL plus deterministic score/decide.

Call site (a later wiring PR, not this module): after the exact MERGE and the
residual demote have run, before the SLO/drift publish gates. Given the
settlements and webhooks that step left unmatched, this module proposes
one-to-one promotions for typo/truncation-class id faults (benchmark F1/F2).

Expected relations: both refs expose ``provider``, ``merchant_id`` and
``currency``; settlements also ``transaction_id``, ``settled_amount_paise``,
``settlement_date``, ``instrument_type``, ``utr``; webhooks also
``transaction_id``, ``amount_paise``, ``timestamp_utc``, ``instrument_type``,
``utr``. The current webhook table has no provider/utr columns yet, so the
wiring step must project views that supply them.

ID similarity deviation (approved): Spark 3.5.1 has no
``jaro_winkler_similarity`` (Spark 4.0+). The SQL substitute is
``1 - levenshtein(a, b) / greatest(length(a), length(b), 1)``, plus a
common-prefix tier bonus (+0.02 for a shared 4-char prefix, +0.04 for 8) and
+0.02 when the last 4 chars agree, capped to [0, 1]. Spark 3.5 has no
common-prefix function, hence the tier approximation.

Score (v1 rule score only; a logistic model is a later phase), weights sum
to 1: amount agreement 0.40, id_similarity 0.30, date proximity 0.10,
``cards_within_tolerance > 0`` 0.10, utr suffix match 0.05, instrument match
0.05. Amount agreement is 1.0 when any rate card prices the pair within
tolerance, else decays with |residual_bps_best| (or |residual_paise_best|
when bps is absent). A currency mismatch zeroes the amount and card terms.

``margin`` is, per settlement group, best minus second-best score (the sole
candidate's margin is its own score, second-best treated as 0);
``webhook_margin`` is the same per webhook. ``mutual_best`` requires being
the *unique* top score for both the settlement and the webhook. That is what
makes ``decide`` one-to-one by construction: a webhook (or settlement) has
at most one unique argmax, so at most one pair per side can be
``mutual_best``, with or without a positive margin_delta. Tied top scores
have margin 0 and are never mutual-best, hence never auto.

Hard guards in ``decide`` (never auto, regardless of score): currency
mismatch (``currency_match`` 0 when present, else differing
settlement/webhook currencies) and ``cards_within_tolerance == 0``. A
currency-mismatched top candidate decides ``none`` -- amounts in different
units are not a plausible pair to queue. Other non-auto tops at or above
``REVIEW_FLOOR`` decide ``review``; below it, ``none``. Settlements with no
candidate rows are absent from the result; callers treat absence as ``none``.
"""

import math
import re
from dataclasses import dataclass

from src.processing.batches import load_providers, provider_spec
from src.processing.fee_engine import get_fee_engine
from src.processing.reconcile import (
    _build_single_card_fee_sql,
    _merge_merchants,
    _qualified_table,
    _single_card,
    _sql_str,
    webhook_date_sql,
)

REVIEW_FLOOR = 0.5


@dataclass
class MatcherConfig:
    tau_auto: float
    margin_delta: float
    tolerance_paise: int = 1
    # Wide band for candidate generation only (auto still requires a card
    # within tolerance). 1000 paise = Rs 10: wide enough to surface
    # amount-noise / rate-change pairs for review, narrow enough that the
    # blocking join stays cheap. It is an absolute band, crude for very
    # large tickets; revisit when the logistic phase lands.
    wide_band_paise: int = 1000

    def __post_init__(self) -> None:
        if not 0.0 <= self.tau_auto <= 1.0:
            raise ValueError(f"tau_auto must be in [0, 1]: {self.tau_auto!r}")
        if not 0.0 <= self.margin_delta <= 1.0:
            raise ValueError(f"margin_delta must be in [0, 1]: {self.margin_delta!r}")
        if self.tolerance_paise < 0 or self.wide_band_paise < self.tolerance_paise:
            raise ValueError(
                "need 0 <= tolerance_paise <= wide_band_paise, got "
                f"tolerance_paise={self.tolerance_paise!r} wide_band_paise={self.wide_band_paise!r}"
            )


def _provider_lag_case_sql() -> str:
    try:
        cfg = load_providers()
    except (FileNotFoundError, ValueError):
        cfg = {"default": {}, "providers": {}}
    providers = cfg.get("providers") or {}
    whens = " ".join(
        f"WHEN '{_sql_str(p)}' THEN {int(provider_spec(cfg, str(p)).get('lag_days', 2))}"
        for p in sorted(providers, key=str)
    )
    default = int(provider_spec(cfg, None).get("lag_days", 2))
    return f"CASE s.provider {whens} ELSE {default} END" if whens else str(default)


_ID_SIMILARITY_SQL = """
    CASE
        WHEN s.transaction_id IS NULL OR w.transaction_id IS NULL
            OR LENGTH(s.transaction_id) = 0 OR LENGTH(w.transaction_id) = 0 THEN 0.0
        ELSE LEAST(1.0, GREATEST(0.0,
            1.0 - CAST(levenshtein(s.transaction_id, w.transaction_id) AS DOUBLE)
                  / CAST(GREATEST(LENGTH(s.transaction_id), LENGTH(w.transaction_id), 1) AS DOUBLE)
            + CASE
                WHEN LENGTH(s.transaction_id) >= 8 AND LENGTH(w.transaction_id) >= 8
                    AND SUBSTRING(s.transaction_id, 1, 8) = SUBSTRING(w.transaction_id, 1, 8) THEN 0.04
                WHEN LENGTH(s.transaction_id) >= 4 AND LENGTH(w.transaction_id) >= 4
                    AND SUBSTRING(s.transaction_id, 1, 4) = SUBSTRING(w.transaction_id, 1, 4) THEN 0.02
                ELSE 0.0
              END
            + CASE
                WHEN LENGTH(s.transaction_id) >= 4 AND LENGTH(w.transaction_id) >= 4
                    AND SUBSTRING(s.transaction_id, LENGTH(s.transaction_id) - 3, 4)
                      = SUBSTRING(w.transaction_id, LENGTH(w.transaction_id) - 3, 4) THEN 0.02
                ELSE 0.0
              END
        ))
    END
"""


def _best_residual_sql(residual_cols: list[str]) -> str:
    """Signed residual of the card with the smallest absolute residual."""
    if len(residual_cols) == 1:
        return residual_cols[0]
    whens = " ".join(
        f"WHEN {' AND '.join(f'ABS({c}) <= ABS({o})' for o in residual_cols if o != c)} THEN {c}"
        for c in residual_cols[:-1]
    )
    return f"CASE {whens} ELSE {residual_cols[-1]} END"


def candidate_pairs_sql(
    settlements_ref: str,
    webhooks_ref: str,
    *,
    batch_date: str,
    tolerance_paise: int,
    wide_band_paise: int,
) -> str:
    """Spark SQL for candidate (settlement, webhook) pairs, features only.

    Blocking (all in SQL): same provider/merchant/currency,
    |settlement_date - webhook_date| within the provider's lag_days (the
    reconcile ``CASE s.provider ... ELSE <default>`` pattern over
    ``batches.provider_spec``), both dates on/before ``batch_date``, and the
    best |settled - expected-net| across *every* rate card within
    ``wide_band_paise``. Expected net per card reuses
    ``reconcile._build_single_card_fee_sql`` (half-away-from-zero bps, the
    same arithmetic as ``fee_engine.bps_amount``), with each card's own
    merchant overrides merged over the top-level ones. Date-pinned-to-batch
    keeps later batches' rows out of this batch's candidates.
    """
    settlements = _qualified_table(settlements_ref)
    webhooks = _qualified_table(webhooks_ref)
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", batch_date or ""):
        raise ValueError(f"Bad batch_date (want YYYY-MM-DD): {batch_date!r}")
    tolerance = int(tolerance_paise)
    wide = int(wide_band_paise)
    if tolerance < 0 or wide < tolerance:
        raise ValueError(f"need 0 <= tolerance_paise <= wide_band_paise, got {tolerance} / {wide}")

    fee_engine = get_fee_engine()
    top_merchants = (getattr(fee_engine, "config", None) or {}).get("merchants", {}) or {}
    cards = getattr(fee_engine, "rate_cards", None) or [_single_card(fee_engine)]
    residual_cols: list[str] = []
    residual_exprs: list[str] = []
    for i, card in enumerate(cards):
        merged = dict(card)
        merged["merchants"] = _merge_merchants(top_merchants, card.get("merchants", {}) or {})
        fee_sql, gst_sql, _ = _build_single_card_fee_sql(
            merged, "w.amount_paise", "s.instrument_type", "s.merchant_id"
        )
        col = f"residual_card_{i}"
        residual_cols.append(col)
        residual_exprs.append(
            f"(s.settled_amount_paise - (w.amount_paise - ({fee_sql}) - ({gst_sql}))) AS {col}"
        )

    best = _best_residual_sql(residual_cols)
    cards_within = (
        "("
        + " + ".join(f"CASE WHEN ABS({c}) <= {tolerance} THEN 1 ELSE 0 END" for c in residual_cols)
        + ")"
    )
    webhook_date = webhook_date_sql("w.timestamp_utc")
    batch = _sql_str(batch_date)
    lag_case = _provider_lag_case_sql()
    residuals_select = ",\n            ".join(residual_exprs)
    return f"""
        WITH paired AS (
            SELECT
                s.transaction_id AS settlement_transaction_id,
                w.transaction_id AS webhook_transaction_id,
                w.amount_paise AS webhook_amount_paise,
                ABS(DATEDIFF(to_date(s.settlement_date), {webhook_date})) AS date_delta_days,
                {_ID_SIMILARITY_SQL} AS id_similarity,
                CASE WHEN s.utr IS NOT NULL AND w.utr IS NOT NULL
                    AND LENGTH(s.utr) >= 4 AND LENGTH(w.utr) >= 4
                    AND SUBSTRING(s.utr, LENGTH(s.utr) - 3, 4)
                      = SUBSTRING(w.utr, LENGTH(w.utr) - 3, 4) THEN 1 ELSE 0 END AS utr_suffix_match,
                CASE WHEN s.instrument_type IS NOT NULL AND w.instrument_type IS NOT NULL
                    AND s.instrument_type = w.instrument_type THEN 1 ELSE 0 END AS instrument_match,
                CASE WHEN s.currency IS NOT NULL AND w.currency IS NOT NULL
                    AND s.currency = w.currency THEN 1 ELSE 0 END AS currency_match,
                {residuals_select}
            FROM {settlements} s
            JOIN {webhooks} w
                ON s.provider = w.provider
                AND s.merchant_id = w.merchant_id
                AND s.currency = w.currency
                AND ABS(DATEDIFF(to_date(s.settlement_date), {webhook_date})) <= ({lag_case})
                AND to_date(s.settlement_date) <= DATE '{batch}'
                AND {webhook_date} <= DATE '{batch}'
        ),
        featured AS (
            SELECT
                settlement_transaction_id,
                webhook_transaction_id,
                {best} AS residual_paise_best,
                CASE WHEN webhook_amount_paise IS NULL OR webhook_amount_paise = 0 THEN 0.0
                    ELSE CAST({best} AS DOUBLE) * 10000.0 / CAST(webhook_amount_paise AS DOUBLE)
                END AS residual_bps_best,
                {cards_within} AS cards_within_tolerance,
                date_delta_days,
                id_similarity,
                utr_suffix_match,
                instrument_match,
                currency_match
            FROM paired
        )
        SELECT
            settlement_transaction_id,
            webhook_transaction_id,
            residual_paise_best,
            residual_bps_best,
            cards_within_tolerance,
            date_delta_days,
            id_similarity,
            utr_suffix_match,
            instrument_match,
            currency_match
        FROM featured
        WHERE ABS(residual_paise_best) <= {wide}
    """


# Candidate feature columns, in candidate_pairs_sql output order (ids excluded).
LOGISTIC_FEATURES: tuple[str, ...] = (
    "residual_paise_best",
    "residual_bps_best",
    "cards_within_tolerance",
    "date_delta_days",
    "id_similarity",
    "utr_suffix_match",
    "instrument_match",
    "currency_match",
)


def _finite_float(value: object, name: str) -> float:
    try:
        out = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a finite number: {value!r}") from exc
    if not math.isfinite(out):
        raise ValueError(f"{name} must be a finite number: {value!r}")
    return out


def logistic_score_sql(coeffs: dict) -> str:
    """Spark SQL expression for the frozen logistic scorer (no MLlib).

    ``coeffs`` mirrors configs/matcher_logistic.json: ``intercept``,
    ``coefficients``/``means``/``stds`` keyed by feature, and ``feature_order``.
    Features are referenced as bare columns (a candidate_pairs_sql SELECT),
    standardized as ``(x - mean) / std``; a NULL feature coalesces to its
    training mean (a neutral 0 after standardization). The sigmoid is the
    branch-stable form, so extreme linear predictors saturate to 0/1 instead
    of overflowing EXP. Feature names must be plain identifiers and every
    number finite, so nothing unvalidated reaches the SQL text. This only
    produces a score: decide()'s hard guards still gate any auto promotion.
    """
    coefficients = coeffs.get("coefficients")
    if not isinstance(coefficients, dict) or not coefficients:
        raise ValueError("coeffs must carry a non-empty 'coefficients' mapping")
    means = coeffs.get("means") or {}
    stds = coeffs.get("stds") or {}
    if not isinstance(means, dict) or not isinstance(stds, dict):
        raise ValueError("'means' and 'stds' must be mappings keyed by feature")
    order = coeffs.get("feature_order")
    if order is None:
        features = [f for f in LOGISTIC_FEATURES if f in coefficients] + [
            str(f) for f in coefficients if f not in LOGISTIC_FEATURES
        ]
    elif isinstance(order, (list, tuple)) and order:
        features = [str(f) for f in order]
    else:
        raise ValueError("'feature_order' must be a non-empty sequence when present")
    intercept = _finite_float(coeffs.get("intercept", 0.0), "intercept")
    terms: list[str] = []
    seen: set[str] = set()
    for feat in features:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", feat):
            raise ValueError(f"bad feature column (want plain identifier): {feat!r}")
        if feat in seen:
            raise ValueError(f"duplicate feature in feature_order: {feat!r}")
        seen.add(feat)
        if feat not in coefficients:
            raise ValueError(f"missing coefficient for feature {feat!r}")
        coef = _finite_float(coefficients[feat], f"coefficient for {feat!r}")
        mean = _finite_float(means.get(feat, 0.0), f"mean for {feat!r}")
        std = _finite_float(stds.get(feat, 1.0), f"std for {feat!r}")
        if std <= 0:
            raise ValueError(f"std for {feat!r} must be > 0: {std!r}")
        terms.append(
            f"({coef!r} * ((COALESCE(CAST({feat} AS DOUBLE), {mean!r}) - {mean!r}) / {std!r}))"
        )
    linear = " + ".join([repr(intercept), *terms])
    return (
        f"CASE WHEN ({linear}) >= 0.0 THEN 1.0 / (1.0 + EXP(-({linear}))) "
        f"ELSE EXP({linear}) / (1.0 + EXP({linear})) END"
    )


def _clamp01(x: float) -> float:
    return min(1.0, max(0.0, float(x)))


def _num(row: dict, key: str, default: float = 0.0) -> float:
    value = row.get(key, default)
    if value is None:
        return default
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


def _flag(row: dict, key: str) -> float:
    value = row.get(key, 0)
    if isinstance(value, str):
        return 1.0 if value.strip().lower() in {"1", "true", "yes"} else 0.0
    return 1.0 if value else 0.0


def _currency_ok(row: dict) -> bool:
    if row.get("currency_match") is not None:
        return _flag(row, "currency_match") > 0
    settlement_currency = row.get("settlement_currency")
    webhook_currency = row.get("webhook_currency")
    if settlement_currency is not None and webhook_currency is not None:
        return str(settlement_currency).strip().upper() == str(webhook_currency).strip().upper()
    return True


def _cards_ok(row: dict) -> bool:
    if row.get("cards_within_tolerance") is None:
        return True
    return _num(row, "cards_within_tolerance") > 0


def _row_score(row: dict) -> float:
    currency_ok = _currency_ok(row)
    cards_within = (
        _num(row, "cards_within_tolerance")
        if row.get("cards_within_tolerance") is not None
        else 0.0
    )
    if not currency_ok:
        amount_score = 0.0
    elif cards_within > 0:
        amount_score = 1.0
    elif row.get("residual_bps_best") is not None:
        amount_score = 1.0 / (1.0 + abs(_num(row, "residual_bps_best")) / 50.0)
    elif row.get("residual_paise_best") is not None:
        amount_score = 1.0 / (1.0 + abs(_num(row, "residual_paise_best")) / 100.0)
    else:
        amount_score = 0.0
    cards_score = 1.0 if currency_ok and cards_within > 0 else 0.0
    date_score = 1.0 / (1.0 + abs(_num(row, "date_delta_days")))
    return _clamp01(
        0.40 * amount_score
        + 0.30 * _clamp01(_num(row, "id_similarity"))
        + 0.10 * date_score
        + 0.10 * cards_score
        + 0.05 * _flag(row, "utr_suffix_match")
        + 0.05 * _flag(row, "instrument_match")
    )


def score_candidates(rows: list[dict]) -> list[dict]:
    """Add score/margin/webhook_margin/is_best_*/mutual_best to copies of rows."""
    scored = [{**row, "score": _row_score(row)} for row in rows]

    def _groups(key: str) -> dict:
        groups: dict = {}
        for row in scored:
            groups.setdefault(row.get(key), []).append(float(row["score"]))
        return groups

    def _margin(scores: list[float]) -> float:
        ordered = sorted(scores, reverse=True)
        return ordered[0] - ordered[1] if len(ordered) > 1 else ordered[0]

    settlement_groups = _groups("settlement_transaction_id")
    webhook_groups = _groups("webhook_transaction_id")
    for row in scored:
        s_scores = settlement_groups[row.get("settlement_transaction_id")]
        w_scores = webhook_groups[row.get("webhook_transaction_id")]
        score = float(row["score"])
        row["margin"] = _margin(s_scores)
        row["webhook_margin"] = _margin(w_scores)
        row["is_best_for_settlement"] = score == max(s_scores)
        row["is_best_for_webhook"] = score == max(w_scores)
        row["mutual_best"] = bool(
            row["is_best_for_settlement"]
            and row["is_best_for_webhook"]
            and row["margin"] > 0
            and row["webhook_margin"] > 0
        )
    return scored


def decide(scored_rows: list[dict], config: MatcherConfig) -> dict[str, str]:
    """settlement_transaction_id -> 'auto' | 'review' | 'none' (see module docstring)."""
    if not scored_rows:
        return {}
    rows = (
        scored_rows
        if all("score" in r and "margin" in r and "mutual_best" in r for r in scored_rows)
        else score_candidates(scored_rows)
    )
    groups: dict = {}
    for row in rows:
        groups.setdefault(row.get("settlement_transaction_id"), []).append(row)

    out: dict[str, str] = {}
    for settlement_id, group in groups.items():
        top = sorted(
            group,
            key=lambda r: (-float(r.get("score", 0.0)), str(r.get("webhook_transaction_id", ""))),
        )[0]
        score = float(top.get("score", 0.0))
        if not _currency_ok(top):
            decision = "none"
        elif (
            score >= config.tau_auto
            and _num(top, "margin") >= config.margin_delta
            and bool(top.get("mutual_best"))
            and _cards_ok(top)
        ):
            decision = "auto"
        elif score >= REVIEW_FLOOR:
            decision = "review"
        else:
            decision = "none"
        out[str(settlement_id)] = decision
    return out
