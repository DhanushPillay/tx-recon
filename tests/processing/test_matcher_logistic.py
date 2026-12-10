# ruff: noqa: S608 -- probe SQL interpolates only the validated logistic expression.
import math

import pytest

from src.processing.matcher import (
    LOGISTIC_FEATURES,
    MatcherConfig,
    decide,
    logistic_score_sql,
)

pytestmark = pytest.mark.unit


def _coeffs(**over):
    coeffs = {
        "intercept": -0.5,
        "feature_order": ["residual_paise_best", "cards_within_tolerance", "id_similarity"],
        "coefficients": {
            "residual_paise_best": -0.01,
            "cards_within_tolerance": 1.0,
            "id_similarity": 2.0,
        },
        "means": {"residual_paise_best": 0.0, "cards_within_tolerance": 0.0, "id_similarity": 0.5},
        "stds": {
            "residual_paise_best": 100.0,
            "cards_within_tolerance": 1.0,
            "id_similarity": 0.25,
        },
    }
    coeffs.update(over)
    return coeffs


def _sigmoid(z):
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-z))
    e = math.exp(z)
    return e / (1.0 + e)


def test_logistic_features_match_candidate_columns():
    assert LOGISTIC_FEATURES == (
        "residual_paise_best",
        "residual_bps_best",
        "cards_within_tolerance",
        "date_delta_days",
        "id_similarity",
        "utr_suffix_match",
        "instrument_match",
        "currency_match",
    )


def test_logistic_score_sql_uses_stable_sigmoid():
    sql = logistic_score_sql(_coeffs())
    assert "CASE WHEN" in sql and ">= 0.0" in sql
    assert "EXP(-(" in sql  # positive branch never exponentiates a large positive
    assert "ELSE EXP(" in sql
    for feat in ("residual_paise_best", "cards_within_tolerance", "id_similarity"):
        assert f"CAST({feat} AS DOUBLE)" in sql
    assert "COALESCE" in sql


def test_logistic_score_sql_defaults_to_canonical_feature_subset():
    sql = logistic_score_sql({"intercept": 0.0, "coefficients": {"id_similarity": 1.5}})
    assert "id_similarity" in sql
    assert "residual_paise_best" not in sql


@pytest.mark.parametrize(
    "coeffs",
    [
        {},
        {"coefficients": {}},
        _coeffs(feature_order=["id_similarity; DROP TABLE x"]),
        _coeffs(feature_order=["missing_feature"]),
        _coeffs(feature_order=["id_similarity", "id_similarity"]),
        _coeffs(
            stds={"residual_paise_best": 0.0, "cards_within_tolerance": 1.0, "id_similarity": 1.0}
        ),
        _coeffs(intercept=float("inf")),
        _coeffs(
            coefficients={
                "residual_paise_best": float("nan"),
                "cards_within_tolerance": 1.0,
                "id_similarity": 2.0,
            }
        ),
    ],
)
def test_logistic_score_sql_rejects_bad_coeffs(coeffs):
    with pytest.raises(ValueError):
        logistic_score_sql(coeffs)


def _scored_row(**over):
    row = {
        "settlement_transaction_id": "S1",
        "webhook_transaction_id": "W1",
        "residual_paise_best": 0,
        "residual_bps_best": 0.0,
        "cards_within_tolerance": 1,
        "date_delta_days": 0,
        "id_similarity": 0.9,
        "utr_suffix_match": 1,
        "instrument_match": 1,
        "currency_match": 1,
        "score": 0.999,
        "margin": 0.999,
        "webhook_margin": 0.999,
        "mutual_best": True,
    }
    row.update(over)
    return row


def test_high_logistic_score_cannot_bypass_decide_guards():
    cfg = MatcherConfig(tau_auto=0.5, margin_delta=0.01)
    # A near-1 score fed through decide() still hits the hard guards.
    assert decide([_scored_row(cards_within_tolerance=0)], cfg)["S1"] == "review"
    assert decide([_scored_row(currency_match=0)], cfg)["S1"] == "none"
    assert decide([_scored_row()], cfg)["S1"] == "auto"


def _spark_rows():
    base = {feat: 0.0 for feat in LOGISTIC_FEATURES}
    base.update({"residual_paise_best": 0.0, "cards_within_tolerance": 0.0, "id_similarity": 0.5})
    rows = []
    for i, sim in enumerate((0.0, 0.5, 1.0)):
        rows.append({**base, "row_id": i, "id_similarity": sim})
    rows.append({**base, "row_id": 3, "id_similarity": 100.0})
    rows.append({**base, "row_id": 4, "id_similarity": -100.0})
    rows.append({**base, "row_id": 5, "id_similarity": None})
    return rows


def test_logistic_score_sql_spark_monotonic_and_overflow_safe(spark):
    spark.createDataFrame(_spark_rows()).createOrReplaceTempView("logistic_probe")
    sql = logistic_score_sql(_coeffs())
    got = [
        float(r["p"])
        for r in spark.sql(f"SELECT {sql} AS p FROM logistic_probe ORDER BY row_id").collect()
    ]
    # Rows 0..2: id_similarity 0 -> 0.5 -> 1.0 at its mean/std, other terms at their means.
    expected = [_sigmoid(-0.5 + 2.0 * ((sim - 0.5) / 0.25)) for sim in (0.0, 0.5, 1.0)]
    assert got[0] < got[1] < got[2]
    for g, e in zip(got[:3], expected, strict=True):
        assert g == pytest.approx(e, abs=1e-9)
    # NULL coalesces to the training mean, i.e. a neutral standardized 0.
    assert got[5] == pytest.approx(_sigmoid(-0.5), abs=1e-9)
    assert all(0.0 <= p <= 1.0 for p in got)

    extreme = logistic_score_sql(
        {
            "intercept": 0.0,
            "coefficients": {"id_similarity": 1000.0},
            "means": {"id_similarity": 0.0},
            "stds": {"id_similarity": 1.0},
            "feature_order": ["id_similarity"],
        }
    )
    got_extreme = [
        float(r["p"])
        for r in spark.sql(f"SELECT {extreme} AS p FROM logistic_probe ORDER BY row_id").collect()
    ]
    assert got_extreme[3] == 1.0  # linear predictor +100_000 saturates, never EXP(100_000)
    assert got_extreme[4] == 0.0
    assert all(0.0 <= p <= 1.0 for p in got_extreme)
