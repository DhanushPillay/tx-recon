from unittest.mock import patch

import pytest

from src.processing.matcher import (
    REVIEW_FLOOR,
    MatcherConfig,
    candidate_pairs_sql,
    decide,
    score_candidates,
)

pytestmark = pytest.mark.unit


def _stub_fee_engine():
    class StubEngine:
        # v1 has no merchant overrides; v2 negotiates merch_001 CREDIT_CARD at 180bps.
        rate_cards = [
            {
                "version": "v1",
                "effective_from": "2024-01-01",
                "default": {"mdr_rate_bps": 150, "gst_on_mdr": 18.0, "tolerance_paise": 1},
                "instruments": {
                    "UPI": {"mdr_rate_bps": 0, "gst_on_mdr": 0},
                    "CREDIT_CARD": {"mdr_rate_bps": 200, "gst_on_mdr": 18.0},
                },
                "merchants": {},
            },
            {
                "version": "v2",
                "effective_from": "2025-04-01",
                "default": {"mdr_rate_bps": 150, "gst_on_mdr": 18.0, "tolerance_paise": 1},
                "instruments": {
                    "UPI": {"mdr_rate_bps": 0, "gst_on_mdr": 0},
                    "CREDIT_CARD": {"mdr_rate_bps": 200, "gst_on_mdr": 18.0},
                },
                "merchants": {
                    "merch_001": {"CREDIT_CARD": {"mdr_rate_bps": 180, "gst_on_mdr": 18.0}}
                },
            },
        ]
        config = {"merchants": {}, "instruments": {}}

        def get_default_rate(self):
            return {"mdr_rate_bps": 150, "gst_on_mdr": 18.0, "tolerance_paise": 1}

    return StubEngine()


def _candidate_sql(**over):
    kw = dict(batch_date="2025-04-10", tolerance_paise=1, wide_band_paise=1000)
    kw.update(over)
    providers = {
        "default": {"lag_days": 2},
        "providers": {"razorpay": {"lag_days": 2}, "cashfree": {"lag_days": 1}},
    }
    with (
        patch("src.processing.matcher.get_fee_engine", return_value=_stub_fee_engine()),
        patch("src.processing.matcher.load_providers", return_value=providers),
    ):
        return candidate_pairs_sql("bank_settlements", "nessie.db.webhooks", **kw)


def test_candidate_pairs_sql_blocking_and_features():
    sql = _candidate_sql()
    upper = sql.upper()
    assert "FROM bank_settlements s" in sql
    assert "JOIN nessie.db.webhooks w" in sql
    # Blocking: same provider, merchant and currency, inside the provider lag window.
    assert "s.provider = w.provider" in sql
    assert "s.merchant_id = w.merchant_id" in sql
    assert "s.currency = w.currency" in sql
    assert "ABS(DATEDIFF" in upper
    assert "CASE s.provider" in sql
    assert "WHEN 'razorpay' THEN 2" in sql
    assert "WHEN 'cashfree' THEN 1" in sql
    assert "ELSE 2 END" in sql
    # The batch date pins the batch: nothing dated after it is a candidate.
    assert "DATE '2025-04-10'" in sql
    # Wide band is the outer filter on the best (smallest-abs) residual across cards.
    assert "ABS(residual_paise_best) <= 1000" in sql
    for col in (
        "settlement_transaction_id",
        "webhook_transaction_id",
        "residual_paise_best",
        "residual_bps_best",
        "cards_within_tolerance",
        "date_delta_days",
        "id_similarity",
        "utr_suffix_match",
        "instrument_match",
        "currency_match",
    ):
        assert f"AS {col}" in sql, col


def test_candidate_pairs_sql_expected_net_under_every_card():
    sql = _candidate_sql()
    # Fee arithmetic comes from the reconcile helpers, half-away-from-zero bps.
    assert "DIV 10000" in sql
    # v1/v2 standard CREDIT_CARD rate and the v2 merchant-specific rate both priced.
    assert "* 200 + 5000" in sql
    assert "'merch_001'" in sql and "* 180 + 5000" in sql
    # cards_within_tolerance counts cards whose expected net is within tolerance.
    assert "cards_within_tolerance" in sql
    assert sql.count("<= 1") >= 2


def test_candidate_pairs_sql_id_similarity_is_native_spark35():
    sql = _candidate_sql()
    # Spark 3.5.1 has no jaro-winkler; the approved substitute is levenshtein-based.
    assert "levenshtein(s.transaction_id, w.transaction_id)" in sql
    assert "JARO" not in sql.upper()
    assert "GREATEST(LENGTH(s.transaction_id), LENGTH(w.transaction_id), 1)" in sql


def test_candidate_pairs_sql_guards_unsafe_inputs():
    with pytest.raises(ValueError):
        _candidate_sql(batch_date="2025-04-10; DROP TABLE x")
    with (
        patch("src.processing.matcher.get_fee_engine", return_value=_stub_fee_engine()),
        patch("src.processing.matcher.load_providers", return_value={"providers": {}}),
        pytest.raises(ValueError),
    ):
        candidate_pairs_sql(
            "x; DROP TABLE y",
            "webhooks",
            batch_date="2025-04-10",
            tolerance_paise=1,
            wide_band_paise=1000,
        )
    with pytest.raises(ValueError):
        _candidate_sql(tolerance_paise=1, wide_band_paise=0)


def _row(settlement="S1", webhook="W1", **over):
    row = {
        "settlement_transaction_id": settlement,
        "webhook_transaction_id": webhook,
        "residual_paise_best": 0,
        "residual_bps_best": 0.0,
        "cards_within_tolerance": 1,
        "date_delta_days": 0,
        "id_similarity": 0.9,
        "utr_suffix_match": 1,
        "instrument_match": 1,
        "currency_match": 1,
    }
    row.update(over)
    return row


def _weak(**over):
    base = dict(
        residual_paise_best=5000,
        residual_bps_best=500.0,
        cards_within_tolerance=0,
        date_delta_days=2,
        id_similarity=0.1,
        utr_suffix_match=0,
        instrument_match=0,
    )
    base.update(over)
    return base


CFG = MatcherConfig(tau_auto=0.85, margin_delta=0.10)


def test_config_defaults():
    cfg = MatcherConfig(tau_auto=0.85, margin_delta=0.10)
    assert cfg.tolerance_paise == 1
    assert cfg.wide_band_paise == 1000 and cfg.wide_band_paise > cfg.tolerance_paise
    with pytest.raises(TypeError):
        MatcherConfig()  # tau_auto / margin_delta have no defaults
    with pytest.raises(ValueError):
        MatcherConfig(tau_auto=1.5, margin_delta=0.10)


def test_perfect_except_typo_auto():
    rows = [_row(webhook="tx_00012X1"), _row(webhook="W_other", **_weak())]
    scored = score_candidates(rows)
    top = max(scored, key=lambda r: r["score"])
    assert top["score"] >= CFG.tau_auto
    assert top["margin"] >= CFG.margin_delta
    assert top["mutual_best"] is True
    assert decide(scored, CFG) == {"S1": "auto"}


def test_two_equal_candidates_review():
    scored = score_candidates([_row(webhook="W1"), _row(webhook="W2")])
    assert scored[0]["score"] == scored[1]["score"]
    assert scored[0]["margin"] == 0.0
    assert all(r["mutual_best"] is False for r in scored)
    assert decide(scored, CFG) == {"S1": "review"}


def test_currency_conflict_never_auto():
    scored = score_candidates([_row(currency_match=0)])
    assert decide(scored, CFG)["S1"] != "auto"
    # Incomparable units are not a plausible pair, so they are not queued either.
    assert decide(scored, CFG) == {"S1": "none"}


def test_residual_beyond_tolerance_under_all_cards_never_auto():
    row = _row(residual_paise_best=250, residual_bps_best=25.0, cards_within_tolerance=0)
    scored = score_candidates([row])
    assert decide(scored, CFG)["S1"] != "auto"
    # A generous tau cannot override the guard; within-wide-band stays reviewable.
    lenient = MatcherConfig(tau_auto=0.5, margin_delta=0.10)
    assert decide(scored, lenient) == {"S1": "review"}


def test_non_mutual_best_not_auto():
    rows = [_row("S1", "W1"), _row("S2", "W1", id_similarity=1.0)]
    scored = score_candidates(rows)
    s1 = next(r for r in scored if r["settlement_transaction_id"] == "S1")
    assert s1["mutual_best"] is False
    out = decide(scored, CFG)
    assert out["S1"] == "review"
    assert out["S2"] == "auto"


def test_tied_webhook_claims_nothing_auto():
    scored = score_candidates([_row("S1", "W1"), _row("S2", "W1")])
    out = decide(scored, CFG)
    assert out == {"S1": "review", "S2": "review"}


def test_below_review_floor_none():
    scored = score_candidates([_row(**_weak())])
    assert scored[0]["score"] < REVIEW_FLOOR
    assert decide(scored, CFG) == {"S1": "none"}


def test_score_candidates_copies_and_ranks_both_sides():
    rows = [_row("S1", "W1"), _row("S1", "W2", **_weak()), _row("S2", "W2")]
    scored = score_candidates(rows)
    assert "score" not in rows[0]  # inputs are not mutated
    assert all(0.0 <= r["score"] <= 1.0 for r in scored)
    s1_top = next(r for r in scored if r["webhook_transaction_id"] == "W1")
    assert s1_top["is_best_for_settlement"] is True
    assert s1_top["is_best_for_webhook"] is True
    assert s1_top["webhook_margin"] == s1_top["score"]
    assert decide([], CFG) == {}
    assert score_candidates([]) == []


def test_decide_scores_raw_rows_when_score_missing():
    assert decide([_row()], CFG) == {"S1": "auto"}
