"""Promotion matcher wiring: gated, default-off, before drift/SLO.

Mirrors tests/test_mart_publish_gate.py mocking: run_daily's legs are patched
at their home modules, and ordering is asserted by recording side effects.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from src.common.settings import Settings
from src.ingestion.ingest_webhooks import ensure_webhook_table
from src.pipeline import (
    _fold_promotions,
    _promotion_config,
    _promotion_enabled,
    _run_promotions,
    run_daily,
)
from src.processing.matcher import MatcherConfig
from src.processing.promotion import apply_promotions

pytestmark = pytest.mark.unit

NEW_COLUMNS = [
    "provider string",
    "utr string",
    "match_method string",
    "match_score double",
    "score_margin double",
]


# --- settings / env config ---------------------------------------------------


def test_promotion_matcher_defaults_off_in_settings():
    field = Settings.model_fields["promotion_matcher_enabled"]
    assert field.default is False


def test_promotion_config_defaults(monkeypatch):
    monkeypatch.delenv("PROMOTION_MATCHER_TAU", raising=False)
    monkeypatch.delenv("PROMOTION_MATCHER_MARGIN", raising=False)
    cfg = _promotion_config()
    assert cfg == MatcherConfig(tau_auto=0.85, margin_delta=0.10)


def test_promotion_config_reads_env(monkeypatch):
    monkeypatch.setenv("PROMOTION_MATCHER_TAU", "0.7")
    monkeypatch.setenv("PROMOTION_MATCHER_MARGIN", "0.2")
    cfg = _promotion_config()
    assert (cfg.tau_auto, cfg.margin_delta) == (0.7, 0.2)


@pytest.mark.parametrize(
    ("tau", "margin"),
    [("bogus", "0.2"), ("1.5", "0.2"), ("0.7", "-1"), ("0.7", "bogus"), ("0.7", "2")],
)
def test_promotion_config_invalid_env_falls_back(monkeypatch, tau, margin):
    monkeypatch.setenv("PROMOTION_MATCHER_TAU", tau)
    monkeypatch.setenv("PROMOTION_MATCHER_MARGIN", margin)
    cfg = _promotion_config()
    # The invalid half falls back; the valid half is honoured.
    assert cfg.tau_auto == (0.85 if tau in {"bogus", "1.5"} else 0.7)
    assert cfg.margin_delta == (0.10 if margin in {"-1", "bogus", "2"} else 0.2)


def test_promotion_enabled_env_wins_then_settings(monkeypatch):
    off = SimpleNamespace(promotion_matcher_enabled=False)
    on = SimpleNamespace(promotion_matcher_enabled=True)
    monkeypatch.delenv("PROMOTION_MATCHER_ENABLED", raising=False)
    assert _promotion_enabled(off) is False
    assert _promotion_enabled(on) is True
    monkeypatch.setenv("PROMOTION_MATCHER_ENABLED", "1")
    assert _promotion_enabled(off) is True
    monkeypatch.setenv("PROMOTION_MATCHER_ENABLED", "0")
    assert _promotion_enabled(on) is False
    monkeypatch.setenv("PROMOTION_MATCHER_ENABLED", "maybe")
    assert _promotion_enabled(on) is False


# --- counts folding ----------------------------------------------------------


def _counts(matched=90, fee=5, missing=5, evaluated=100):
    return {
        "settlement_rows_evaluated": evaluated,
        "missing_within_lag": 0,
        "batch_MATCHED": matched,
        "batch_EXCEPTION_FEE_MISMATCH": fee,
        "batch_EXCEPTION_MISSING_WEBHOOK": missing,
        "batch_match_rate": matched / evaluated,
    }


def _status_total(counts):
    return sum(v for k, v in counts.items() if k.startswith("batch_") and isinstance(v, int))


def test_fold_promotions_moves_buckets_and_recomputes_rate():
    counts = _counts()
    assert (
        _fold_promotions(counts, 2, {"EXCEPTION_MISSING_WEBHOOK": 1, "EXCEPTION_FEE_MISMATCH": 1})
        is None
    )
    assert counts["batch_MATCHED"] == 92
    assert counts["batch_EXCEPTION_MISSING_WEBHOOK"] == 4
    assert counts["batch_EXCEPTION_FEE_MISMATCH"] == 4
    assert counts["batch_match_rate"] == 0.92
    assert _status_total(counts) == 100


def test_fold_promotions_zero_is_no_op():
    counts = _counts()
    before = dict(counts)
    _fold_promotions(counts, 0, {})
    assert counts == before


# --- pipeline gating / ordering ----------------------------------------------


def _patched_pipeline(tmp_path, counts):
    spark = MagicMock()
    patches = (
        patch(
            "src.validation.validate_settlement.validate_latest_settlement",
            return_value=str(tmp_path / "curated_settlement_20250402.csv"),
        ),
        patch("src.common.config.get_spark_session", return_value=spark),
        patch("src.processing.reconcile.run_reconciliation", return_value=dict(counts)),
        patch("src.processing.residual.apply_residual", return_value=0),
        patch("src.processing.reconcile.maintain_tables", return_value={}),
    )
    return spark, patches


def test_run_daily_disabled_never_calls_matcher_and_counts_unchanged(tmp_path, monkeypatch):
    monkeypatch.delenv("PROMOTION_MATCHER_ENABLED", raising=False)
    counts = _counts(matched=100, fee=0, missing=0)
    spark, patches = _patched_pipeline(tmp_path, counts)
    with (
        patches[0],
        patches[1],
        patches[2],
        patches[3],
        patches[4],
        patch("src.processing.promotion.apply_promotions") as apply_mock,
    ):
        out = run_daily(date_str="2025-04-02")
    apply_mock.assert_not_called()
    assert "promoted_auto" not in out
    assert "review_queued" not in out
    assert out["batch_MATCHED"] == 100
    assert out["batch_match_rate"] == 1.0


def test_run_promotions_disabled_is_true_and_touches_nothing(monkeypatch):
    monkeypatch.delenv("PROMOTION_MATCHER_ENABLED", raising=False)
    counts = _counts()
    before = dict(counts)
    settings = SimpleNamespace(
        promotion_matcher_enabled=False,
        strict_slo=True,
        webhook_table="nessie.db.webhooks",
        project_root=".",
    )
    with patch("src.processing.promotion.apply_promotions") as apply_mock:
        assert _run_promotions(counts, MagicMock(), settings, "2025-04-02") is True
    apply_mock.assert_not_called()
    assert counts == before


def test_run_daily_enabled_promotes_before_drift_slo_and_mart(tmp_path, monkeypatch):
    monkeypatch.setenv("PROMOTION_MATCHER_ENABLED", "1")
    # 94% before promotion (under the 0.95 SLO): the auto promotion must be
    # folded in before the SLO gate reads the rate, or this batch is rejected.
    counts = _counts(matched=94, fee=5, missing=1)
    spark, patches = _patched_pipeline(tmp_path, counts)
    order: list[str] = []

    def _record(name, ret=None):
        def _fn(*a, **k):
            order.append(name)
            return ret

        return _fn

    promoted = {
        "promoted_auto": 1,
        "review_queued": 2,
        "auto_from_statuses": {"EXCEPTION_MISSING_WEBHOOK": 1},
    }
    with (
        patches[0],
        patches[1],
        patches[2],
        patch("src.processing.residual.apply_residual", side_effect=_record("residual", 0)),
        patches[4],
        patch(
            "src.processing.promotion.apply_promotions",
            side_effect=_record("promotions", promoted),
        ),
        patch("src.pipeline.check_batch_drift", side_effect=_record("drift")),
        patch("src.pipeline._slo_ok", side_effect=_record("slo", True)),
        patch("src.processing.reconcile.refresh_mart", side_effect=_record("mart")),
    ):
        out = run_daily(date_str="2025-04-02")
    assert order == ["residual", "promotions", "drift", "slo", "mart"]
    assert out["promoted_auto"] == 1
    assert out["review_queued"] == 2
    # Review-queue counts never move buckets; only the auto promotion does.
    assert out["batch_MATCHED"] == 95
    assert out["batch_EXCEPTION_MISSING_WEBHOOK"] == 0
    assert out["batch_match_rate"] == 0.95
    assert _status_total(out) == 100


# --- apply_promotions: auto updates, review journals, none untouched --------


def _row(settlement, webhook, **over):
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
        currency_match=1,
    )
    base.update(over)
    return base


class _FakeDF:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


def test_apply_promotions_auto_review_none(tmp_path):
    rows = [
        _row("S_auto", "W_auto"),
        _row("S_rev", "W_rev1"),
        _row("S_rev", "W_rev2"),
        _row("S_none", "W_none", **_weak()),
    ]
    spark = MagicMock()

    def _sql(sql):
        if sql == "CANDIDATE_SQL":
            return _FakeDF(rows)
        if "reconciliation_status FROM nessie.db.webhooks" in sql and "IN (" in sql:
            return _FakeDF(
                [{"transaction_id": "S_auto", "reconciliation_status": "EXCEPTION_MISSING_WEBHOOK"}]
            )
        return MagicMock()

    spark.sql.side_effect = _sql
    cfg = MatcherConfig(tau_auto=0.85, margin_delta=0.10)
    with (
        patch("src.processing.promotion.candidate_pairs_sql", return_value="CANDIDATE_SQL"),
        patch("src.processing.promotion.journal_correction") as journal,
    ):
        out = apply_promotions(
            spark,
            "nessie.db.webhooks",
            batch_date="2025-04-02",
            config=cfg,
            data_dir=str(tmp_path),
        )

    assert out == {
        "promoted_auto": 1,
        "review_queued": 1,
        "auto_from_statuses": {"EXCEPTION_MISSING_WEBHOOK": 1},
    }
    stmts = [c.args[0] for c in spark.sql.call_args_list if c.args]
    # Temp views expose the columns candidate_pairs_sql expects on both sides.
    assert any(
        "CREATE OR REPLACE TEMP VIEW promotion_webhooks" in s and "provider" in s and "utr" in s
        for s in stmts
    )
    assert any("CREATE OR REPLACE TEMP VIEW promotion_settlements" in s for s in stmts)
    # Auto: exactly the auto webhook row flipped, with provenance.
    updates = [s for s in stmts if s.startswith("UPDATE nessie.db.webhooks")]
    assert len(updates) == 1
    assert "W_auto" in updates[0]
    assert "reconciliation_status = 'MATCHED'" in updates[0]
    assert "match_method = 'promotion_matcher'" in updates[0]
    assert "match_score =" in updates[0] and "score_margin =" in updates[0]
    assert not any("W_rev" in s or "W_none" in s for s in updates)
    # Review: journaled once, pending human approval, nothing applied.
    journal.assert_called_once()
    kwargs = journal.call_args.kwargs
    assert kwargs["approved_by"] == "promotion-matcher"
    assert journal.call_args.args[1] == "promotion_review_queued"
    assert "2025-04-02" in journal.call_args.args[2]
    assert kwargs["details"]["applied"] is False
    assert kwargs["details"]["pending_human_approval"] is True
    assert kwargs["details"]["webhook_transaction_id"] in {"W_rev1", "W_rev2"}
    # Views are dropped in the finally, whatever the outcome above.
    dropped = [c.args[0] for c in spark.catalog.dropTempView.call_args_list]
    assert dropped == ["promotion_settlements", "promotion_webhooks"]


def test_apply_promotions_no_candidates_is_zeroes(tmp_path):
    spark = MagicMock()
    spark.sql.side_effect = lambda sql: _FakeDF([]) if sql == "CANDIDATE_SQL" else MagicMock()
    cfg = MatcherConfig(tau_auto=0.85, margin_delta=0.10)
    with (
        patch("src.processing.promotion.candidate_pairs_sql", return_value="CANDIDATE_SQL"),
        patch("src.processing.promotion.journal_correction") as journal,
    ):
        out = apply_promotions(
            spark,
            "nessie.db.webhooks",
            batch_date="2025-04-02",
            config=cfg,
            data_dir=str(tmp_path),
        )
    assert out == {"promoted_auto": 0, "review_queued": 0, "auto_from_statuses": {}}
    journal.assert_not_called()
    assert not any(c.args and str(c.args[0]).startswith("UPDATE") for c in spark.sql.call_args_list)


# --- schema evolution ---------------------------------------------------------


def test_ensure_webhook_table_adds_matcher_columns_idempotently():
    spark = MagicMock()
    spark.table.return_value.columns = []
    ensure_webhook_table(spark, "nessie.db.webhooks")
    stmts = [c.args[0] for c in spark.sql.call_args_list if c.args]
    create = next(s for s in stmts if "CREATE TABLE" in s)
    for col in NEW_COLUMNS:
        assert col in create
    alters = [s for s in stmts if s.startswith("ALTER TABLE")]
    assert alters[-len(NEW_COLUMNS) :] == [
        f"ALTER TABLE nessie.db.webhooks ADD COLUMN {c}" for c in NEW_COLUMNS
    ]


def test_ensure_webhook_table_no_alters_when_columns_present():
    spark = MagicMock()
    spark.table.return_value.columns = [
        "transaction_id",
        "duplicate_mutation_count",
        "last_duplicate_at",
        "currency",
        "provider",
        "utr",
        "match_method",
        "match_score",
        "score_margin",
    ]
    ensure_webhook_table(spark, "nessie.db.webhooks")
    alters = [
        c.args[0]
        for c in spark.sql.call_args_list
        if c.args and str(c.args[0]).startswith("ALTER TABLE")
    ]
    assert alters == []
