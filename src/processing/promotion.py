# ruff: noqa: S608 -- UPDATE/view SQL interpolates only the _qualified_table
# validated table, _sql_str-escaped ids, and float()-coerced scores.
"""Apply promotion-matcher decisions to the webhook table.

Called by pipeline.run_daily after the exact MERGE and the residual demote,
before the drift/SLO gates, and only when PROMOTION_MATCHER_ENABLED is on.
Feeds ``matcher.candidate_pairs_sql`` two temp views modelled on the
``bank_settlements`` / ``bank_statements`` batch views reconcile creates:

- ``promotion_settlements``: the folded ``bank_settlements`` frame (provider,
  utr, bank_ref_id and all), minus settlements whose exact webhook row is
  already MATCHED -- a promotion must never compete with the exact match.
- ``promotion_webhooks``: webhook rows still open to a second opinion.
  Synthetic settlement placeholders (gateway_status ``UNKNOWN``, written by
  the exact MERGE's INSERT arm) are excluded there: they are settlement
  rows wearing a webhook row's shape, not gateway evidence, and pairing a
  settlement with its own placeholder would be circular. This is also where
  the webhook side gets the ``provider`` / ``utr`` columns the matcher
  expects: rows whose producer never populated them stay NULL and simply
  never join, which is the conservative outcome. No provider is invented
  from the settlement side -- that would make the blocking join tautological.

Both views are dropped in this function's ``finally``, on every path, the
same way pipeline drops the bank views in its own finally.

Review-tier journaling choice: ``corrections.journal_correction`` requires a
non-empty ``approved_by`` described there as the second pair of eyes for a
money correction. A review-tier promotion applies no correction and changes
no status, so no human approval is claimed or fabricated here. The entry is
written with ``approved_by="promotion-matcher"`` -- the originating batch
system, recorded in ``details["originating_system"]`` -- plus
``applied=False`` / ``pending_human_approval=True``. A human must still
approve before any review-tier pair is ever applied; this journal row is a
queue entry, not a maker-checker approval.
"""

import logging

from src.common.schemas import (
    EXCEPTION_CURRENCY_MISMATCH,
    EXCEPTION_FEE_MISMATCH,
    EXCEPTION_LATE_UNRESOLVED,
    MATCHED,
    PENDING_RECONCILIATION,
)
from src.ingestion.ingest_webhooks import ensure_webhook_table
from src.processing.corrections import journal_correction
from src.processing.matcher import candidate_pairs_sql, decide, score_candidates
from src.processing.reconcile import _qualified_table, _sql_str

logger = logging.getLogger(__name__)

SETTLEMENT_VIEW = "promotion_settlements"
WEBHOOK_VIEW = "promotion_webhooks"
MATCH_METHOD = "promotion_matcher"
REVIEW_APPROVER = "promotion-matcher"

# Webhook statuses a promotion may still move. MATCHED is terminal for this
# pass, placeholders are synthetic (see module docstring), and reversals wait
# for a settlement contract that can express a matching debit.
_ELIGIBLE_STATUSES = (
    PENDING_RECONCILIATION,
    EXCEPTION_FEE_MISMATCH,
    EXCEPTION_CURRENCY_MISMATCH,
    EXCEPTION_LATE_UNRESOLVED,
)


def _row_dict(row) -> dict:
    return row.asDict() if hasattr(row, "asDict") else dict(row)


def _drop_views(spark) -> None:
    for name in (SETTLEMENT_VIEW, WEBHOOK_VIEW):
        try:
            spark.catalog.dropTempView(name)
        except Exception:
            logger.debug("no temp view to drop: %s", name, exc_info=True)


def apply_promotions(
    spark,
    table: str,
    *,
    batch_date: str,
    config,
    data_dir: str,
) -> dict:
    """Run one promotion pass for ``batch_date``; return applied/queued counts.

    Returns ``{"promoted_auto", "review_queued", "auto_from_statuses"}`` where
    ``auto_from_statuses`` counts, per pre-promotion webhook status, the
    settlement-side rows the auto tier moved -- pipeline folds those buckets
    into ``batch_MATCHED`` so the drift tiling still sums to the evaluated
    count. Review-tier rows stay in their exception status.
    """
    table = _qualified_table(table)
    # Ingestion ensures the table at startup; ensuring again here (idempotent)
    # means a pre-existing table gains the additive matcher columns on the
    # first enabled run instead of waiting for an ingestion restart.
    ensure_webhook_table(spark, table)
    eligible = ", ".join(f"'{s}'" for s in _ELIGIBLE_STATUSES)
    settlements_view_sql = f"""
        CREATE OR REPLACE TEMP VIEW {SETTLEMENT_VIEW} AS
        SELECT s.transaction_id, s.settled_amount_paise, s.settlement_date,
               s.instrument_type, s.merchant_id, s.currency, s.provider, s.utr,
               s.bank_ref_id
        FROM bank_settlements s
        WHERE s.settled_amount_paise IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM {table} m
              WHERE m.transaction_id = s.transaction_id
                AND m.reconciliation_status = '{MATCHED}'
          )
    """
    webhooks_view_sql = f"""
        CREATE OR REPLACE TEMP VIEW {WEBHOOK_VIEW} AS
        SELECT w.transaction_id, w.amount_paise, w.timestamp_utc,
               w.merchant_id, w.instrument_type, w.currency, w.provider, w.utr
        FROM {table} w
        WHERE w.reconciliation_status IN ({eligible})
          AND w.amount_paise > 0
          AND w.gateway_status <> 'UNKNOWN'
    """
    try:
        spark.sql(settlements_view_sql)
        spark.sql(webhooks_view_sql)
        sql = candidate_pairs_sql(
            SETTLEMENT_VIEW,
            WEBHOOK_VIEW,
            batch_date=batch_date,
            tolerance_paise=config.tolerance_paise,
            wide_band_paise=config.wide_band_paise,
        )
        rows = [_row_dict(r) for r in spark.sql(sql).collect()]
        if not rows:
            return {"promoted_auto": 0, "review_queued": 0, "auto_from_statuses": {}}

        scored = score_candidates(rows)
        decisions = decide(scored, config)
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

        auto_rows = [tops[sid] for sid, tier in decisions.items() if tier == "auto"]
        review_rows = [tops[sid] for sid, tier in decisions.items() if tier == "review"]

        # Snapshot the settlement-side status of each auto pair BEFORE flipping
        # anything: for a typo-id pair that is the EXCEPTION_MISSING_WEBHOOK
        # placeholder the exact MERGE inserted for the settlement, for a
        # same-id pair it is the webhook row's own exception status. Either
        # way it is the batch bucket pipeline must decrement.
        auto_from_statuses: dict[str, int] = {}
        if auto_rows:
            ids = ", ".join(
                f"'{_sql_str(str(r.get('settlement_transaction_id')))}'" for r in auto_rows
            )
            status_by_id = {
                str(d["transaction_id"]): str(d["reconciliation_status"])
                for d in (
                    _row_dict(r)
                    for r in spark.sql(
                        f"SELECT transaction_id, reconciliation_status FROM {table} "
                        f"WHERE transaction_id IN ({ids})"
                    ).collect()
                )
            }
            for row in auto_rows:
                status = status_by_id.get(str(row.get("settlement_transaction_id")))
                if status:
                    auto_from_statuses[status] = auto_from_statuses.get(status, 0) + 1

        for row in auto_rows:
            spark.sql(
                f"UPDATE {table} SET reconciliation_status = '{MATCHED}', "
                f"match_method = '{MATCH_METHOD}', "
                f"match_score = {float(row.get('score', 0.0)):.6f}, "
                f"score_margin = {float(row.get('margin', 0.0)):.6f} "
                f"WHERE transaction_id = '{_sql_str(str(row.get('webhook_transaction_id')))}' "
                f"AND reconciliation_status <> '{MATCHED}'"
            )

        for row in review_rows:
            journal_correction(
                data_dir,
                "promotion_review_queued",
                f"promotion-matcher batch {batch_date} review tier "
                f"(score >= review floor, below auto tau/margin): "
                f"settlement {row.get('settlement_transaction_id')} vs "
                f"webhook {row.get('webhook_transaction_id')}",
                approved_by=REVIEW_APPROVER,
                details={
                    "batch_date": batch_date,
                    "settlement_transaction_id": str(row.get("settlement_transaction_id")),
                    "webhook_transaction_id": str(row.get("webhook_transaction_id")),
                    "match_score": float(row.get("score", 0.0)),
                    "score_margin": float(row.get("margin", 0.0)),
                    "applied": False,
                    "pending_human_approval": True,
                    "originating_system": REVIEW_APPROVER,
                },
            )

        logger.info(
            "promotion matcher batch %s: promoted_auto=%d review_queued=%d",
            batch_date,
            len(auto_rows),
            len(review_rows),
        )
        return {
            "promoted_auto": len(auto_rows),
            "review_queued": len(review_rows),
            "auto_from_statuses": auto_from_statuses,
        }
    finally:
        _drop_views(spark)
