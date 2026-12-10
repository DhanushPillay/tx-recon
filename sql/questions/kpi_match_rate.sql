-- Denominator is resolved rows only (matched + exceptions); PENDING rows are
-- still in flight and would dilute the rate. This is an all-time table rate,
-- not the per-batch gate rate in pipeline._slo_ok.
SELECT ROUND(
    CAST(SUM(CASE WHEN reconciliation_status = 'MATCHED' THEN 1 ELSE 0 END) AS DOUBLE)
        / NULLIF(SUM(CASE WHEN reconciliation_status = 'MATCHED'
                           OR reconciliation_status LIKE 'EXCEPTION_%'
                      THEN 1 ELSE 0 END), 0),
    4
) AS match_rate
FROM nessie.db.webhooks
