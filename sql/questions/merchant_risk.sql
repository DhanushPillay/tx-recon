-- Exception rupees only: PENDING rows are fresh, not at-risk, and reversal
-- rows carry negative amounts that would understate the sum.
SELECT
    merchant_id,
    COUNT(*) AS exceptions,
    CAST(SUM(amount_paise) AS DOUBLE) / 100.0 AS at_risk_rupees
FROM nessie.db.webhooks
WHERE reconciliation_status LIKE 'EXCEPTION_%'
  AND reconciliation_status <> 'EXCEPTION_REVERSAL'
GROUP BY merchant_id
ORDER BY at_risk_rupees DESC
LIMIT 10
