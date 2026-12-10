SELECT
    CASE
        WHEN reconciliation_status = 'MATCHED' THEN 'Matched'
        WHEN reconciliation_status = 'EXCEPTION_FEE_MISMATCH' THEN 'Fee mismatch'
        WHEN reconciliation_status = 'EXCEPTION_MISSING_WEBHOOK' THEN 'Missing webhook'
        ELSE 'Other exception'
    END AS status_group,
    COUNT(*) AS n
FROM nessie.db.webhooks
GROUP BY 1
ORDER BY n DESC
