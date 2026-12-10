SELECT
    date_trunc('month', try_cast(timestamp_utc AS TIMESTAMP)) AS month,
    CAST(SUM(CASE WHEN reconciliation_status = 'MATCHED' THEN amount_paise ELSE 0 END) AS DOUBLE) / 100.0 AS matched_rupees,
    CAST(SUM(CASE WHEN reconciliation_status = 'MATCHED' THEN 0 ELSE amount_paise END) AS DOUBLE) / 100.0 AS exception_rupees
FROM nessie.db.webhooks
GROUP BY 1
ORDER BY 1
