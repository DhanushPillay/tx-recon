SELECT
    COALESCE(instrument_type, 'UNKNOWN') AS instrument_type,
    COUNT(*) AS total,
    ROUND(
        100e0 * SUM(CASE WHEN reconciliation_status = 'MATCHED' THEN 1 ELSE 0 END) / COUNT(*),
        2
    ) AS match_rate_pct
FROM nessie.db.webhooks
GROUP BY 1
ORDER BY match_rate_pct ASC
