WITH bounds AS (
    SELECT MAX(try_cast(timestamp_utc AS TIMESTAMP)) AS max_ts
    FROM nessie.db.webhooks
)
SELECT
    CAST(try_cast(timestamp_utc AS TIMESTAMP) AS DATE) AS day,
    COUNT(*) AS total,
    ROUND(
        100e0 * SUM(CASE WHEN reconciliation_status = 'MATCHED' THEN 1 ELSE 0 END) / COUNT(*),
        2
    ) AS match_rate_pct
FROM nessie.db.webhooks
CROSS JOIN bounds
WHERE try_cast(timestamp_utc AS TIMESTAMP) >= date_add('day', -90, bounds.max_ts)
GROUP BY 1
ORDER BY 1
