SELECT
    transaction_id,
    merchant_id,
    ROUND(amount_paise / 100.0, 2) AS amount_rupees,
    timestamp_utc,
    substr(payload_hash, 1, 12) AS payload_hash
FROM nessie.db.webhooks_dlq
ORDER BY timestamp_utc DESC
LIMIT 20
