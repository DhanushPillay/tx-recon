SELECT
    transaction_id,
    merchant_id,
    instrument_type,
    ROUND(CAST(amount_paise AS DOUBLE) / 100.0, 2) AS amount_rupees,
    reconciliation_status,
    timestamp_utc,
    bank_ref_id
FROM nessie.db.webhooks
WHERE reconciliation_status != 'MATCHED'
ORDER BY amount_paise DESC
LIMIT 20
