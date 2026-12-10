SELECT CAST(SUM(amount_paise) AS DOUBLE) / 100.0 AS volume_rupees
FROM nessie.db.webhooks
