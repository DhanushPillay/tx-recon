SELECT COUNT(*) AS exceptions
FROM nessie.db.webhooks
WHERE reconciliation_status LIKE 'EXCEPTION_%'
