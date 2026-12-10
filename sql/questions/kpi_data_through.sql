SELECT date_format(
    MAX(try_cast(timestamp_utc AS TIMESTAMP)),
    '%Y-%m-%d'
) AS data_through
FROM nessie.db.webhooks
