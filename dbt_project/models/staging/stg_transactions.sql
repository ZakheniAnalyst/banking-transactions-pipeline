SELECT
    CAST(transaction_id AS BIGINT) AS transaction_id,
    CAST(account_id AS BIGINT) AS account_id,
    TO_TIMESTAMP(txn_date) AS txn_timestamp,
    TO_DATE(txn_date) AS txn_date,
    LOWER(TRIM(txn_type)) AS txn_type,
    CAST(amount AS DECIMAL(18, 2)) AS amount,
    LOWER(TRIM(channel)) AS channel,
    LOWER(TRIM(merchant_category)) AS merchant_category,
    CAST(_ingested_at_utc AS TIMESTAMP) AS _ingested_at_utc
FROM {{ source('bronze', 'transactions') }}
WHERE transaction_id IS NOT NULL
