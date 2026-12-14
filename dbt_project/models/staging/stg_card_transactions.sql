SELECT
    CAST(card_txn_id AS BIGINT) AS card_txn_id,
    CAST(card_id AS BIGINT) AS card_id,
    TO_TIMESTAMP(txn_date) AS txn_timestamp,
    TO_DATE(txn_date) AS txn_date,
    LOWER(TRIM(merchant_category)) AS merchant_category,
    CAST(amount AS DECIMAL(18, 2)) AS amount,
    CAST(is_fraud AS INT) AS is_fraud,
    CAST(_ingested_at_utc AS TIMESTAMP) AS _ingested_at_utc
FROM {{ source('bronze', 'card_transactions') }}
WHERE card_txn_id IS NOT NULL
