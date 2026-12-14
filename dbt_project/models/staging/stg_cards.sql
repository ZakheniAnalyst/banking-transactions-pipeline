SELECT
    CAST(card_id AS BIGINT) AS card_id,
    CAST(customer_id AS BIGINT) AS customer_id,
    CAST(account_id AS BIGINT) AS account_id,
    LOWER(TRIM(card_type)) AS card_type,
    TO_DATE(issue_date) AS issue_date,
    TO_DATE(expiry_date) AS expiry_date,
    CAST(credit_limit AS DECIMAL(18, 2)) AS credit_limit,
    LOWER(TRIM(status)) AS status,
    CAST(_ingested_at_utc AS TIMESTAMP) AS _ingested_at_utc
FROM {{ source('bronze', 'cards') }}
WHERE card_id IS NOT NULL
