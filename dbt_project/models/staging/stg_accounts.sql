SELECT
    CAST(account_id AS BIGINT) AS account_id,
    CAST(customer_id AS BIGINT) AS customer_id,
    CAST(branch_id AS BIGINT) AS branch_id,
    LOWER(TRIM(account_type)) AS account_type,
    CAST(balance AS DECIMAL(18, 2)) AS balance,
    TO_DATE(open_date) AS open_date,
    LOWER(TRIM(status)) AS status,
    CAST(_ingested_at_utc AS TIMESTAMP) AS _ingested_at_utc
FROM {{ source('bronze', 'accounts') }}
WHERE account_id IS NOT NULL
