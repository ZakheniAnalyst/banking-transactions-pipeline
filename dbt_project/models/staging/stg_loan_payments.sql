SELECT
    CAST(payment_id AS BIGINT) AS payment_id,
    CAST(loan_id AS BIGINT) AS loan_id,
    TO_DATE(payment_date) AS payment_date,
    CAST(amount_paid AS DECIMAL(18, 2)) AS amount_paid,
    CAST(principal_component AS DECIMAL(18, 2)) AS principal_component,
    CAST(interest_component AS DECIMAL(18, 2)) AS interest_component,
    CAST(late_payment_flag AS INT) AS late_payment_flag,
    CAST(_ingested_at_utc AS TIMESTAMP) AS _ingested_at_utc
FROM {{ source('bronze', 'loan_payments') }}
WHERE payment_id IS NOT NULL
