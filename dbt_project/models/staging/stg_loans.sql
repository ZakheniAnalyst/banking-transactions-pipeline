SELECT
    CAST(loan_id AS BIGINT) AS loan_id,
    CAST(customer_id AS BIGINT) AS customer_id,
    CAST(branch_id AS BIGINT) AS branch_id,
    LOWER(TRIM(loan_type)) AS loan_type,
    CAST(loan_amount AS DECIMAL(18, 2)) AS loan_amount,
    CAST(interest_rate AS DECIMAL(6, 3)) AS interest_rate,
    CAST(term_months AS INT) AS term_months,
    TO_DATE(start_date) AS start_date,
    LOWER(TRIM(status)) AS status,
    CAST(_ingested_at_utc AS TIMESTAMP) AS _ingested_at_utc
FROM {{ source('bronze', 'loans') }}
WHERE loan_id IS NOT NULL
