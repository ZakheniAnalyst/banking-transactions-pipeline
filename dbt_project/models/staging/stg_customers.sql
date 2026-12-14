SELECT
    CAST(customer_id AS BIGINT) AS customer_id,
    TRIM(name) AS customer_name,
    UPPER(TRIM(gender)) AS gender,
    TO_DATE(date_of_birth) AS date_of_birth,
    TRIM(city) AS city,
    TRIM(state) AS state,
    CAST(phone AS STRING) AS phone,
    LOWER(TRIM(email)) AS email,
    TRIM(occupation) AS occupation,
    CAST(annual_income AS DECIMAL(18, 2)) AS annual_income,
    TO_DATE(join_date) AS join_date,
    CAST(credit_score AS INT) AS credit_score,
    CAST(_ingested_at_utc AS TIMESTAMP) AS _ingested_at_utc
FROM {{ source('bronze', 'customers') }}
WHERE customer_id IS NOT NULL
