SELECT
    dbt_scd_id AS customer_sk,
    customer_id,
    customer_name,
    gender,
    date_of_birth,
    city,
    state,
    phone,
    email,
    occupation,
    annual_income,
    join_date,
    credit_score,
    dbt_valid_from AS valid_from,
    COALESCE(dbt_valid_to, CAST('9999-12-31 23:59:59' AS TIMESTAMP)) AS valid_to,
    CASE WHEN dbt_valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current
FROM {{ ref('snap_customers') }}
