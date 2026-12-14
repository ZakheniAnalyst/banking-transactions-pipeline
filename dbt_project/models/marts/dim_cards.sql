SELECT
    dbt_scd_id AS card_sk,
    card_id,
    customer_id,
    account_id,
    card_type,
    issue_date,
    expiry_date,
    credit_limit,
    status,
    dbt_valid_from AS valid_from,
    COALESCE(dbt_valid_to, CAST('9999-12-31 23:59:59' AS TIMESTAMP)) AS valid_to,
    CASE WHEN dbt_valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current
FROM {{ ref('snap_cards') }}
