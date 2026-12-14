{{
    config(
        materialized='incremental',
        unique_key='payment_id',
        incremental_strategy='merge'
    )
}}

WITH payments AS (
    SELECT *
    FROM {{ ref('stg_loan_payments') }}
    {% if is_incremental() %}
    WHERE _ingested_at_utc >= (SELECT MAX(_ingested_at_utc) FROM {{ this }})
    {% endif %}
),
loan_versions AS (
    SELECT
        loan_sk,
        loan_id,
        customer_id,
        branch_id,
        interest_rate AS interest_rate_at_payment,
        valid_from,
        valid_to,
        ROW_NUMBER() OVER (PARTITION BY loan_id ORDER BY valid_from ASC) AS version_rank
    FROM {{ ref('dim_loans') }}
)

SELECT
    p.payment_id,
    p.loan_id,
    COALESCE(l_pit.loan_sk, l_init.loan_sk) AS loan_sk,
    COALESCE(l_pit.customer_id, l_init.customer_id) AS customer_id,
    COALESCE(l_pit.branch_id, l_init.branch_id) AS branch_id,
    COALESCE(l_pit.interest_rate_at_payment, l_init.interest_rate_at_payment) AS interest_rate_at_payment,
    p.payment_date,
    p.amount_paid,
    p.principal_component,
    p.interest_component,
    ROUND(p.amount_paid - (p.principal_component + p.interest_component), 2) AS reconciliation_diff,
    p.late_payment_flag,
    p._ingested_at_utc
FROM payments p
LEFT JOIN loan_versions l_pit
    ON p.loan_id = l_pit.loan_id
    AND CAST(p.payment_date AS TIMESTAMP) >= l_pit.valid_from
    AND CAST(p.payment_date AS TIMESTAMP) < l_pit.valid_to
LEFT JOIN loan_versions l_init
    ON p.loan_id = l_init.loan_id
    AND l_init.version_rank = 1
