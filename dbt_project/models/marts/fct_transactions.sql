{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        incremental_strategy='merge'
    )
}}

WITH txns AS (
    SELECT *
    FROM {{ ref('stg_transactions') }}
    {% if is_incremental() %}
    WHERE _ingested_at_utc >= (SELECT MAX(_ingested_at_utc) FROM {{ this }})
    {% endif %}
),
acct_versions AS (
    SELECT
        account_sk,
        account_id,
        customer_id,
        branch_id,
        account_type,
        status AS account_status,
        valid_from,
        valid_to,
        ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY valid_from ASC) AS version_rank
    FROM {{ ref('dim_accounts') }}
)

SELECT
    t.transaction_id,
    t.account_id,
    COALESCE(a_pit.account_sk, a_init.account_sk) AS account_sk,
    COALESCE(a_pit.customer_id, a_init.customer_id) AS customer_id,
    COALESCE(a_pit.branch_id, a_init.branch_id) AS branch_id,
    t.txn_timestamp,
    t.txn_date,
    t.txn_type,
    t.amount,
    CASE
        WHEN t.txn_type IN ('deposit', 'credit', 'refund') THEN t.amount
        ELSE -t.amount
    END AS signed_amount,
    t.channel,
    t.merchant_category,
    t._ingested_at_utc
FROM txns t
LEFT JOIN acct_versions a_pit
    ON t.account_id = a_pit.account_id
    AND t.txn_timestamp >= a_pit.valid_from
    AND t.txn_timestamp < a_pit.valid_to
LEFT JOIN acct_versions a_init
    ON t.account_id = a_init.account_id
    AND a_init.version_rank = 1
