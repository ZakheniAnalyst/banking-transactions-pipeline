{{
    config(
        materialized='incremental',
        unique_key='card_txn_id',
        incremental_strategy='merge'
    )
}}

WITH card_txns AS (
    SELECT *
    FROM {{ ref('stg_card_transactions') }}
    {% if is_incremental() %}
    WHERE _ingested_at_utc >= (SELECT MAX(_ingested_at_utc) FROM {{ this }})
    {% endif %}
),
card_versions AS (
    SELECT
        card_sk,
        card_id,
        customer_id,
        account_id,
        credit_limit AS credit_limit_at_txn,
        valid_from,
        valid_to,
        ROW_NUMBER() OVER (PARTITION BY card_id ORDER BY valid_from ASC) AS version_rank
    FROM {{ ref('dim_cards') }}
)

SELECT
    ct.card_txn_id,
    ct.card_id,
    COALESCE(c_pit.card_sk, c_init.card_sk) AS card_sk,
    COALESCE(c_pit.customer_id, c_init.customer_id) AS customer_id,
    COALESCE(c_pit.account_id, c_init.account_id) AS account_id,
    COALESCE(c_pit.credit_limit_at_txn, c_init.credit_limit_at_txn) AS credit_limit_at_txn,
    ct.txn_timestamp,
    ct.txn_date,
    ct.merchant_category,
    ct.amount,
    ct.is_fraud,
    ct._ingested_at_utc
FROM card_txns ct
LEFT JOIN card_versions c_pit
    ON ct.card_id = c_pit.card_id
    AND ct.txn_timestamp >= c_pit.valid_from
    AND ct.txn_timestamp < c_pit.valid_to
LEFT JOIN card_versions c_init
    ON ct.card_id = c_init.card_id
    AND c_init.version_rank = 1
