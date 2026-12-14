{{
    config(
        materialized='incremental',
        unique_key='ticket_id',
        incremental_strategy='merge'
    )
}}

SELECT
    ticket_id,
    customer_id,
    issue_type,
    date_opened,
    date_resolved,
    CASE
        WHEN date_resolved IS NOT NULL THEN DATEDIFF(date_resolved, date_opened)
        ELSE NULL
    END AS resolution_days,
    status,
    satisfaction_score,
    _ingested_at_utc
FROM {{ ref('stg_support_tickets') }}
{% if is_incremental() %}
WHERE _ingested_at_utc >= (SELECT MAX(_ingested_at_utc) FROM {{ this }})
{% endif %}
