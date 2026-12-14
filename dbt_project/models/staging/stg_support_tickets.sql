SELECT
    CAST(ticket_id AS BIGINT) AS ticket_id,
    CAST(customer_id AS BIGINT) AS customer_id,
    LOWER(TRIM(issue_type)) AS issue_type,
    TO_DATE(date_opened) AS date_opened,
    TO_DATE(date_resolved) AS date_resolved,
    LOWER(TRIM(status)) AS status,
    CAST(satisfaction_score AS INT) AS satisfaction_score,
    CAST(_ingested_at_utc AS TIMESTAMP) AS _ingested_at_utc
FROM {{ source('bronze', 'support_tickets') }}
WHERE ticket_id IS NOT NULL
