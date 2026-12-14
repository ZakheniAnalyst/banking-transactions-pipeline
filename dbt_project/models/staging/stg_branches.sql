SELECT
    CAST(branch_id AS BIGINT) AS branch_id,
    TRIM(branch_name) AS branch_name,
    TRIM(city) AS city,
    TRIM(state) AS state,
    TO_DATE(opened_date) AS opened_date,
    UPPER(TRIM(ifsc_code)) AS ifsc_code,
    CAST(_ingested_at_utc AS TIMESTAMP) AS _ingested_at_utc
FROM {{ source('bronze', 'branches') }}
WHERE branch_id IS NOT NULL
