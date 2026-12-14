SELECT
    CAST(employee_id AS BIGINT) AS employee_id,
    TRIM(name) AS employee_name,
    CAST(branch_id AS BIGINT) AS branch_id,
    TRIM(role) AS role,
    TO_DATE(hire_date) AS hire_date,
    CAST(salary AS DECIMAL(18, 2)) AS salary,
    CAST(_ingested_at_utc AS TIMESTAMP) AS _ingested_at_utc
FROM {{ source('bronze', 'employees') }}
WHERE employee_id IS NOT NULL
