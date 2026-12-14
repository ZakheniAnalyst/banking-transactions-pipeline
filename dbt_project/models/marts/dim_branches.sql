SELECT
    branch_id,
    branch_name,
    city,
    state,
    opened_date,
    ifsc_code
FROM {{ ref('stg_branches') }}
