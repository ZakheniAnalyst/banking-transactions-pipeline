SELECT
    employee_id,
    employee_name,
    branch_id,
    role,
    hire_date,
    salary
FROM {{ ref('stg_employees') }}
