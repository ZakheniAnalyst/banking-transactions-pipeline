-- Fails if any loan payment's principal + interest deviates from amount_paid by more than 1 cent
SELECT
    payment_id,
    loan_id,
    amount_paid,
    principal_component,
    interest_component,
    reconciliation_diff
FROM {{ ref('fct_loan_payments') }}
WHERE ABS(reconciliation_diff) > 0.01
