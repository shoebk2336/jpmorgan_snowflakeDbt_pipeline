SELECT
    loan_id,
    customer_id,
    branch_id,
    loan_type,
    principal_amount,
    annual_interest_rate_pct,
    term_months,
    currency,
    origination_date,
    loan_status,
    updated_at

FROM {{ ref('loans') }}