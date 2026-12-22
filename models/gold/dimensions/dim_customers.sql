SELECT
    customer_id,
    CONCAT_WS(' ', first_name, last_name) AS customer_name,
    city,
    state,
    country,
    customer_segment,
    kyc_status,
    risk_tier,
    home_branch_id,
    created_date,
    updated_at

FROM {{ ref('customers') }}