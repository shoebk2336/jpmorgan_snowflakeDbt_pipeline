SELECT
    account_id,
    customer_id,
    branch_id,
    account_type,
    currency,
    account_status,
    opened_date,
    updated_at

FROM {{ ref('accounts') }}