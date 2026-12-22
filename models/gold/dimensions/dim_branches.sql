SELECT
    branch_id,
    branch_name,
    city,
    state,
    country,
    region,
    branch_type,
    opened_date

FROM {{ ref('branches') }}