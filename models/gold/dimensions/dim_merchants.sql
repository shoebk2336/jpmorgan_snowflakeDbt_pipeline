SELECT
    merchant_id,
    merchant_name,
    merchant_category,
    mcc,
    city,
    state,
    country

FROM {{ ref('merchants') }}