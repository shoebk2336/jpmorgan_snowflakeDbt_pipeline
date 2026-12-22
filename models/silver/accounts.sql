WITH raw_data AS (

    SELECT *
    FROM {{ source('banking', 'accounts') }}

),

cleaned AS (

    SELECT
        TRIM(account_id) AS account_id,
        TRIM(customer_id) AS customer_id,
        TRIM(branch_id) AS branch_id,
        UPPER(TRIM(account_type)) AS account_type,
        UPPER(TRIM(currency)) AS currency,
        UPPER(TRIM(account_status)) AS account_status,
        TRY_TO_DATE(TO_VARCHAR(opened_date)) AS opened_date,
        TRY_TO_TIMESTAMP_NTZ(TO_VARCHAR(updated_at)) AS updated_at

    FROM raw_data

)

SELECT *
FROM cleaned
WHERE NULLIF(account_id, '') IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY account_id
    ORDER BY updated_at DESC NULLS LAST
) = 1