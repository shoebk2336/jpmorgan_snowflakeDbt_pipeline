WITH raw_data AS (

    SELECT *
    FROM {{ source('banking', 'loans') }}

),

cleaned AS (

    SELECT
        TRIM(loan_id) AS loan_id,
        TRIM(customer_id) AS customer_id,
        TRIM(branch_id) AS branch_id,
        UPPER(TRIM(loan_type)) AS loan_type,

        TRY_TO_DECIMAL(
            TO_VARCHAR(principal_amount), 18, 2
        ) AS principal_amount,

        TRY_TO_DECIMAL(
            TO_VARCHAR(annual_interest_rate_pct), 5, 2
        ) AS annual_interest_rate_pct,

        TRY_TO_NUMBER(
            TO_VARCHAR(term_months)
        ) AS term_months,

        UPPER(TRIM(currency)) AS currency,
        TRY_TO_DATE(TO_VARCHAR(origination_date)) AS origination_date,
        UPPER(TRIM(loan_status)) AS loan_status,
        TRY_TO_TIMESTAMP_NTZ(TO_VARCHAR(updated_at)) AS updated_at

    FROM raw_data

)

SELECT *
FROM cleaned
WHERE NULLIF(loan_id, '') IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY loan_id
    ORDER BY updated_at DESC NULLS LAST
) = 1