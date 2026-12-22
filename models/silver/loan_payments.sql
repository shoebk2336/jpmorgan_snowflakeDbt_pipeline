WITH raw_data AS (

    SELECT *
    FROM {{ source('banking', 'loan_payments') }}

),

cleaned AS (

    SELECT
        TRIM(payment_id) AS payment_id,
        TRIM(loan_id) AS loan_id,
        TRY_TO_DATE(TO_VARCHAR(due_date)) AS due_date,
        TRY_TO_DATE(TO_VARCHAR(payment_date)) AS payment_date,

        TRY_TO_DECIMAL(
            TO_VARCHAR(scheduled_amount), 18, 2
        ) AS scheduled_amount,

        TRY_TO_DECIMAL(
            TO_VARCHAR(paid_amount), 18, 2
        ) AS paid_amount,

        UPPER(TRIM(currency)) AS currency,
        UPPER(TRIM(payment_status)) AS payment_status,
        TRY_TO_TIMESTAMP_NTZ(TO_VARCHAR(updated_at)) AS updated_at

    FROM raw_data

)

SELECT *
FROM cleaned
WHERE NULLIF(payment_id, '') IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY payment_id
    ORDER BY updated_at DESC NULLS LAST
) = 1