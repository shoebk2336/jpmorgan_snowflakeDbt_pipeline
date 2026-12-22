WITH raw_data AS (

    SELECT *
    FROM {{ source('banking', 'fraud_alert') }}

),

cleaned AS (

    SELECT
        TRIM(alert_id) AS alert_id,
        TRIM(transaction_id) AS transaction_id,
        TRY_TO_DATE(TO_VARCHAR(alert_date)) AS alert_date,
        UPPER(TRIM(rule_code)) AS rule_code,
        TRY_TO_NUMBER(TO_VARCHAR(risk_score)) AS risk_score,
        UPPER(TRIM(review_status)) AS review_status,
        TRY_TO_TIMESTAMP_NTZ(TO_VARCHAR(updated_at)) AS updated_at

    FROM raw_data

)

SELECT *
FROM cleaned
WHERE NULLIF(alert_id, '') IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY alert_id
    ORDER BY updated_at DESC NULLS LAST
) = 1
