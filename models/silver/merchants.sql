WITH raw_data AS (

    SELECT *
    FROM {{ source('banking', 'merchants') }}

),

cleaned AS (

    SELECT
        TRIM(merchant_id) AS merchant_id,
        TRIM(merchant_name) AS merchant_name,
        UPPER(TRIM(merchant_category)) AS merchant_category,
        LPAD(TRIM(TO_VARCHAR(mcc)), 4, '0') AS mcc,
        INITCAP(TRIM(city)) AS city,
        UPPER(TRIM(state)) AS state,
        UPPER(TRIM(country)) AS country,
        TRY_TO_TIMESTAMP_NTZ(TO_VARCHAR(updated_at)) AS updated_at

    FROM raw_data

)

SELECT *
FROM cleaned
WHERE NULLIF(merchant_id, '') IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY merchant_id
    ORDER BY updated_at DESC NULLS LAST
) = 1