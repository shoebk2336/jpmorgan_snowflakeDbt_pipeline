WITH raw_data AS (

    SELECT *
    FROM {{ source('banking', 'cards') }}

),

cleaned AS (

    SELECT
        TRIM(card_id) AS card_id,
        TRIM(account_id) AS account_id,
        UPPER(TRIM(card_type)) AS card_type,
        UPPER(TRIM(card_network)) AS card_network,
        UPPER(TRIM(card_status)) AS card_status,
        TRY_TO_DATE(TO_VARCHAR(issued_date)) AS issued_date,
        TRY_TO_TIMESTAMP_NTZ(TO_VARCHAR(updated_at)) AS updated_at

    FROM raw_data

)

SELECT *
FROM cleaned
WHERE NULLIF(card_id, '') IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY card_id
    ORDER BY updated_at DESC NULLS LAST
) = 1