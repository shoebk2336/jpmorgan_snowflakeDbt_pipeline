WITH raw_data AS (

    SELECT *
    FROM {{ source('banking', 'branches') }}

),

cleaned AS (

    SELECT
        TRIM(branch_id) AS branch_id,
        TRIM(branch_name) AS branch_name,
        INITCAP(TRIM(city)) AS city,
        UPPER(TRIM(state)) AS state,
        UPPER(TRIM(country)) AS country,
        INITCAP(TRIM(region)) AS region,
        UPPER(TRIM(branch_type)) AS branch_type,
        TRY_TO_DATE(TO_VARCHAR(opened_date)) AS opened_date,
        TRY_TO_TIMESTAMP_NTZ(TO_VARCHAR(updated_at)) AS updated_at

    FROM raw_data

)

SELECT *
FROM cleaned
WHERE NULLIF(branch_id, '') IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY branch_id
    ORDER BY updated_at DESC NULLS LAST
) = 1