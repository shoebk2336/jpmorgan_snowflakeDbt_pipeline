WITH raw_data AS (

    SELECT *
    FROM {{ source('banking', 'customers') }}

),

cleaned AS (

    SELECT
        TRIM(customer_id) AS customer_id,
        INITCAP(TRIM(first_name)) AS first_name,
        INITCAP(TRIM(last_name)) AS last_name,
        LOWER(TRIM(email)) AS email,
        TRY_TO_DATE(TO_VARCHAR(date_of_birth)) AS date_of_birth,
        INITCAP(TRIM(city)) AS city,
        UPPER(TRIM(state)) AS state,
        UPPER(TRIM(country)) AS country,
        UPPER(TRIM(customer_segment)) AS customer_segment,
        UPPER(TRIM(kyc_status)) AS kyc_status,
        UPPER(TRIM(risk_tier)) AS risk_tier,
        TRIM(home_branch_id) AS home_branch_id,
        TRY_TO_DATE(TO_VARCHAR(created_date)) AS created_date,
        TRY_TO_TIMESTAMP_NTZ(TO_VARCHAR(updated_at)) AS updated_at

    FROM raw_data

),

deduplicated AS (

    SELECT *
    FROM cleaned
    WHERE NULLIF(customer_id, '') IS NOT NULL

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY customer_id
        ORDER BY updated_at DESC NULLS LAST
    ) = 1

)

SELECT * FROM deduplicated