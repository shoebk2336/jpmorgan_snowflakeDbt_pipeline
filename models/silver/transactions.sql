WITH raw_data AS (

    SELECT *
    FROM {{ source('banking', 'transactions') }}

),

cleaned AS (

    SELECT
        TRIM(transaction_id) AS transaction_id,
        NULLIF(TRIM(account_id), '') AS account_id,
        NULLIF(TRIM(card_id), '') AS card_id,
        NULLIF(TRIM(merchant_id), '') AS merchant_id,

        COALESCE(
            TRY_TO_DATE(TO_VARCHAR(transaction_date), 'YYYY-MM-DD'),
            TRY_TO_DATE(TO_VARCHAR(transaction_date), 'DD-MM-YYYY')
        ) AS transaction_date,

        UPPER(TRIM(transaction_type)) AS transaction_type,
        UPPER(TRIM(direction)) AS direction,
        TRY_TO_DECIMAL(TO_VARCHAR(amount), 18, 2) AS amount,
        UPPER(TRIM(currency)) AS currency,
        UPPER(TRIM(channel)) AS channel,
        UPPER(TRIM(transaction_status)) AS transaction_status,
        TRY_TO_TIMESTAMP_NTZ(TO_VARCHAR(updated_at)) AS updated_at

    FROM raw_data

),

deduplicated AS (

    SELECT *
    FROM cleaned
    WHERE NULLIF(transaction_id, '') IS NOT NULL

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY transaction_id
        ORDER BY updated_at DESC NULLS LAST
    ) = 1

),

validated AS (

    SELECT *
    FROM deduplicated

    WHERE account_id IS NOT NULL
        AND transaction_date IS NOT NULL
        AND amount > 0
        AND direction IN ('CREDIT', 'DEBIT')
        AND transaction_status IN (
            'POSTED',
            'PENDING',
            'DECLINED'
        )

)

SELECT * FROM validated