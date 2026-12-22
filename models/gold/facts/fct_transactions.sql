WITH transactions AS (

    SELECT *
    FROM {{ ref('transactions') }}

),

accounts AS (

    SELECT *
    FROM {{ ref('dim_accounts') }}

),

enriched AS (

    SELECT
        t.transaction_id,
        t.account_id,
        a.customer_id,
        a.branch_id,
        t.card_id,
        t.merchant_id,
        t.transaction_date,
        t.transaction_type,
        t.direction,
        t.amount,
        t.currency,
        t.channel,
        t.transaction_status,
        t.updated_at,

        CASE
            WHEN t.direction = 'CREDIT' THEN t.amount
            WHEN t.direction = 'DEBIT' THEN -t.amount
        END AS signed_amount,

        CASE
            WHEN t.transaction_status = 'POSTED'
            THEN t.amount
            ELSE 0
        END AS posted_amount

    FROM transactions t

    LEFT JOIN accounts a
        ON t.account_id = a.account_id

)

SELECT * FROM enriched