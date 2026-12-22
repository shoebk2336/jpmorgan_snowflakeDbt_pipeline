SELECT
    transaction_date,
    branch_id,
    channel,
    currency,

    COUNT(*) AS total_transactions,

    SUM(
        CASE WHEN transaction_status = 'POSTED'
        THEN 1 ELSE 0 END
    ) AS posted_transactions,

    SUM(
        CASE WHEN transaction_status = 'DECLINED'
        THEN 1 ELSE 0 END
    ) AS declined_transactions,

    SUM(
        CASE WHEN direction = 'CREDIT'
            AND transaction_status = 'POSTED'
        THEN amount ELSE 0 END
    ) AS total_credit_amount,

    SUM(
        CASE WHEN direction = 'DEBIT'
            AND transaction_status = 'POSTED'
        THEN amount ELSE 0 END
    ) AS total_debit_amount,

    SUM(posted_amount) AS total_posted_volume,

    SUM(
        CASE WHEN transaction_status = 'POSTED'
        THEN signed_amount ELSE 0 END
    ) AS net_transaction_flow

FROM {{ ref('fct_transactions') }}

GROUP BY
    transaction_date,
    branch_id,
    channel,
    currency