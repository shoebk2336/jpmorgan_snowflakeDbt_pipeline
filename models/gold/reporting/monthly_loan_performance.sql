SELECT
    DATE_TRUNC('MONTH', due_date)::DATE AS payment_month,
    branch_id,
    loan_type,
    currency,

    COUNT(*) AS total_scheduled_payments,

    SUM(scheduled_amount) AS total_scheduled_amount,

    SUM(paid_amount) AS total_paid_amount,

    SUM(unpaid_scheduled_amount) AS total_unpaid_amount,

    SUM(is_missed) AS missed_payments,

    SUM(
        CASE WHEN payment_status = 'LATE'
        THEN 1 ELSE 0 END
    ) AS late_payments,

    ROUND(
        SUM(is_missed) * 100.0
        / NULLIF(COUNT(*), 0), 2
    ) AS missed_payment_rate_pct,

    ROUND(
        SUM(paid_amount) * 100.0
        / NULLIF(SUM(scheduled_amount), 0), 2
    ) AS collection_rate_pct

FROM {{ ref('fct_loan_payments') }}

GROUP BY
    payment_month,
    branch_id,
    loan_type,
    currency