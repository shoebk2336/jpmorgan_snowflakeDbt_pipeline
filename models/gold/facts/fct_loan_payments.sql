WITH payments AS (

    SELECT *
    FROM {{ ref('loan_payments') }}

),

loans AS (

    SELECT *
    FROM {{ ref('dim_loans') }}

),

enriched AS (

    SELECT
        p.payment_id,
        p.loan_id,
        l.customer_id,
        l.branch_id,
        l.loan_type,
        p.due_date,
        p.payment_date,
        p.scheduled_amount,
        p.paid_amount,
        p.currency,
        p.payment_status,
        p.updated_at,

        GREATEST(
            p.scheduled_amount - p.paid_amount, 0
        ) AS unpaid_scheduled_amount,

        CASE
            WHEN p.payment_date IS NOT NULL
            THEN GREATEST(
                DATEDIFF(
                    DAY,
                    p.due_date,
                    p.payment_date
                ), 0
            )
            ELSE NULL
        END AS days_late,

        CASE
            WHEN p.payment_status = 'MISSED' THEN 1
            ELSE 0
        END AS is_missed

    FROM payments p

    LEFT JOIN loans l
        ON p.loan_id = l.loan_id

)

SELECT * FROM enriched