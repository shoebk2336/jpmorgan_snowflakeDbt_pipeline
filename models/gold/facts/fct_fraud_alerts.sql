WITH alerts AS (

    SELECT *
    FROM {{ ref('fraud_alerts') }}

),

transactions AS (

    SELECT *
    FROM {{ ref('fct_transactions') }}

),

enriched AS (

    SELECT
        f.alert_id,
        f.transaction_id,
        t.account_id,
        t.customer_id,
        t.branch_id,
        t.transaction_date,
        t.amount AS transaction_amount,
        t.currency,
        t.transaction_type,
        t.channel,

        f.alert_date,
        f.rule_code,
        f.risk_score,
        f.review_status,
        f.updated_at,

        CASE
            WHEN f.risk_score >= 80 THEN 'HIGH'
            WHEN f.risk_score >= 50 THEN 'MEDIUM'
            WHEN f.risk_score IS NOT NULL THEN 'LOW'
            ELSE 'UNKNOWN'
        END AS alert_risk_category

    FROM alerts f

    LEFT JOIN transactions t
        ON f.transaction_id = t.transaction_id

)

SELECT * FROM enriched