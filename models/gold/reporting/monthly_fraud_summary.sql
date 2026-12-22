SELECT
    DATE_TRUNC('MONTH', alert_date)::DATE AS alert_month,
    branch_id,
    rule_code,

    COUNT(*) AS total_alerts,

    ROUND(AVG(risk_score), 2) AS avg_risk_score,

    SUM(
        CASE WHEN alert_risk_category = 'HIGH'
        THEN 1 ELSE 0 END
    ) AS high_risk_alerts,

    SUM(
        CASE WHEN review_status = 'OPEN'
        THEN 1 ELSE 0 END
    ) AS open_alerts,

    SUM(
        CASE WHEN review_status = 'UNDER_REVIEW'
        THEN 1 ELSE 0 END
    ) AS under_review_alerts,

    SUM(
        CASE WHEN review_status = 'CLOSED'
        THEN 1 ELSE 0 END
    ) AS closed_alerts

FROM {{ ref('fct_fraud_alerts') }}

GROUP BY
    alert_month,
    branch_id,
    rule_code