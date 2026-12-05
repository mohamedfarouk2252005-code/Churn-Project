CREATE OR REPLACE VIEW v_customers_at_risk AS
SELECT customer_id, customer_status, churn_label, contract, offer, age_group,
       tenure_group, risk_score, risk_level, risk_reasons, monthly_charge,
       customer_service_calls_1m, purchases_3m, event_timestamp
FROM customers_current_state
WHERE risk_level IN ('high', 'critical');

CREATE OR REPLACE VIEW v_risk_level_summary AS
SELECT risk_level, COUNT(*) AS customer_count,
       SUM(churn_label = 'Yes') AS churned_count,
       ROUND(AVG(risk_score), 2) AS avg_risk_score,
       ROUND(AVG(monthly_charge), 2) AS avg_monthly_charge
FROM customers_current_state
GROUP BY risk_level;

CREATE OR REPLACE VIEW v_segment_risk_summary AS
SELECT contract, age_group, tenure_group, risk_level,
       COUNT(*) AS customer_count,
       SUM(churn_label = 'Yes') AS churned_count,
       ROUND(AVG(risk_score), 2) AS avg_risk_score
FROM customers_current_state
GROUP BY contract, age_group, tenure_group, risk_level;

CREATE OR REPLACE VIEW v_risk_reasons AS
SELECT risk_level, risk_reasons, COUNT(*) AS customer_count,
       SUM(churn_label = 'Yes') AS churned_count
FROM customers_current_state
WHERE risk_reasons <> ''
GROUP BY risk_level, risk_reasons;

CREATE OR REPLACE VIEW v_pipeline_quality AS
SELECT (SELECT COUNT(*) FROM customers_current_state) AS state_rows,
       (SELECT COUNT(DISTINCT customer_id) FROM customers_current_state) AS distinct_customers,
       (SELECT COUNT(*) FROM dlq_errors) AS dlq_rows,
       (SELECT MAX(updated_at) FROM customers_current_state) AS last_state_update;
