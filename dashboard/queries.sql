-- ============================================================================
-- Real-Time Customer Churn Analytics - Grafana Panel Queries
-- Database: churn_db (MySQL 8)
-- ============================================================================

-- 1. Total Customers (Stat)
SELECT COALESCE(state_rows, 0) AS value
FROM v_pipeline_quality;

-- 2. At-Risk Customers (Stat: Critical + High)
SELECT COALESCE(SUM(customer_count), 0) AS at_risk_customers
FROM v_risk_level_summary
WHERE risk_level IN ('critical', 'high');

-- 3. Monthly Revenue at Risk (Stat)
SELECT ROUND(SUM(customer_count * avg_monthly_charge), 0) AS revenue_at_risk
FROM v_risk_level_summary
WHERE risk_level IN ('critical', 'high');

-- 4. Overall Churn Rate % (Gauge)
SELECT ROUND(SUM(churned_count) * 100.0 / NULLIF(SUM(customer_count), 0), 2) AS churn_rate_pct
FROM v_risk_level_summary;

-- 5. Customers by Risk Level (Donut Chart)
SELECT
  SUM(CASE WHEN risk_level = 'critical' THEN customer_count ELSE 0 END) AS Critical,
  SUM(CASE WHEN risk_level = 'high' THEN customer_count ELSE 0 END) AS High,
  SUM(CASE WHEN risk_level = 'medium' THEN customer_count ELSE 0 END) AS Medium,
  SUM(CASE WHEN risk_level = 'low' THEN customer_count ELSE 0 END) AS Low
FROM v_risk_level_summary;

-- 6. Churned vs. Retained by Risk (Stacked Bar Chart)
SELECT
  risk_level,
  churned_count AS Churned,
  (customer_count - churned_count) AS Retained
FROM v_risk_level_summary
ORDER BY FIELD(risk_level, 'critical', 'high', 'medium', 'low');

-- 7. Churn Rate & Risk Score by Contract (Horizontal Bar Chart)
SELECT
  contract AS Contract,
  ROUND(SUM(churned_count) * 100.0 / NULLIF(SUM(customer_count), 0), 1) AS `Churn Rate %`,
  ROUND(COALESCE(SUM(avg_risk_score * customer_count), 0) / NULLIF(SUM(customer_count), 0), 1) AS `Avg Risk Score`
FROM churn_by_plan
GROUP BY contract
ORDER BY `Churn Rate %` DESC;

-- 8. Risk Distribution by Support Calls (100% Stacked Bar Chart)
SELECT
  support_engagement_tier AS `Support Tier`,
  ROUND(SUM(CASE WHEN risk_level = 'critical' THEN customer_count ELSE 0 END) * 100.0 / NULLIF(SUM(customer_count), 0), 1) AS `Critical %`,
  ROUND(SUM(CASE WHEN risk_level = 'high' THEN customer_count ELSE 0 END) * 100.0 / NULLIF(SUM(customer_count), 0), 1) AS `High %`,
  ROUND(SUM(CASE WHEN risk_level = 'medium' THEN customer_count ELSE 0 END) * 100.0 / NULLIF(SUM(customer_count), 0), 1) AS `Medium %`,
  ROUND(SUM(CASE WHEN risk_level = 'low' THEN customer_count ELSE 0 END) * 100.0 / NULLIF(SUM(customer_count), 0), 1) AS `Low %`
FROM churn_by_complaint
GROUP BY support_engagement_tier
ORDER BY SUM(CASE WHEN risk_level IN ('critical', 'high') THEN customer_count ELSE 0 END) * 1.0 / NULLIF(SUM(customer_count), 0) DESC;

-- 9. Top 25 Critical & High-Risk Customers (Action Table)
SELECT
  customer_id AS `Customer ID`,
  risk_level AS `Risk Level`,
  risk_score AS `Risk Score`,
  contract AS `Contract`,
  ROUND(monthly_charge, 2) AS `Monthly ($)`,
  customer_service_calls_1m AS `CS Calls (1M)`
FROM v_customers_at_risk
ORDER BY risk_score DESC, monthly_charge DESC
LIMIT 25;
