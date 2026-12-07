# Grafana Churn Analytics Dashboard

Real-time BI dashboard built on the MySQL views and aggregate tables populated by Spark Structured Streaming (`churn_db`).

## Files
- `dashboard_export.json`: Full Grafana dashboard export (9 panels across KPIs, risk distribution, contract & support impact, and top at-risk customers).
- `queries.sql`: Exact SQL queries backing each panel.
- `screenshots/`: Visual snapshots of the live dashboard.

## How to Open & Import
1. Ensure `db` (MySQL) and `grafana` containers are running (`docker compose up -d db grafana`).
2. Open Grafana at `http://localhost:3000` and log in using `GRAFANA_USER` / `GRAFANA_PASSWORD` from `.env`.
3. Ensure the MySQL data source (`Churn MySQL`) is connected to `db:3306` (`churn_db`).
4. Go to **Dashboards -> New -> Import**, upload `dashboard_export.json`, select the `Churn MySQL` data source, and click **Import**.
