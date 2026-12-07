# Grafana Churn Analytics Dashboard

The dashboard and its MySQL data source are provisioned automatically by Docker Compose.
No manual data-source creation, UID editing, or JSON import is required on a new installation.

## Automatic setup

1. Create `.env` from `.env.example` in the project root and set local credentials.
2. Start Grafana and MySQL:
   - `bash ./manage.sh monitoring start`, or
   - choose **Grafana & Monitoring -> Start Grafana + MySQL** in the management menu.
3. Open `http://localhost:3000` and sign in with `GRAFANA_USER` / `GRAFANA_PASSWORD` from `.env`.
4. Open **Dashboards -> Churn Analytics -> Real-Time Customer Churn Analytics**.

Provisioning files:
- `../grafana/provisioning/datasources/churn-mysql.yml` defines the `Churn MySQL` datasource with a fixed project UID.
- `../grafana/provisioning/dashboards/dashboards.yml` registers the dashboard provider.
- `provisioned/churn-analytics.json` is the JSON file mounted into Grafana.

The datasource uses the Docker-network address `db:3306`, database/user/password from `.env`, and a fixed UID shared across installations. This makes the dashboard portable between team members' computers.

## Manual import fallback

If provisioning is unavailable, use **Dashboards -> New -> Import** and upload `dashboard_export.json`. Select `Churn MySQL` if Grafana asks for a datasource.

## Dashboard contents

Nine panels cover total customers, at-risk customers, revenue at risk, churn rate, risk distribution, churned vs. retained customers, contract analysis, support-call risk distribution, and the top 25 at-risk customers.

The dashboard needs the analytical views/tables created by the SQL initialization and populated by the Spark streaming job. A running Grafana container alone does not mean the pipeline has produced data.
