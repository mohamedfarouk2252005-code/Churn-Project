# MySQL layer

`scripts/init_db.sh` executes these files alphabetically:

1. `01_schema.sql` creates the current-state, staging, DLQ, risk-flag and summary tables.
2. `02_indexes.sql` adds indexes used by state queries and Grafana.
3. `03_views.sql` creates dashboard-facing views.
4. `04_seed_plans.sql` seeds the contract reference values.

`customers_current_state` is the analytics source of truth. The Spark writer
deduplicates a micro-batch, stages it, and updates a customer only when the
incoming UTC `event_timestamp` is strictly newer.

The current contract in `docs/data_contract.md` is the source of truth for
fields and expected counts; older numbers in the assignment snapshot are not
used as database assertions.
