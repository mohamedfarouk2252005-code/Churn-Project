# Database and QA test report

## Scope

This report covers Fawzy's database boundary: state storage, timestamp-guarded
upsert, staging, summaries, views, and basic pipeline invariants.

## Implemented checks

- A micro-batch is deduplicated by `customer_id` and newest `event_timestamp`.
- Rows are written to `stg_customers` before the state insert.
- An older incoming timestamp cannot overwrite a newer state row.
- Summary tables are rebuilt from `customers_current_state`, so replay duplicates
  do not inflate customer counts.
- Risk levels are checked against the official 0/30/60/80 thresholds.
- The state table contains no empty customer IDs and no negative scores.
- `scripts/verify_pipeline.py` can compare dataset-specific expected row counts
  when they are supplied as command-line arguments.

## How to run

```text
pip install -r scripts/requirements.txt
bash scripts/init_db.sh
python scripts/verify_pipeline.py
```

For a known contract export, add its expected counts explicitly, for example:

```text
python scripts/verify_pipeline.py --expected-state-rows 173099
```

The expected values must come from the current `docs/data_contract.md` and the
exact dataset export used for the replay. The assignment snapshot contains older
population counts, so this report does not silently assert those values.

## Environment limitation

Static Python syntax and SQL consistency checks were run locally. A full replay
requires Docker, MySQL, Kafka, NiFi and Spark to be running; that is an
integration run, not a unit test of the database module.
