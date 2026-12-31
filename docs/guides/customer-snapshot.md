# Customer snapshot and current dimension

Status: implemented and tested on local Spark 4.0.1, Delta 4.0.0 and PostgreSQL 16.
**Not yet run in Databricks** or against the hosted source database.

## Direction

`source.customer_master` → one consistent extract → checks → `customer_snapshot`
history → Type 1 merge → `dim_customer_current`.

Code is in [`customer_snapshot.py`](../../telehealth/batch/customer_snapshot.py). The
runner is [`ingest_customers.py`](../../notebooks/ingest_customers.py), scheduled by
[`customer_snapshot.template.json`](../../jobs/customer_snapshot.template.json).

| Table | Content |
|---|---|
| `bronze.customer_snapshot` | Every extracted row, keyed by `snapshot_id` and `customer_id`; append-only |
| `bronze.customer_snapshot_log` | One row per attempt with status, error codes and counts; append-only |
| `silver.dim_customer_current` | Current row per customer, including deleted customers |

## Extraction

The row count and the rows are read in one read-only `REPEATABLE READ` transaction, so
changes made during the extract cannot cause a mismatch. `snapshot_at` is the database
clock, not the cluster clock.

## Publication

A snapshot is published by a single Delta commit. That commit writes the new
`snapshot_id` to every row, so a reader sees one complete snapshot, never a mixture.
A rejected snapshot is logged, fails the job and leaves the dimension unchanged.

| Error code | Meaning |
|---|---|
| `ROW_COUNT_INVALID` | Fewer or more rows arrived than the source counted |
| `SNAPSHOT_EMPTY` | The source table is empty |
| `PUBLISHED_CUSTOMER_ABSENT` | A published customer is missing from the extract |
| `UPDATED_AT_REGRESSED` | A customer is older than its published version, for example after a source restore |
| `SNAPSHOT_NOT_NEWER` | An equal or newer snapshot is already published |
| Contract codes such as `VALUE_NOT_ALLOWED` | A row violates the [customer contract](../data-contract.md#customer-master-contract) |

The log stores each code with its number of occurrences, not customer IDs. The rows
themselves are in `customer_snapshot` under the same `snapshot_id`.

## Deleted customers

The source marks deletion with `is_deleted`. The dimension keeps such a customer as a
tombstone, with its attributes, so past events can still be interpreted. Absence is
never treated as deletion: the source does not remove rows, so it means a bad extract.
If a customer is ever physically removed from the source, every later snapshot is
rejected until someone decides how to handle it.

## What to do in Databricks

1. Create a PostgreSQL user with only `USAGE` on schema `source` and `SELECT` on
   `source.customer_master`. The cluster must be able to reach the database.
2. Store the host, database, user and password as secrets. The notebook widgets hold
   the secret names.
3. Install `psycopg[binary]==3.3.5` on the cluster and run the notebook. Expect
   `PUBLISHED`, with `inserted` equal to the source row count.
4. Run it again. Expect `PUBLISHED` with `inserted = 0` and `changed = 0`.
5. Load the deterministic update with `scripts.update_customers --load-postgres` and
   run again. For the default scenario expect 100 inserted, 350 changed and 50 deleted.
6. Create the job from the template. It runs at 7 and 37 minutes past each hour and is
   paused until you enable it.

Customer freshness is the current time minus `max(snapshot_at)` in the dimension. The
60-minute target has not been measured.

## Local verification

```bash
pip install -r requirements.txt -r requirements-spark-test.txt
TEST_POSTGRES_DSN="host=localhost user=postgres dbname=postgres" \
  python -m pytest -q tests/test_customer_snapshot.py
```

The PostgreSQL tests create and drop their own database, and are skipped when
`TEST_POSTGRES_DSN` is not set. Use a local server, never the hosted source.
