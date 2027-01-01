# Databricks notebook source
# MAGIC %md
# MAGIC # Publish the current customer snapshot
# MAGIC Runs B01 once: extract `source.customer_master`, check it, then update the current
# MAGIC customer dimension. A rejected snapshot is logged, leaves the dimension unchanged
# MAGIC and fails this run. Requires psycopg[binary]==3.3.5 as a cluster library and a
# MAGIC read-only database user. See docs/guides/customer-snapshot.md.
# COMMAND ----------
import sys
from pathlib import Path

for name, default in {
    "repo_root": "",
    "history": "workspace.bronze.customer_snapshot",
    "log": "workspace.bronze.customer_snapshot_log",
    "dimension": "workspace.silver.dim_customer_current",
    "secret_scope": "telehealth",
    "host_secret": "postgres-host",
    "database_secret": "postgres-database",
    "user_secret": "postgres-user",
    "password_secret": "postgres-password",
    "port": "5432",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
root = Path(dbutils.widgets.get("repo_root") or Path.cwd())
if not (root / "telehealth").is_dir():
    root = root.parent
if not (root / "telehealth").is_dir():
    raise ValueError("Set repo_root to the workspace repository root")
sys.path.insert(0, str(root))
import psycopg

from telehealth.batch.customer_snapshot import (
    SnapshotTables,
    extract_customers,
    load_snapshot,
)

get = dbutils.widgets.get
tables = SnapshotTables(get("history"), get("log"), get("dimension"))


def secret(widget):
    return dbutils.secrets.get(get("secret_scope"), get(widget))


# COMMAND ----------
with psycopg.connect(
    host=secret("host_secret"),
    port=int(get("port")),
    dbname=secret("database_secret"),
    user=secret("user_secret"),
    password=secret("password_secret"),
    sslmode="require",
    connect_timeout=10,
) as connection:
    snapshot = extract_customers(connection)
result = load_snapshot(spark, snapshot, tables)
print(result)
if result["status"] != "PUBLISHED":
    raise ValueError(f"Customer snapshot rejected: {result['error_codes']}")
