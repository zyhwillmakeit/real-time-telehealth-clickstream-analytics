# Databricks notebook source
# MAGIC %md
# MAGIC # Validate deliveries and quarantine bad records
# MAGIC Runs the S02 stream once on a compatible classic Databricks Runtime cluster.
# MAGIC Install fastavro==1.12.2 and requests==2.34.2 as cluster libraries first.
# MAGIC Keep the repository telehealth/ package importable on Python workers.
# MAGIC The default source and checkpoint name existing cloud resources; do not rename them.
# COMMAND ----------
import sys
from pathlib import Path

for name, default in {
    "repo_root": "",
    "source": "workspace.bronze.clickstream_raw_day07_check02",
    "target": "workspace.silver.classified_deliveries",
    "checkpoint": "/Volumes/workspace/ops/stream_checkpoints/s02/v1",
    "app_id": "telehealth-s02-v1",
    "registry_url": "",
    "secret_scope": "",
    "registry_key_secret": "schema-registry-api-key",
    "registry_secret_secret": "schema-registry-api-secret",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
root = Path(dbutils.widgets.get("repo_root") or Path.cwd())
if not (root / "telehealth").is_dir():
    root = root.parent
if not (root / "telehealth").is_dir():
    raise ValueError("Set repo_root to the workspace repository root")
sys.path.insert(0, str(root))
from telehealth.streaming.config import bind_checkpoint, validate_names
from telehealth.streaming.event_validation import RegistryResolver
from telehealth.streaming.silver_validation import start_validation

source, target, checkpoint, app_id = [
    dbutils.widgets.get(n) for n in ("source", "target", "checkpoint", "app_id")
]
validate_names(source, target, checkpoint, app_id)
binding = {
    "source": source,
    "target": target,
    "app_id": app_id,
    "rule_version": "1.0.0",
}
bind_checkpoint(dbutils.fs, checkpoint, binding)
resolver = RegistryResolver(
    dbutils.widgets.get("registry_url"),
    dbutils.secrets.get(
        dbutils.widgets.get("secret_scope"), dbutils.widgets.get("registry_key_secret")
    ),
    dbutils.secrets.get(
        dbutils.widgets.get("secret_scope"),
        dbutils.widgets.get("registry_secret_secret"),
    ),
)
spark.conf.set("spark.sql.session.timeZone", "UTC")
query = start_validation(spark, source, target, checkpoint, app_id, resolver)
query.awaitTermination()
print({"query_id": str(query.id), "run_id": str(query.runId), "status": "COMPLETED"})

# COMMAND ----------
display(spark.sql(f"SELECT route, count(*) AS deliveries FROM {target} GROUP BY route"))
