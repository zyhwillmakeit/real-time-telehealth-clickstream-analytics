# Databricks notebook source
# MAGIC %md
# MAGIC # Add customer context to unique events
# MAGIC Runs S04 once, then checks that every event was enriched exactly once. Publish a
# MAGIC customer snapshot with `ingest_customers` first; without one this run fails and can
# MAGIC be repeated. Install fastavro==1.12.2 and requests==2.34.2 on the cluster.
# MAGIC See docs/guides/customer-enrichment.md.
# COMMAND ----------
import sys
from pathlib import Path

for name, default in {
    "repo_root": "",
    "source": "workspace.silver.clickstream_events",
    "dimension": "workspace.silver.dim_customer_current",
    "target": "workspace.silver.clickstream_enriched",
    "checkpoint": "/Volumes/workspace/ops/stream_checkpoints/s04/v1",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
root = Path(dbutils.widgets.get("repo_root") or Path.cwd())
if not (root / "telehealth").is_dir():
    root = root.parent
if not (root / "telehealth").is_dir():
    raise ValueError("Set repo_root to the workspace repository root")
sys.path.insert(0, str(root))
from telehealth.streaming.config import bind_checkpoint
from telehealth.streaming.enrichment import enrichment_report, start_enrichment

source, dimension, target, checkpoint = [
    dbutils.widgets.get(n).strip()
    for n in ("source", "dimension", "target", "checkpoint")
]
bind_checkpoint(
    dbutils.fs,
    checkpoint,
    {"source": source, "dimension": dimension, "target": target},
)

# COMMAND ----------
spark.conf.set("spark.sql.session.timeZone", "UTC")
query = start_enrichment(spark, source, dimension, target, checkpoint)
query.awaitTermination()
print({"query_id": str(query.id), "run_id": str(query.runId), "status": "COMPLETED"})

# COMMAND ----------
# MAGIC %md
# MAGIC ## Check coverage
# MAGIC Run while S03 is stopped: an event that S04 has not read yet counts as missing.
# COMMAND ----------
result = enrichment_report(spark.read.table(source), spark.read.table(target))
print(result)
if result["status"] != "PASS":
    raise ValueError("Enrichment coverage failed; keep the checkpoint and investigate")
