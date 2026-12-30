# Databricks notebook source
# MAGIC %md
# MAGIC # Watermark, deduplicate and merge unique events
# MAGIC Use the classic cluster accepted for validation (Runtime 13.3 LTS or later), with
# MAGIC fastavro==1.12.2 and requests==2.34.2 installed. Reads Delta only: no Kafka
# MAGIC or Schema Registry credentials are needed. See docs/guides/event-deduplication.md.
# COMMAND ----------
import json
import sys
from pathlib import Path

for name, default in {
    "repo_root": "",
    "source": "workspace.silver.classified_deliveries",
    "target": "workspace.silver.clickstream_events",
    "checkpoint": "/Volumes/workspace/ops/stream_checkpoints/s03/v1",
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
from telehealth.streaming.reconciliation import reconcile
from telehealth.streaming.silver_events import (
    WATERMARK_DELAY,
    start_events,
    watermark_metrics,
)

source, target, checkpoint = [
    dbutils.widgets.get(n).strip() for n in ("source", "target", "checkpoint")
]
# The state key and delay are part of the checkpoint's identity: changing either
# requires a new checkpoint version, never an edit of this binding.
binding = {
    "source": source,
    "target": target,
    "state_key": "event_id",
    "watermark_delay": WATERMARK_DELAY,
}
bind_checkpoint(dbutils.fs, checkpoint, binding)

# COMMAND ----------
spark.conf.set("spark.sql.session.timeZone", "UTC")
query = start_events(spark, source, target, checkpoint)
query.awaitTermination()
metrics = watermark_metrics([json.loads(p.json) for p in query.recentProgress])
print({"query_id": str(query.id), "run_id": str(query.runId), **metrics})

# COMMAND ----------
# MAGIC %md
# MAGIC ## Reconcile against the pre-watermark source
# MAGIC Run while S02 is stopped. `PASS` means every valid event is stored once. `REVIEW`
# MAGIC means late events await repair or an event ID was reused with new content: the
# MAGIC events remain in the source, so never reset this checkpoint to recover them.
# COMMAND ----------
result = reconcile(spark.read.table(source), spark.read.table(target))
print(result)
if result["status"] == "FAILED":
    raise ValueError("Event reconciliation failed; keep the checkpoint and investigate")
