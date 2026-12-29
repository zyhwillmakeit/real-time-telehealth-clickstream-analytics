# Databricks notebook source
# MAGIC %md
# MAGIC # Step 9: watermark, deduplicate and merge unique events
# MAGIC Use the classic cluster accepted in Step 8 (Runtime 13.3 LTS or later), with
# MAGIC fastavro==1.12.2 and requests==2.34.2 installed. Reads Delta only: no Kafka
# MAGIC or Schema Registry credentials are needed. See docs/09-deduplication.md.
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
if not (root / "pipelines").is_dir():
    root = root.parent
if not (root / "pipelines").is_dir():
    raise ValueError("Set repo_root to the workspace repository root")
sys.path.insert(0, str(root))
from pipelines.silver_events import WATERMARK_DELAY, start_events, watermark_metrics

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
directory = checkpoint.rstrip("/") + "_binding"
dbutils.fs.mkdirs(directory)
path = directory + "/source-sink.json"
if any(e.name == "source-sink.json" for e in dbutils.fs.ls(directory)):
    if json.loads(dbutils.fs.head(path)) != binding:
        raise ValueError("Checkpoint binding changed; review configuration")
else:
    dbutils.fs.put(path, json.dumps(binding, sort_keys=True), overwrite=False)

# COMMAND ----------
spark.conf.set("spark.sql.session.timeZone", "UTC")
query = start_events(spark, source, target, checkpoint)
query.awaitTermination()
metrics = watermark_metrics([json.loads(p.json) for p in query.recentProgress])
print({"query_id": str(query.id), "run_id": str(query.runId), **metrics})

# COMMAND ----------
# MAGIC %md
# MAGIC ## Reconcile against the pre-watermark source
# MAGIC Run while S02 is stopped. `unexpected` and `duplicate_ids` must be 0. `missing`
# MAGIC must be 0 unless `dropped_by_watermark` explains it: those events remain in the
# MAGIC source and are repaired by reconciliation, not by resetting this checkpoint.
# COMMAND ----------
result = spark.sql(f"""
    WITH expected AS (
        SELECT DISTINCT get_json_object(event_json, '$.event_id') AS event_id
        FROM {source} WHERE route = 'valid')
    SELECT
        (SELECT count(*) FROM {source} WHERE route = 'valid') AS valid_deliveries,
        (SELECT count(*) FROM expected) AS expected_events,
        (SELECT count(*) FROM {target}) AS stored_events,
        (SELECT count(*) FROM expected LEFT ANTI JOIN {target} USING (event_id)) AS missing,
        (SELECT count(*) FROM {target} LEFT ANTI JOIN expected USING (event_id)) AS unexpected,
        (SELECT count(*) - count(DISTINCT event_id) FROM {target}) AS duplicate_ids
""").first().asDict()
print(result)
if result["unexpected"] or result["duplicate_ids"]:
    raise ValueError("Step 9 reconciliation failed; keep the checkpoint and investigate")
if result["missing"]:
    print("REVIEW: compare missing with dropped_by_watermark across all runs")
