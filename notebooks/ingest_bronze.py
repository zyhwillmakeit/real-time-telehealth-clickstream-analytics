# Databricks notebook source
# MAGIC %md
# MAGIC # Ingest Kafka deliveries into Bronze
# MAGIC Runs the S01 stream once (`available_now`) or continuously (`processing_time`).
# MAGIC The Databricks Runtime supplies Spark, Kafka and Delta; nothing to install.
# MAGIC Never delete the checkpoint or recreate the target to resolve a restart issue.
# MAGIC See docs/guides/bronze-ingestion.md.
# COMMAND ----------
import sys
from pathlib import Path

for name, default in {
    "repo_root": "",
    "bootstrap_servers": "",
    "topic": "telehealth-clickstream",
    "table": "telehealth_dev.bronze.clickstream_raw",
    "checkpoint": "",
    "secret_scope": "",
    "api_key_secret": "kafka-api-key",
    "api_secret_secret": "kafka-api-secret",
    "mode": "available_now",
    "max_offsets": "10000",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
root = Path(dbutils.widgets.get("repo_root") or Path.cwd())
if not (root / "telehealth").is_dir():
    root = root.parent
if not (root / "telehealth").is_dir():
    raise ValueError("Set repo_root to the workspace repository root")
sys.path.insert(0, str(root))
from telehealth.streaming.bronze_kafka import BronzeConfig, start_bronze
from telehealth.streaming.config import bind_checkpoint

get = dbutils.widgets.get
config = BronzeConfig(
    bootstrap_servers=get("bootstrap_servers"),
    topic=get("topic"),
    table=get("table"),
    checkpoint=get("checkpoint"),
    mode=get("mode"),
    max_offsets=int(get("max_offsets")),
)
bind_checkpoint(
    dbutils.fs,
    config.checkpoint,
    {
        "bootstrap_servers": config.bootstrap_servers,
        "topic": config.topic,
        "table": config.table,
        "pipeline_version": 1,
    },
)

# COMMAND ----------
query = start_bronze(
    spark,
    config,
    dbutils.secrets.get(get("secret_scope"), get("api_key_secret")),
    dbutils.secrets.get(get("secret_scope"), get("api_secret_secret")),
)
print({"query_id": str(query.id), "run_id": str(query.runId), "mode": config.mode})
if config.mode == "available_now":
    query.awaitTermination()
    print("AvailableNow completed successfully")
else:
    print("Query running. Stop explicitly with query.stop() before restarting.")
