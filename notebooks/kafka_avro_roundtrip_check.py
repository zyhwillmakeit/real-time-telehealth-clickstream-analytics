# Databricks notebook source
# MAGIC %md
# MAGIC # Kafka + Avro Live Validation
# MAGIC
# MAGIC This notebook validates:
# MAGIC
# MAGIC `Python producer → Confluent Schema Registry → Kafka → Databricks → Confluent framing → Avro decode → event reconciliation`
# MAGIC
# MAGIC **Pass criteria**
# MAGIC - Databricks can read `telehealth_analytics`.
# MAGIC - Magic byte is `00`.
# MAGIC - Schema ID matches the Registry ID from the producer run.
# MAGIC - The decoded `event_id` matches one `ACKNOWLEDGED` record in `delivery-report.json`.
# MAGIC
# MAGIC Bronze ingestion, checkpoints, watermarking, and deduplication are out of scope here.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Before running
# MAGIC
# MAGIC From `data/deliveries-live-01/delivery-report.json`, choose one `ACKNOWLEDGED` delivery and copy its:
# MAGIC - `event_id`
# MAGIC - `partition`
# MAGIC - `offset`
# MAGIC
# MAGIC Keep Kafka credentials in Databricks Secrets. Do not hard-code them in this notebook.

# COMMAND ----------

# Parameters
dbutils.widgets.text("topic", "telehealth_analytics")
dbutils.widgets.text("secret_scope", "telehealth")
dbutils.widgets.text("bootstrap_secret_key", "kafka-bootstrap-servers")
dbutils.widgets.text("api_key_secret_key", "kafka-api-key")
dbutils.widgets.text("api_secret_secret_key", "kafka-api-secret")
dbutils.widgets.text("expected_schema_id", "100001")
dbutils.widgets.text("expected_event_id", "")
dbutils.widgets.text("expected_partition", "")
dbutils.widgets.text("expected_offset", "")

TOPIC = dbutils.widgets.get("topic").strip()
SECRET_SCOPE = dbutils.widgets.get("secret_scope").strip()
BOOTSTRAP_SECRET_KEY = dbutils.widgets.get("bootstrap_secret_key").strip()
API_KEY_SECRET_KEY = dbutils.widgets.get("api_key_secret_key").strip()
API_SECRET_SECRET_KEY = dbutils.widgets.get("api_secret_secret_key").strip()
EXPECTED_SCHEMA_ID = int(dbutils.widgets.get("expected_schema_id"))

EXPECTED_EVENT_ID = dbutils.widgets.get("expected_event_id").strip()
partition_raw = dbutils.widgets.get("expected_partition").strip()
offset_raw = dbutils.widgets.get("expected_offset").strip()

if not EXPECTED_EVENT_ID or not partition_raw or not offset_raw:
    raise ValueError(
        "Fill expected_event_id, expected_partition, and expected_offset from delivery-report.json."
    )

EXPECTED_PARTITION = int(partition_raw)
EXPECTED_OFFSET = int(offset_raw)

print("Validation target")
print(" topic:", TOPIC)
print(" schema_id:", EXPECTED_SCHEMA_ID)
print(" event_id:", EXPECTED_EVENT_ID)
print(" partition:", EXPECTED_PARTITION)
print(" offset:", EXPECTED_OFFSET)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Build the Kafka connection
# MAGIC
# MAGIC Databricks uses shaded Kafka classes. With SASL/PLAIN, use the `kafkashaded.org.apache.kafka...PlainLoginModule` class.

# COMMAND ----------

kafka_bootstrap_servers = dbutils.secrets.get(
    scope=SECRET_SCOPE,
    key=BOOTSTRAP_SECRET_KEY,
)
kafka_api_key = dbutils.secrets.get(
    scope=SECRET_SCOPE,
    key=API_KEY_SECRET_KEY,
)
kafka_api_secret = dbutils.secrets.get(
    scope=SECRET_SCOPE,
    key=API_SECRET_SECRET_KEY,
)

kafka_options = {
    "kafka.bootstrap.servers": kafka_bootstrap_servers,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        "kafkashaded.org.apache.kafka.common.security.plain."
        "PlainLoginModule required "
        f'username="{kafka_api_key}" '
        f'password="{kafka_api_secret}";'
    ),
}

print("Kafka options prepared without printing credentials.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read the topic as a bounded batch
# MAGIC
# MAGIC This is a one-time check, so it uses `spark.read`. Continuous ingestion lives in `ingest_bronze`.

# COMMAND ----------

raw_df = (
    spark.read
        .format("kafka")
        .options(**kafka_options)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
)

print("Kafka batch reader created.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Inspect transport metadata
# MAGIC
# MAGIC Do not cast `value` to string. It contains Confluent-framed binary Avro.

# COMMAND ----------

from pyspark.sql import functions as F

inspection_df = (
    raw_df
    .select(
        "topic",
        "partition",
        "offset",
        "timestamp",
        F.length("value").alias("value_length"),
    )
    .orderBy("partition", "offset")
)

display(inspection_df)

assert inspection_df.limit(1).count() == 1, "No Kafka records were returned."

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Locate the acknowledged record
# MAGIC
# MAGIC Kafka records are uniquely located by topic + partition + offset.

# COMMAND ----------

target_raw = (
    raw_df
    .filter(
        (F.col("partition") == EXPECTED_PARTITION)
        & (F.col("offset") == EXPECTED_OFFSET)
    )
)

target_count = target_raw.count()
assert target_count == 1, (
    f"Expected exactly one record at partition={EXPECTED_PARTITION}, "
    f"offset={EXPECTED_OFFSET}, but found {target_count}."
)

display(
    target_raw.select(
        "topic",
        "partition",
        "offset",
        "timestamp",
        F.length("value").alias("value_length"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Inspect the 5-byte Confluent framing header
# MAGIC
# MAGIC Wire format:
# MAGIC
# MAGIC `[1 byte magic=0] [4 bytes big-endian schema ID] [Avro datum...]`

# COMMAND ----------

header_df = (
    target_raw
    .select(
        "topic",
        "partition",
        "offset",
        F.length("value").alias("value_length"),
        F.hex(F.substring("value", 1, 1)).alias("magic_hex"),
        F.hex(F.substring("value", 2, 4)).alias("schema_id_hex"),
    )
    .withColumn(
        "schema_id",
        F.conv(F.col("schema_id_hex"), 16, 10).cast("long"),
    )
)

display(header_df)

header = header_df.first()
assert header["value_length"] > 5, "Kafka value contains no Avro body."
assert header["magic_hex"] == "00", f"Unexpected magic byte: {header['magic_hex']}"
assert header["schema_id"] == EXPECTED_SCHEMA_ID, (
    f"Schema ID mismatch: expected {EXPECTED_SCHEMA_ID}, got {header['schema_id']}"
)

print("Confluent framing header: PASS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Strip the framing header
# MAGIC
# MAGIC Spark `substring` is 1-based, so the Avro body begins at byte 6.

# COMMAND ----------

framed_df = (
    target_raw
    .withColumn("magic_hex", F.hex(F.substring("value", 1, 1)))
    .withColumn("schema_id_hex", F.hex(F.substring("value", 2, 4)))
    .withColumn(
        "schema_id",
        F.conv(F.col("schema_id_hex"), 16, 10).cast("long"),
    )
    .withColumn(
        "avro_body",
        F.expr("substring(value, 6, length(value) - 5)"),
    )
)

display(
    framed_df.select(
        "partition",
        "offset",
        "magic_hex",
        "schema_id",
        F.length("value").alias("full_length"),
        F.length("avro_body").alias("avro_body_length"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Load the Avro V1 schema
# MAGIC
# MAGIC This embedded schema mirrors `contracts/events/clickstream_event_v1.avsc`.
# MAGIC
# MAGIC For a later production refactor, load that `.avsc` file directly from the checked-out repo to keep one schema source of truth.

# COMMAND ----------

schema_json = r'''
{
  "type": "record",
  "name": "TelehealthClickstreamEvent",
  "namespace": "com.telehealth.analytics.clickstream.v1",
  "doc": "Synthetic product analytics event. Contains no clinical or protected health information.",
  "fields": [
    {"name": "event_id", "type": "string", "doc": "Immutable business-event identifier. Retries reuse this value."},
    {
      "name": "event_name",
      "type": {
        "type": "enum",
        "name": "EventName",
        "symbols": [
          "specialty_searched",
          "provider_profile_viewed",
          "appointment_slot_viewed",
          "booking_started",
          "appointment_booked",
          "checkin_started",
          "waiting_room_entered",
          "video_visit_started",
          "video_connection_failed",
          "visit_completed"
        ]
      }
    },
    {"name": "event_time", "type": {"type": "long", "logicalType": "timestamp-micros"}},
    {"name": "received_at", "type": {"type": "long", "logicalType": "timestamp-micros"}},
    {"name": "anonymous_id", "type": ["null", "string"], "default": null},
    {"name": "customer_id", "type": ["null", "string"], "default": null},
    {"name": "session_id", "type": "string"},
    {"name": "booking_journey_id", "type": ["null", "string"], "default": null},
    {"name": "appointment_id", "type": ["null", "string"], "default": null},
    {
      "name": "scheduled_start_time",
      "type": ["null", {"type": "long", "logicalType": "timestamp-micros"}],
      "default": null
    },
    {"name": "provider_id", "type": ["null", "string"], "default": null},
    {"name": "device_type", "type": "string"},
    {"name": "platform", "type": "string"},
    {"name": "specialty", "type": ["null", "string"], "default": null},
    {"name": "schema_version", "type": "int", "default": 1}
  ]
}
'''

print("Avro schema loaded.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Decode the Avro datum

# COMMAND ----------

from pyspark.sql.avro.functions import from_avro

decoded_df = (
    framed_df
    .filter(F.col("magic_hex") == "00")
    .filter(F.col("schema_id") == EXPECTED_SCHEMA_ID)
    .select(
        "topic",
        "partition",
        "offset",
        "schema_id",
        from_avro(F.col("avro_body"), schema_json).alias("event"),
    )
)

event_df = (
    decoded_df
    .select(
        "topic",
        "partition",
        "offset",
        "schema_id",
        "event.*",
    )
)

display(
    event_df.select(
        "topic",
        "partition",
        "offset",
        "schema_id",
        "event_id",
        "event_name",
        "event_time",
        "received_at",
        "customer_id",
        "session_id",
        "provider_id",
        "device_type",
        "platform",
        "schema_version",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Reconcile with `delivery-report.json`
# MAGIC
# MAGIC This proves that the exact Kafka record acknowledged by the producer decodes to the same business `event_id` in Databricks.

# COMMAND ----------

verification_row = (
    event_df
    .select(
        "event_id",
        "event_name",
        "partition",
        "offset",
        "schema_id",
    )
    .first()
)

assert verification_row is not None, "Decoded event was not produced."
assert verification_row["event_id"] == EXPECTED_EVENT_ID, (
    f"Event ID mismatch: expected {EXPECTED_EVENT_ID}, "
    f"got {verification_row['event_id']}"
)
assert verification_row["partition"] == EXPECTED_PARTITION
assert verification_row["offset"] == EXPECTED_OFFSET
assert verification_row["schema_id"] == EXPECTED_SCHEMA_ID

result = {
    "status": "PASS",
    "topic": TOPIC,
    "event_id": verification_row["event_id"],
    "event_name": verification_row["event_name"],
    "partition": verification_row["partition"],
    "offset": verification_row["offset"],
    "schema_id": verification_row["schema_id"],
}

print("LIVE GATE: PASS")
print(result)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Result
# MAGIC
# MAGIC A final `LIVE GATE: PASS` proves:
# MAGIC 1. Databricks authenticated to Kafka.
# MAGIC 2. The producer-reported Kafka record was found.
# MAGIC 3. The Confluent framing header was valid.
# MAGIC 4. The schema ID matched.
# MAGIC 5. The Avro payload decoded successfully.
# MAGIC 6. The decoded `event_id` matched `delivery-report.json`.
