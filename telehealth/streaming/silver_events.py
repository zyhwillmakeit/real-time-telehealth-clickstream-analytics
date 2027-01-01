"""S03: bounded watermark dedup, then a durable insert-only merge on event_id."""

from telehealth.streaming.config import validate_names
from telehealth.streaming.silver_validation import EVENT_DDL

WATERMARK_DELAY = "30 minutes"
LINEAGE_DDL = """raw_record_id STRING, schema_id BIGINT, rule_version STRING,
ingested_at TIMESTAMP, validated_at TIMESTAMP, processed_at TIMESTAMP"""


def valid_events(deliveries):
    from pyspark.sql import functions as F

    # FAILFAST: S02 accepted these rows, so an unreadable one is a pipeline defect.
    # The permissive default would silently turn it into null identifiers.
    parsed = F.from_json("event_json", EVENT_DDL, {"mode": "FAILFAST"})
    return (
        deliveries.where("route = 'valid'")
        .withColumn("_event", parsed)
        .select(
            "_event.*",
            "raw_record_id",
            "schema_id",
            "rule_version",
            "ingested_at",
            F.col("processed_at").alias("validated_at"),
        )
    )


def deduplicate(events):
    # Keyed by event_id only; state expires with the watermark. Rows older than the
    # watermark are dropped here and stay recoverable from classified_deliveries.
    return events.withWatermark(
        "event_time", WATERMARK_DELAY
    ).dropDuplicatesWithinWatermark(["event_id"])


def create_events_table(spark, target):
    # appendOnly makes the storage layer reject any update or delete of an event.
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {target} ({EVENT_DDL}, {LINEAGE_DDL})
        USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')""")
    detail = spark.sql(f"DESCRIBE DETAIL {target}").first()
    if (
        detail["format"] != "delta"
        or detail["properties"].get("delta.appendOnly") != "true"
    ):
        raise ValueError("Target must be an append-only Delta table")


def merge_events(events, target):
    """Insert unseen event IDs. Safe to repeat with the same or overlapping input."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # MERGE would insert every unmatched source row, so the source must be unique
    # even when the caller (batch replay) has not passed through streaming dedup.
    first = Window.partitionBy("event_id").orderBy("ingested_at", "raw_record_id")
    (
        events.withColumn("_rank", F.row_number().over(first))
        .where("_rank = 1")
        .drop("_rank")
        .withColumn("processed_at", F.current_timestamp())
        .createOrReplaceTempView("s03_incoming_events")
    )
    events.sparkSession.sql(f"""MERGE INTO {target} AS t
        USING s03_incoming_events AS s ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT *""")


def start_events(spark, source, target, checkpoint):
    name = "s03_" + target.replace(".", "_")
    validate_names(source, target, checkpoint, name)
    create_events_table(spark, target)
    return (
        deduplicate(valid_events(spark.readStream.table(source)))
        .writeStream.option("checkpointLocation", checkpoint)
        .queryName(name)
        .foreachBatch(lambda batch, batch_id: merge_events(batch, target))
        .trigger(availableNow=True)
        .start()
    )


def watermark_metrics(progress):
    """Engine counters for one run; report separately from the business late rate."""
    states = [state for p in progress for state in p["stateOperators"]]
    # An idle restart reports no eventTime at all, so there may be no watermark.
    seen = [p["eventTime"]["watermark"] for p in progress if p.get("eventTime")]
    return {
        "input_rows": sum(p["numInputRows"] for p in progress),
        "dropped_by_watermark": sum(s["numRowsDroppedByWatermark"] for s in states),
        "dropped_as_duplicate": sum(
            s["customMetrics"].get("numDroppedDuplicateRows", 0) for s in states
        ),
        "watermark": seen[-1] if seen else None,
    }
