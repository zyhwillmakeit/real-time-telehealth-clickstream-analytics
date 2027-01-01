"""S04: add customer context to unique events from one published snapshot per batch."""

from telehealth.streaming.config import validate_names, validate_table
from telehealth.streaming.silver_events import LINEAGE_DDL
from telehealth.streaming.silver_validation import EVENT_DDL

ENRICHMENT_VERSION = "1.0.0"
# Enriched column -> dimension column. Prefixed so context never looks like event data.
CUSTOMER_COLUMNS = {
    "customer_signup_date": "signup_date",
    "customer_region": "region",
    "customer_membership_plan": "membership_plan",
    "customer_acquisition_channel": "acquisition_channel",
    "customer_account_status": "account_status",
    "customer_is_deleted": "is_deleted",
}
ENRICHMENT_DDL = """customer_match_status STRING, customer_signup_date DATE,
customer_region STRING, customer_membership_plan STRING,
customer_acquisition_channel STRING, customer_account_status STRING,
customer_is_deleted BOOLEAN, customer_snapshot_id STRING,
customer_snapshot_at TIMESTAMP, enrichment_version STRING, enriched_at TIMESTAMP"""


def pin_dimension(spark, dimension):
    """Return the dimension at one table version, with the snapshot it holds.

    Pinning matters because B01 may publish while a batch is running.
    """
    version = spark.sql(f"DESCRIBE HISTORY {dimension} LIMIT 1").first()["version"]
    pinned = spark.sql(f"SELECT * FROM {dimension} VERSION AS OF {version}")
    snapshots = pinned.select("snapshot_id", "snapshot_at").distinct().take(2)
    if not snapshots:
        # Continuing would label every known customer as not found.
        raise RuntimeError("No customer snapshot is published; run B01, then retry")
    if len(snapshots) > 1:
        raise RuntimeError("The customer dimension mixes snapshots; investigate B01")
    return pinned, snapshots[0]


def enrich(events, customers, snapshot):
    from pyspark.sql import functions as F

    context = customers.select(
        F.col("customer_id").alias("_customer_id"),
        *[F.col(source).alias(name) for name, source in CUSTOMER_COLUMNS.items()],
    )
    status = (
        F.when(F.col("customer_id").isNull(), "anonymous")
        .when(F.col("_customer_id").isNull(), "customer_not_found")
        .otherwise("matched")
    )
    return (
        events.join(context, F.col("customer_id") == F.col("_customer_id"), "left")
        .withColumn("customer_match_status", status)
        .drop("_customer_id")
        # Also recorded for unmatched events: it says which snapshot was searched.
        .withColumn("customer_snapshot_id", F.lit(snapshot["snapshot_id"]))
        .withColumn("customer_snapshot_at", F.lit(snapshot["snapshot_at"]))
        .withColumn("enrichment_version", F.lit(ENRICHMENT_VERSION))
        .withColumn("enriched_at", F.current_timestamp())
    )


def enrich_batch(events, dimension, target):
    """Insert context for events not enriched yet; never rewrite an earlier result."""
    spark = events.sparkSession
    customers, snapshot = pin_dimension(spark, dimension)
    enrich(events, customers, snapshot).createOrReplaceTempView("s04_enriched_events")
    spark.sql(f"""MERGE INTO {target} AS t USING s04_enriched_events AS s
        ON t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT *""")


def start_enrichment(spark, source, dimension, target, checkpoint):
    name = "s04_" + target.replace(".", "_")
    validate_names(source, target, checkpoint, name)
    validate_table(dimension)
    if dimension in (source, target):
        raise ValueError("The dimension must differ from the source and target")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {target}
        ({EVENT_DDL}, {LINEAGE_DDL}, {ENRICHMENT_DDL}) USING DELTA""")
    return (
        spark.readStream.table(source)
        .writeStream.option("checkpointLocation", checkpoint)
        .queryName(name)
        .foreachBatch(lambda batch, batch_id: enrich_batch(batch, dimension, target))
        .trigger(availableNow=True)
        .start()
    )


def enrichment_report(events, enriched):
    """Check that every unique event has exactly one enriched row. Run while stopped."""
    from pyspark.sql import functions as F

    ids = enriched.select("event_id")
    missing = events.join(ids, "event_id", "left_anti").count()
    unexpected = ids.join(events.select("event_id"), "event_id", "left_anti").count()
    counts = enriched.agg(
        F.count("*").alias("enriched_rows"),
        F.expr("count(*) - count(DISTINCT event_id)").alias("duplicate_rows"),
        *[
            F.expr(f"count_if(customer_match_status = '{status}')").alias(status)
            for status in ("matched", "anonymous", "customer_not_found")
        ],
    )
    result = {"missing": missing, "unexpected": unexpected, **counts.first().asDict()}
    failed = missing or unexpected or result["duplicate_rows"]
    identified = result["matched"] + result["customer_not_found"]
    rate = result["customer_not_found"] / identified if identified else None
    return {
        "status": "FAILED" if failed else "PASS",
        **result,
        "customer_not_found_rate": rate,
    }
