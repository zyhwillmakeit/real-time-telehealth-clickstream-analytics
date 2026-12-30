"""Compare durable unique events with the valid deliveries they came from.

Read-only. Run while S02 and S03 are stopped: a delivery that S03 has not read yet
is indistinguishable from a lost one.
"""

from telehealth.contracts import load_contract
from telehealth.streaming.silver_events import WATERMARK_DELAY, valid_events

IDENTITY = "event_id"


def missing_events(deliveries, events):
    """Valid deliveries whose event was never stored, flagged by explanation.

    `behind_watermark` is true when the watermark could have dropped the event.
    Spark drops event_time <= watermark, and the watermark is the maximum event time
    seen, cut to milliseconds, minus the delay. An event that raises that maximum is
    never late itself, so the stored maximum is enough to rebuild the watermark.
    """
    from pyspark.sql import functions as F

    watermark = events.agg(
        (
            F.date_trunc("millisecond", F.max("event_time"))
            - F.expr(f"INTERVAL {WATERMARK_DELAY}")
        ).alias("_watermark")
    )
    return (
        valid_events(deliveries)
        .join(events.select(IDENTITY), IDENTITY, "left_anti")
        .crossJoin(watermark)
        .withColumn(
            "behind_watermark",
            # No watermark exists while the target is empty: nothing can be late.
            F.coalesce(F.col("event_time") <= F.col("_watermark"), F.lit(False)),
        )
        .drop("_watermark")
    )


def reconcile(deliveries, events):
    """Return counts of unique events and a PASS, REVIEW or FAILED status.

    FAILED: the pipeline lost, invented or duplicated an event.
    REVIEW: late events need repair, or a producer reused an ID for new content.
    """
    from pyspark.sql import functions as F

    fields = [field["name"] for field in load_contract()[0]["fields"]]
    valid = valid_events(deliveries)
    # A retry may be collected again later, so received_at can differ legitimately.
    content = F.to_json(
        F.struct(*[name for name in fields if name != "received_at"]),
        {"ignoreNullFields": "false"},
    )
    source = valid.agg(
        F.count("*").alias("valid_deliveries"),
        F.countDistinct(IDENTITY).alias("expected_events"),
    )
    conflicts = (
        valid.groupBy(IDENTITY)
        .agg(F.countDistinct(content).alias("versions"))
        .where("versions > 1")
        .agg(F.count("*").alias("conflicting_ids"))
    )
    stored = events.agg(
        F.count("*").alias("stored_rows"),
        F.countDistinct(IDENTITY).alias("stored_events"),
    )
    missing = (
        missing_events(deliveries, events)
        .dropDuplicates([IDENTITY])
        .agg(
            F.expr("count_if(behind_watermark)").alias("missing_late"),
            F.expr("count_if(NOT behind_watermark)").alias("missing_unexplained"),
        )
    )
    unexpected = events.join(valid.select(IDENTITY), IDENTITY, "left_anti").agg(
        F.countDistinct(IDENTITY).alias("unexpected")
    )
    row = source.crossJoin(conflicts).crossJoin(stored).crossJoin(missing)
    result = row.crossJoin(unexpected).first().asDict()
    result["duplicate_rows"] = result["stored_rows"] - result["stored_events"]
    if (
        result["missing_unexplained"]
        or result["unexpected"]
        or result["duplicate_rows"]
    ):
        status = "FAILED"
    elif result["missing_late"] or result["conflicting_ids"]:
        status = "REVIEW"
    else:
        status = "PASS"
    return {"status": status, **result}
