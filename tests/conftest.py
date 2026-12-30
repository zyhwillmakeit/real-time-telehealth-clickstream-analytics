"""Shared fixtures: a real local Spark + Delta session and isolated streams."""

import itertools
import json
from datetime import datetime, timedelta, timezone

import pytest

from telehealth.contracts import VALID_FIXTURES, load_json
from telehealth.streaming import silver_events

BASE = datetime(2026, 9, 10, 15, 0, tzinfo=timezone.utc)
SOURCE_DDL = """raw_record_id STRING, schema_id BIGINT, rule_version STRING, route STRING,
error_codes ARRAY<STRING>, event_json STRING, ingested_at TIMESTAMP, processed_at TIMESTAMP"""


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    delta = pytest.importorskip("delta")
    from pyspark.sql import SparkSession

    root = tmp_path_factory.mktemp("spark")
    builder = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", str(root / "warehouse"))
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        # Tiny inputs: compiling and planning cost far more than running them.
        .config("spark.driver.extraJavaOptions", "-XX:TieredStopAtLevel=1")
        .config("spark.sql.codegen.wholeStage", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.default.parallelism", "1")
    )
    session = delta.configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


class Stream:
    """One isolated source, target and checkpoint."""

    names = itertools.count()

    def __init__(self, spark, root):
        number = next(self.names)
        self.spark = spark
        self.source = f"spark_catalog.default.classified_{number}"
        self.target = f"spark_catalog.default.events_{number}"
        self.checkpoint = str(root / "checkpoint")
        self.offsets = itertools.count()
        spark.sql(f"CREATE TABLE {self.source} ({SOURCE_DDL}) USING DELTA")

    def deliver(self, *events, route="valid"):
        """Append (event number, minutes or timedelta after BASE, *changes) as one commit."""
        rows = []
        for number, after, *changes in events:
            event = load_json(VALID_FIXTURES / "appointment_booked.json")
            event["event_id"] = f"evt_{number:032x}"
            if not isinstance(after, timedelta):
                after = timedelta(minutes=after)
            event["event_time"] = (BASE + after).isoformat()
            event.update(*changes)
            offset = next(self.offsets)
            arrived = BASE + timedelta(hours=6, seconds=offset)
            rows.append(
                (f"t:0:{offset}", 1, "1.0.0", route, [], json.dumps(event))
                + (arrived, arrived)
            )
        self.append(rows)

    def append(self, rows):
        frame = self.spark.createDataFrame(rows, SOURCE_DDL).coalesce(1)
        frame.write.format("delta").mode("append").saveAsTable(self.source)

    def run(self, checkpoint=None):
        query = silver_events.start_events(
            self.spark, self.source, self.target, checkpoint or self.checkpoint
        )
        query.awaitTermination()
        progress = [json.loads(p.json) for p in query.recentProgress]
        return query, silver_events.watermark_metrics(progress)

    def rows(self):
        return self.spark.table(self.target).orderBy("event_id").collect()

    def numbers(self):
        return [int(r.event_id[4:], 16) for r in self.rows()]


@pytest.fixture
def stream(spark, tmp_path, monkeypatch):
    # Local paths are deliberately rejected in production; see test_config_boundaries.
    monkeypatch.setattr(silver_events, "validate_names", lambda *args: None)
    return Stream(spark, tmp_path)
