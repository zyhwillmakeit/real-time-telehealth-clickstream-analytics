"""Runs S03 on real local Spark + Delta; skipped when pyspark is not installed."""

import itertools
import json
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")
delta = pytest.importorskip("delta")

from telehealth.contracts import VALID_FIXTURES, load_json
from telehealth.streaming import silver_events

BASE = datetime(2026, 9, 10, 15, 0, tzinfo=timezone.utc)
SOURCE_DDL = """raw_record_id STRING, schema_id BIGINT, rule_version STRING, route STRING,
error_codes ARRAY<STRING>, event_json STRING, ingested_at TIMESTAMP, processed_at TIMESTAMP"""


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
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
        """Append (event number, minutes after BASE) deliveries as one commit."""
        rows = []
        for number, minutes in events:
            event = load_json(VALID_FIXTURES / "appointment_booked.json")
            event["event_id"] = f"evt_{number:032x}"
            event["event_time"] = (BASE + timedelta(minutes=minutes)).isoformat()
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


def test_duplicates_in_one_batch_and_quarantine_exclusion(stream):
    stream.deliver((1, 0), (1, 0), (2, 1))
    stream.deliver((3, 2), route="quarantine")
    _, metrics = stream.run()
    assert stream.numbers() == [1, 2]
    assert metrics["dropped_as_duplicate"] == 1
    assert metrics["dropped_by_watermark"] == 0
    row = stream.rows()[0]
    assert row.event_time == BASE.replace(tzinfo=None)
    assert row.schema_version == 1 and row.schema_id == 1
    assert row.validated_at is not None and row.processed_at > row.validated_at


def test_restart_keeps_state_and_only_adds_new_events(stream):
    stream.deliver((1, 0), (2, 1))
    first, _ = stream.run()
    before = stream.rows()
    again, metrics = stream.run()
    assert (again.id, metrics["input_rows"]) == (first.id, 0)
    assert again.runId != first.runId
    assert stream.rows() == before
    stream.deliver((1, 0), (3, 2))  # Retry of a known event inside the window.
    _, metrics = stream.run()
    assert metrics["dropped_as_duplicate"] == 1
    assert stream.numbers() == [1, 2, 3]
    assert stream.rows()[:2] == before  # First accepted row is never rewritten.


def test_beyond_watermark_is_dropped_live_but_recoverable(stream):
    stream.deliver((1, 0), (2, 120))
    stream.run()  # Watermark becomes 120 - 30 = 90 minutes.
    stream.deliver((3, 10), (4, 100))
    _, metrics = stream.run()
    assert metrics["dropped_by_watermark"] == 1
    assert stream.numbers() == [1, 2, 4]
    # The omitted event is still in the pre-watermark source, so a batch repair
    # through the same merge restores it without duplicating the others.
    deliveries = stream.spark.table(stream.source)
    silver_events.merge_events(silver_events.valid_events(deliveries), stream.target)
    assert stream.numbers() == [1, 2, 3, 4]


def test_replay_with_new_checkpoint_does_not_duplicate(stream, tmp_path):
    stream.deliver((1, 0), (2, 1))
    stream.run()
    before = stream.rows()
    # Fresh state forgets every ID: only the durable merge prevents duplicates.
    _, metrics = stream.run(checkpoint=str(tmp_path / "replay"))
    assert metrics["input_rows"] == 2 and metrics["dropped_as_duplicate"] == 0
    assert stream.rows() == before


def test_batch_retried_after_merge_committed(stream, monkeypatch):
    merge = silver_events.merge_events

    def commit_then_crash(events, target):
        merge(events, target)
        raise RuntimeError("crash before checkpoint commit")

    stream.deliver((1, 0), (2, 1))
    monkeypatch.setattr(silver_events, "merge_events", commit_then_crash)
    with pytest.raises(Exception, match="crash before checkpoint commit"):
        stream.run()
    before = stream.rows()
    assert stream.numbers() == [1, 2]
    monkeypatch.setattr(silver_events, "merge_events", merge)
    _, metrics = stream.run()
    assert metrics["input_rows"] == 2  # Same batch really was reprocessed.
    assert stream.rows() == before


def test_events_table_rejects_mutation(stream):
    stream.deliver((1, 0))
    stream.run()
    for statement in (
        f"DELETE FROM {stream.target}",
        f"UPDATE {stream.target} SET platform = 'web'",
    ):
        with pytest.raises(Exception, match="(?i)append"):
            stream.spark.sql(statement)
    assert stream.numbers() == [1]


@pytest.mark.parametrize("event_json", ["{broken", '{"event_time": "not a time"}'])
def test_unreadable_valid_row_fails_instead_of_loading_nulls(stream, event_json):
    stream.append([("t:0:0", 1, "1.0.0", "valid", [], event_json, BASE, BASE)])
    with pytest.raises(Exception, match="(?i)malformed"):
        stream.run()
    assert stream.rows() == []


def test_config_boundaries():
    with pytest.raises(ValueError):
        silver_events.start_events(
            None,
            "a.b.c",
            "a.b.c",
            "/Volumes/x",
        )
    with pytest.raises(ValueError):
        silver_events.start_events(None, "a.b.c", "a.b.d", "/tmp/x")
