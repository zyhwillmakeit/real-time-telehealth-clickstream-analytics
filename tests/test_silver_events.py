"""Runs S03 on real local Spark + Delta; skipped when pyspark is not installed."""

import pytest
from conftest import BASE

from telehealth.streaming import silver_events

pytest.importorskip("pyspark")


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
