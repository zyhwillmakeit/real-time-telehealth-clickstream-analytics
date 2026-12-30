"""Arrival order around the watermark, checked by reconciliation on real Spark."""

from datetime import timedelta

import pytest

from telehealth.streaming.reconciliation import missing_events, reconcile
from telehealth.streaming.silver_events import merge_events

pytest.importorskip("pyspark")

MS = timedelta(milliseconds=1)
US = timedelta(microseconds=1)
DELAY = timedelta(minutes=30)
LATEST = timedelta(minutes=120)


def tables(stream):
    read = stream.spark.read
    return read.table(stream.source), read.table(stream.target)


def report(stream, *names):
    result = reconcile(*tables(stream))
    return (result["status"], *[result[name] for name in names])


def test_exact_boundary_on_both_sides_of_the_watermark(stream):
    # The sub-millisecond part of the maximum is discarded by the engine.
    stream.deliver((1, LATEST + 700 * US))
    stream.run()
    edge = LATEST - DELAY
    stream.deliver(
        (2, edge + MS),  # 29:59.999 late
        (3, edge + US),  # one microsecond inside
        (4, edge),  # exactly 30 minutes late
        (5, edge - MS),
        (6, timedelta(0)),  # two hours late
        (7, LATEST + timedelta(minutes=5)),
    )
    _, metrics = stream.run()
    assert stream.numbers() == [1, 2, 3, 7]
    assert metrics["dropped_by_watermark"] == 3


def test_reconciliation_explains_exactly_the_dropped_events(stream):
    stream.deliver((1, LATEST + 700 * US))
    stream.run()
    edge = LATEST - DELAY
    stream.deliver((2, edge + US), (3, edge), (3, edge), (4, 0))
    stream.run()
    assert report(stream, "missing_late", "missing_unexplained") == ("REVIEW", 2, 0)
    # Losing an event that the watermark could not have dropped is a defect.
    deliveries, events = tables(stream)
    broken = events.where(f"event_id <> 'evt_{2:032x}'")
    result = reconcile(deliveries, broken)
    assert result["status"] == "FAILED"
    assert (result["missing_late"], result["missing_unexplained"]) == (2, 1)
    # Repair uses the same merge and closes the gap without touching other rows.
    before = stream.rows()
    merge_events(
        missing_events(deliveries, events).drop("behind_watermark"), stream.target
    )
    assert stream.numbers() == [1, 2, 3, 4]
    assert [row for row in stream.rows() if row in before] == before
    assert report(stream, "stored_events", "missing_late") == ("PASS", 4, 0)


@pytest.mark.parametrize(
    "batches,live",
    [
        ([[(1, 0), (2, 60), (3, 120)]], [1, 2, 3]),
        ([[(3, 120), (2, 60), (1, 0)]], [1, 2, 3]),  # Order inside a batch is free.
        ([[(1, 0)], [(2, 60)], [(3, 120)]], [1, 2, 3]),
        ([[(3, 120)], [(2, 60)], [(1, 0)]], [3]),
    ],
    ids=["one-batch", "one-batch-reversed", "in-order", "reversed"],
)
def test_arrival_order_changes_live_output_but_not_repaired_output(
    stream, batches, live
):
    for batch in batches:
        stream.deliver(*batch)
        stream.run()
    assert stream.numbers() == live
    deliveries, events = tables(stream)
    merge_events(
        missing_events(deliveries, events).drop("behind_watermark"), stream.target
    )
    assert stream.numbers() == [1, 2, 3]
    assert report(stream) == ("PASS",)


def test_retries_conflicts_unexpected_and_duplicate_rows(stream):
    later = {"received_at": "2026-09-10T20:00:00+00:00"}
    stream.deliver((1, 0), (1, 0, later), (2, 1))
    stream.deliver((9, 1), route="quarantine")
    stream.run()
    names = ("valid_deliveries", "expected_events", "conflicting_ids")
    assert report(stream, *names) == ("PASS", 3, 2, 0)
    deliveries, events = tables(stream)
    assert reconcile(deliveries, events.union(events))["duplicate_rows"] == 2
    assert reconcile(deliveries, events.union(events))["status"] == "FAILED"
    fewer = deliveries.where("raw_record_id <> 't:0:2'")
    extra = reconcile(fewer, events)
    assert (extra["status"], extra["unexpected"]) == ("FAILED", 1)
    stream.deliver((2, 1, {"specialty": None}))  # Same ID, different content.
    assert report(stream, "conflicting_ids") == ("REVIEW", 1)


def test_empty_target_is_a_failure_not_lateness(stream):
    stream.deliver((1, 0))
    empty = stream.spark.read.table(stream.source)
    stream.run()
    result = reconcile(empty, stream.spark.read.table(stream.target).where("false"))
    assert (result["status"], result["missing_unexplained"]) == ("FAILED", 1)
