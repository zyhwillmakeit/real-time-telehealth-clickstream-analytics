"""S04 on real local Spark + Delta, with customers published by the B01 job."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from telehealth.batch.customer_snapshot import Snapshot, SnapshotTables, load_snapshot
from telehealth.simulator.customer_data import generate_customers
from telehealth.streaming import enrichment, silver_events

pytest.importorskip("pyspark")

AT = datetime(2026, 9, 11, tzinfo=timezone.utc)
CUSTOMERS = [
    replace(customer, membership_plan="basic", region="west")
    for customer in generate_customers(count=3, seed=1, snapshot_at=AT)
]


class Enrichment:
    """Unique events from the shared stream plus a published customer dimension."""

    def __init__(self, stream, root):
        self.stream, self.spark = stream, stream.spark
        suffix = stream.target.rsplit("_", 1)[1]
        self.tables = SnapshotTables(
            *[f"spark_catalog.default.{n}_{suffix}" for n in ("hist", "log", "dim")]
        )
        self.target = f"spark_catalog.default.enriched_{suffix}"
        self.checkpoint = str(root / "s04")
        silver_events.create_events_table(self.spark, stream.target)

    def publish(self, hours=0, **changes):
        """Publish a snapshot, changing customer 1 when attributes are given."""
        at = AT + timedelta(hours=hours)
        first = replace(CUSTOMERS[0], updated_at=at, **changes) if changes else None
        customers = [first or CUSTOMERS[0], *CUSTOMERS[1:]]
        result = load_snapshot(self.spark, Snapshot(at, 3, customers), self.tables)
        assert result["status"] == "PUBLISHED"
        return result["snapshot_id"]

    def events(self, *customers):
        """Store one new unique event per (event number, customer ID)."""
        self.stream.deliver(*[(n, n, {"customer_id": c}) for n, c in customers])
        silver_events.merge_events(
            silver_events.valid_events(self.spark.read.table(self.stream.source)),
            self.stream.target,
        )

    def run(self, checkpoint=None):
        enrichment.start_enrichment(
            self.spark,
            self.stream.target,
            self.tables.dimension,
            self.target,
            checkpoint or self.checkpoint,
        ).awaitTermination()
        return self.rows()

    def rows(self):
        rows = self.spark.table(self.target).collect()
        return {int(row.event_id[4:], 16): row for row in rows}

    def report(self):
        read = self.spark.read.table
        return enrichment.enrichment_report(read(self.stream.target), read(self.target))


@pytest.fixture
def flow(stream, tmp_path, monkeypatch):
    monkeypatch.setattr(enrichment, "validate_names", lambda *args: None)
    return Enrichment(stream, tmp_path)


def test_every_event_is_kept_with_an_explicit_match_status(flow):
    snapshot = flow.publish(1, is_deleted=True, account_status="closed")
    flow.events(
        (1, "cus_00000002"), (2, None), (3, "cus_99999999"), (4, "cus_00000001")
    )
    rows = flow.run()
    assert {n: row.customer_match_status for n, row in rows.items()} == {
        1: "matched",
        2: "anonymous",
        3: "customer_not_found",
        4: "matched",
    }
    assert (rows[1].customer_region, rows[1].customer_is_deleted) == ("west", False)
    # Deleted customers still explain past behavior, and are marked.
    assert (rows[4].customer_region, rows[4].customer_is_deleted) == ("west", True)
    assert rows[2].customer_region is None and rows[3].customer_region is None
    assert {row.customer_snapshot_id for row in rows.values()} == {snapshot}
    report = flow.report()
    assert (report["status"], report["matched"], report["anonymous"]) == ("PASS", 2, 1)
    assert report["customer_not_found_rate"] == pytest.approx(1 / 3)


def test_later_snapshots_apply_to_new_events_only(flow, tmp_path):
    old = flow.publish()
    flow.events((1, "cus_00000001"))
    before = flow.run()
    new = flow.publish(1, membership_plan="premium")
    flow.events((2, "cus_00000001"))
    rows = flow.run()
    assert rows[1] == before[1]
    assert (rows[1].customer_membership_plan, rows[1].customer_snapshot_id) == (
        "basic",
        old,
    )
    assert (rows[2].customer_membership_plan, rows[2].customer_snapshot_id) == (
        "premium",
        new,
    )
    # An idle restart and a full replay from a new checkpoint both change nothing.
    assert flow.run() == rows
    assert flow.run(checkpoint=str(tmp_path / "replay")) == rows


def test_batch_uses_one_snapshot_while_another_is_published(flow, monkeypatch):
    old = flow.publish()
    flow.events((1, "cus_00000001"), (2, "cus_99999999"))
    pin = enrichment.pin_dimension

    def publish_after_pin(spark, dimension):
        pinned = pin(spark, dimension)
        flow.publish(1, membership_plan="premium")
        return pinned

    monkeypatch.setattr(enrichment, "pin_dimension", publish_after_pin)
    rows = flow.run()
    assert rows[1].customer_membership_plan == "basic"
    assert {row.customer_snapshot_id for row in rows.values()} == {old}


def test_missing_snapshot_stops_the_batch_and_the_same_checkpoint_recovers(flow):
    from telehealth.batch.customer_snapshot import create_tables

    create_tables(flow.spark, flow.tables)
    flow.events((1, "cus_00000001"))
    with pytest.raises(Exception, match="No customer snapshot is published"):
        flow.run()
    assert flow.rows() == {}
    assert (flow.report()["status"], flow.report()["missing"]) == ("FAILED", 1)
    flow.publish()
    assert flow.run()[1].customer_match_status == "matched"
    assert flow.report()["status"] == "PASS"


def test_mixed_snapshots_are_refused(flow):
    flow.publish()
    flow.spark.sql(
        f"""UPDATE {flow.tables.dimension} SET snapshot_id = 'other'
        WHERE customer_id = 'cus_00000001'"""
    )
    with pytest.raises(RuntimeError, match="mixes snapshots"):
        enrichment.pin_dimension(flow.spark, flow.tables.dimension)


def test_dimension_must_be_a_separate_table():
    with pytest.raises(ValueError):
        enrichment.start_enrichment(None, "a.b.c", "a.b.c", "a.b.d", "/Volumes/x")
