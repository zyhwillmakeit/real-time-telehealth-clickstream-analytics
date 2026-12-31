"""B01 on real local Spark, and extraction from a real PostgreSQL when provided.

Extraction tests need TEST_POSTGRES_DSN for a server where databases may be created.
Each run creates its own randomly named database and drops it afterwards.
"""

import os
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from telehealth.batch.customer_snapshot import (
    Snapshot,
    SnapshotTables,
    extract_customers,
    load_snapshot,
)
from telehealth.simulator.customer_data import (
    apply_deterministic_updates,
    generate_customers,
)
from telehealth.simulator.customer_postgres import DDL_PATH, UPSERT_SQL, _database_row

AT = datetime(2026, 9, 11, tzinfo=timezone.utc)
CUSTOMERS = generate_customers(count=20, seed=1, snapshot_at=AT)


def later(customers, hours, **counts):
    at = AT + timedelta(hours=hours)
    changes = {"attribute_updates": 0, "soft_deletes": 0, "inserts": 0, **counts}
    changed, log = apply_deterministic_updates(
        customers, seed=hours, effective_at=at, **changes
    )
    return Snapshot(at, len(changed), changed), log


@pytest.fixture
def tables(spark):
    pytest.importorskip("pyspark")
    suffix = uuid4().hex[:8]
    names = [
        f"spark_catalog.default.{n}_{suffix}" for n in ("history", "log", "customer")
    ]
    return SnapshotTables(*names)


def dimension(spark, tables):
    rows = spark.table(tables.dimension).orderBy("customer_id").collect()
    return {row.customer_id: row for row in rows}


def test_changes_inserts_and_tombstones_replace_the_dimension(spark, tables):
    first = load_snapshot(spark, Snapshot(AT, 20, CUSTOMERS), tables)
    assert (first["status"], first["inserted"], first["changed"]) == (
        "PUBLISHED",
        20,
        0,
    )
    snapshot, log = later(CUSTOMERS, 1, attribute_updates=3, soft_deletes=2, inserts=4)
    second = load_snapshot(spark, snapshot, tables)
    assert (second["inserted"], second["changed"], second["deleted"]) == (4, 5, 2)
    current = dimension(spark, tables)
    assert len(current) == 24
    for customer in snapshot.customers:
        row = current[customer.customer_id].asDict()
        assert {key: row[key] for key in ("region", "membership_plan")} == {
            "region": customer.region,
            "membership_plan": customer.membership_plan,
        }
    # A deleted customer stays as a tombstone with its attributes.
    deleted = [
        change.customer_id for change in log if change.operation == "soft_delete"
    ]
    assert [key for key, row in current.items() if row.is_deleted] == sorted(deleted)
    assert all(current[key].region for key in deleted)
    # Every row names the one snapshot that is currently published.
    assert {row.snapshot_id for row in current.values()} == {snapshot.snapshot_id}
    assert spark.table(tables.history).count() == 20 + 24


def test_rejected_snapshots_are_logged_and_change_nothing(spark, tables):
    published, _ = later(CUSTOMERS, 1, attribute_updates=2)
    load_snapshot(spark, published, tables)
    before = dimension(spark, tables)
    good, _ = later(published.customers, 2, inserts=1)
    invalid = replace(good.customers[0], region="moon")
    reverted = replace(
        next(c for c in published.customers if c.updated_at == published.snapshot_at),
    )
    old = next(c for c in CUSTOMERS if c.customer_id == reverted.customer_id)
    cases = {
        # The source counted one more row than arrived: a partial extract.
        "ROW_COUNT_INVALID=1": replace(good, source_rows=22),
        "VALUE_NOT_ALLOWED=1": replace(good, customers=[invalid, *good.customers[1:]]),
        # Self-consistent, yet a known customer vanished instead of being deleted.
        "PUBLISHED_CUSTOMER_ABSENT=1": Snapshot(
            good.snapshot_at, 20, good.customers[1:]
        ),
        "UPDATED_AT_REGRESSED=1": replace(
            good,
            customers=[
                old if c.customer_id == old.customer_id else c for c in good.customers
            ],
        ),
        "SNAPSHOT_NOT_NEWER=1": published,
    }
    for expected, snapshot in cases.items():
        result = load_snapshot(spark, snapshot, tables)
        assert (result["status"], result["error_codes"]) == ("REJECTED", [expected])
    empty = load_snapshot(spark, Snapshot(good.snapshot_at, 0, []), tables)
    assert empty["error_codes"] == ["PUBLISHED_CUSTOMER_ABSENT=20", "SNAPSHOT_EMPTY=1"]
    assert dimension(spark, tables) == before
    log = spark.table(tables.log).groupBy("status").count().collect()
    assert {row.status: row["count"] for row in log} == {"PUBLISHED": 1, "REJECTED": 6}
    # The next good snapshot publishes normally.
    assert load_snapshot(spark, good, tables)["status"] == "PUBLISHED"


def test_retry_after_history_was_written_does_not_duplicate_it(
    spark, tables, monkeypatch
):
    snapshot = Snapshot(AT, 20, CUSTOMERS)
    sql = type(spark).sql

    def fail_on_publish(self, query, *args, **kwargs):
        if query.startswith(f"MERGE INTO {tables.dimension}"):
            raise RuntimeError("crash before publish")
        return sql(self, query, *args, **kwargs)

    monkeypatch.setattr(type(spark), "sql", fail_on_publish)
    with pytest.raises(RuntimeError, match="crash before publish"):
        load_snapshot(spark, snapshot, tables)
    monkeypatch.undo()
    assert spark.table(tables.history).count() == 20
    assert dimension(spark, tables) == {}
    assert load_snapshot(spark, snapshot, tables)["status"] == "PUBLISHED"
    assert spark.table(tables.history).count() == 20
    assert len(dimension(spark, tables)) == 20


def test_tables_must_be_distinct_and_fully_qualified():
    with pytest.raises(ValueError):
        SnapshotTables("a.b.c", "a.b.c", "a.b.d")
    with pytest.raises(ValueError):
        SnapshotTables("a.b.c", "b.d", "a.b.e")


@pytest.fixture
def source():
    """Connection factory for a new database holding the checked-in source DDL."""
    dsn = os.environ.get("TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("Set TEST_POSTGRES_DSN to run PostgreSQL extraction tests")
    import psycopg

    name = f"telehealth_test_{uuid4().hex}"
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {name}")
        # A non-UTC server proves the job does not depend on the server time zone.
        admin.execute(f"ALTER DATABASE {name} SET timezone TO 'America/New_York'")
        try:

            def connect():
                return psycopg.connect(dsn, dbname=name)

            with connect() as connection:
                connection.execute(DDL_PATH.read_text(encoding="utf-8"), prepare=False)
                connection.cursor().executemany(
                    UPSERT_SQL, map(_database_row, CUSTOMERS)
                )
            yield connect
        finally:
            admin.execute(f"DROP DATABASE {name} WITH (FORCE)")


def test_extract_matches_the_source_exactly(source):
    with source() as connection:
        snapshot = extract_customers(connection)
    assert snapshot.customers == CUSTOMERS
    assert snapshot.source_rows == 20
    assert snapshot.snapshot_at.utcoffset() == timedelta(0)


def test_extract_is_consistent_while_the_source_changes(source):
    class WriteAfterCount:
        """Commit a new customer from another session between the two reads."""

        def __init__(self, connection):
            object.__setattr__(self, "connection", connection)

        def __getattr__(self, name):
            return getattr(self.connection, name)

        def __setattr__(self, name, value):
            setattr(self.connection, name, value)

        def execute(self, query):
            cursor = self.connection.execute(query)
            if "count(*)" in query:
                new = generate_customers(
                    count=1, seed=9, snapshot_at=AT, start_index=21
                )
                with source() as other:
                    other.execute(UPSERT_SQL, _database_row(new[0]))
            return cursor

    with source() as connection:
        during = extract_customers(WriteAfterCount(connection))
    assert (during.source_rows, len(during.customers)) == (20, 20)
    with source() as connection:
        assert extract_customers(connection).source_rows == 21


def test_extract_cannot_write_to_the_source(source):
    import psycopg

    with source() as connection:
        extract_customers(connection)
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            connection.execute("DELETE FROM source.customer_master")


def test_source_to_dimension(source, spark, tables):
    with source() as connection:
        assert (
            load_snapshot(spark, extract_customers(connection), tables)["status"]
            == "PUBLISHED"
        )
    with source() as connection:
        connection.execute(
            """UPDATE source.customer_master SET is_deleted = true,
            account_status = 'closed', updated_at = now()
            WHERE customer_id = 'cus_00000003'"""
        )
    with source() as connection:
        result = load_snapshot(spark, extract_customers(connection), tables)
    assert (result["status"], result["changed"], result["deleted"]) == (
        "PUBLISHED",
        1,
        1,
    )
    assert dimension(spark, tables)["cus_00000003"].is_deleted
