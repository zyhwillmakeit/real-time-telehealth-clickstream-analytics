"""B01: copy the customer master as one checked snapshot into the current dimension.

The dimension is replaced by a single Delta commit and every row carries the snapshot
that last confirmed it, so a reader always sees exactly one published snapshot.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import astuple, dataclass
from datetime import datetime

from telehealth.customers import CUSTOMER_COLUMNS, Customer, validate_customers
from telehealth.streaming.config import validate_table

CUSTOMER_DDL = """customer_id STRING, signup_date DATE, region STRING,
membership_plan STRING, acquisition_channel STRING, account_status STRING,
created_at TIMESTAMP, updated_at TIMESTAMP, is_deleted BOOLEAN"""
SNAPSHOT_DDL = f"snapshot_id STRING, snapshot_at TIMESTAMP, {CUSTOMER_DDL}"
LOG_DDL = """snapshot_id STRING, snapshot_at TIMESTAMP, status STRING,
error_codes ARRAY<STRING>, source_rows BIGINT, extracted_rows BIGINT, inserted BIGINT,
changed BIGINT, deleted BIGINT, recorded_at TIMESTAMP"""


@dataclass(frozen=True)
class Snapshot:
    snapshot_at: datetime
    source_rows: int
    customers: list[Customer]

    @property
    def snapshot_id(self) -> str:
        return f"customers_{self.snapshot_at:%Y%m%dT%H%M%S%f}Z"


@dataclass(frozen=True)
class SnapshotTables:
    history: str
    log: str
    dimension: str

    def __post_init__(self):
        for name in (self.history, self.log, self.dimension):
            validate_table(name)
        if len({self.history, self.log, self.dimension}) != 3:
            raise ValueError("History, log and dimension must be separate tables")


def extract_customers(connection) -> Snapshot:
    """Read the whole table and its row count from one consistent database view."""
    from psycopg import IsolationLevel

    connection.isolation_level = IsolationLevel.REPEATABLE_READ
    connection.read_only = True
    with connection.transaction():
        connection.execute("SET LOCAL TIME ZONE 'UTC'")
        # The first query fixes the view. clock_timestamp() is read after that, so no
        # visible change can appear to come from after the snapshot.
        snapshot_at, source_rows = connection.execute(
            "SELECT clock_timestamp(), count(*) FROM source.customer_master"
        ).fetchone()
        rows = connection.execute(
            f"""SELECT {", ".join(CUSTOMER_COLUMNS)} FROM source.customer_master
            ORDER BY customer_id COLLATE "C" """
        ).fetchall()
    return Snapshot(snapshot_at, source_rows, [Customer(*row) for row in rows])


def create_tables(spark, tables):
    append_only = "TBLPROPERTIES ('delta.appendOnly' = 'true')"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {tables.history} ({SNAPSHOT_DDL}) USING DELTA {append_only}"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {tables.log} ({LOG_DDL}) USING DELTA {append_only}"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {tables.dimension} ({SNAPSHOT_DDL}) USING DELTA"
    )


def compare_with_dimension(incoming, dimension):
    """Count differences from the published dimension in one pass."""
    from pyspark.sql import functions as F

    old = dimension.select(
        F.col("customer_id").alias("old_id"),
        F.col("updated_at").alias("old_updated_at"),
        F.col("snapshot_at").alias("old_snapshot_at"),
    )
    return (
        incoming.join(old, F.col("customer_id") == F.col("old_id"), "full_outer")
        .agg(
            F.expr("count_if(old_id IS NULL)").alias("inserted"),
            F.expr("count_if(updated_at > old_updated_at)").alias("changed"),
            F.expr("count_if(customer_id IS NULL)").alias("absent"),
            F.expr("count_if(updated_at < old_updated_at)").alias("regressed"),
            F.expr("coalesce(max(old_snapshot_at) >= max(snapshot_at), false)").alias(
                "stale"
            ),
        )
        .first()
        .asDict()
    )


def load_snapshot(spark, snapshot, tables):
    """Keep the extract, then publish it only if every check passes.

    A rejected snapshot is recorded and leaves the published dimension untouched.
    """
    create_tables(spark, tables)
    errors = Counter(
        # Codes only: one bad column must not write 10,000 messages to the log.
        error.split(":", 1)[0]
        for error in validate_customers(
            snapshot.customers,
            expected_count=snapshot.source_rows,
            snapshot_at=snapshot.snapshot_at,
        )
    )
    key = (snapshot.snapshot_id, snapshot.snapshot_at)
    incoming = spark.createDataFrame(
        [key + astuple(customer) for customer in snapshot.customers], SNAPSHOT_DDL
    )
    difference = compare_with_dimension(incoming, spark.read.table(tables.dimension))
    # The source only deletes logically, so absence means a partial or wrong extract.
    for name, code in {
        "absent": "PUBLISHED_CUSTOMER_ABSENT",
        "regressed": "UPDATED_AT_REGRESSED",
        "stale": "SNAPSHOT_NOT_NEWER",
    }.items():
        if difference[name]:
            errors[code] = int(difference[name])

    incoming.createOrReplaceTempView("b01_incoming_customers")
    spark.sql(f"""MERGE INTO {tables.history} AS t USING b01_incoming_customers AS s
        ON t.snapshot_id = s.snapshot_id AND t.customer_id = s.customer_id
        WHEN NOT MATCHED THEN INSERT *""")
    if not errors:
        # The time guard also protects against a slower, older run finishing last.
        spark.sql(f"""MERGE INTO {tables.dimension} AS t USING b01_incoming_customers AS s
            ON t.customer_id = s.customer_id
            WHEN MATCHED AND s.snapshot_at > t.snapshot_at THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *""")
    result = {
        "snapshot_id": snapshot.snapshot_id,
        "snapshot_at": snapshot.snapshot_at,
        "status": "REJECTED" if errors else "PUBLISHED",
        "error_codes": [f"{code}={count}" for code, count in sorted(errors.items())],
        "source_rows": snapshot.source_rows,
        "extracted_rows": len(snapshot.customers),
        "inserted": 0 if errors else difference["inserted"],
        "changed": 0 if errors else difference["changed"],
        "deleted": sum(customer.is_deleted for customer in snapshot.customers),
    }
    spark.createDataFrame([result], LOG_DDL.rsplit(",", 1)[0]).selectExpr(
        "*", "current_timestamp() AS recorded_at"
    ).write.format("delta").mode("append").saveAsTable(tables.log)
    return result
