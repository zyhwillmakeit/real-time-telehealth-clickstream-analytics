# Architecture Decision Log

## ADR-001 — Streaming clickstream and batch customer snapshots

**Status:** Accepted

Clickstream is continuous, high-frequency product telemetry with a near-real-time analytical requirement. Customer master data is small, slower-changing operational data with a one-hour freshness objective. The platform therefore streams click events and ingests full customer snapshots every 30 minutes. It does not query PostgreSQL for each event.

## ADR-002 — Raw delivery preservation before parsing

**Status:** Accepted

Bronze stores the original delivery and Kafka metadata before schema or business validation. This preserves replay and audit evidence for malformed, unknown-schema, and late records.

## ADR-003 — Watermark deduplication plus durable event-key protection

**Status:** Accepted

A 30-minute event-time watermark bounds streaming state and removes retries within the expected interval. The durable event table additionally uses an insert-only merge on `event_id` so a replay beyond the state window does not create duplicate business events.

## ADR-004 — Current customer dimension with recorded snapshot semantics

**Status:** Accepted

V1 maintains a Type 1 current dimension and records the snapshot used for every enrichment. Historical matched events do not automatically change when customer attributes change. Missing customers may be repaired explicitly. The project does not claim exact event-time historical customer state.

## ADR-005 — Separate journey and appointment facts

**Status:** Accepted

Booking conversion uses `booking_journey_id`; visit outcomes use `appointment_id`. This prevents cross-day appointment behavior from being divided by unrelated same-day booking counts and allows an explicit outcome observation window.

## ADR-006 — Daily reconciliation in addition to the low-latency path

**Status:** Accepted

Watermarks intentionally trade completeness after a threshold for bounded streaming state. A scheduled reconciliation scans by ingestion time, finds valid events absent from durable Silver, repairs affected entities, and rebuilds their metrics.

## ADR-007 — dbt owns business semantics

**Status:** Accepted

Spark owns parsing, event reliability, deduplication, quarantine, and customer enrichment. dbt owns journey facts, appointment maturity, metric formulas, analytical marts, tests, and documentation. This keeps changing business definitions out of the streaming reliability layer.


## ADR-008 — Atomic classification storage

**Status:** Accepted

Both routing outcomes share `silver.classified_deliveries`, committed once per microbatch with Delta transaction identifiers. `validated_deliveries` and `quarantine_events` are views over this table. This preserves the planned logical outputs while avoiding partial commits to two physical sinks. Raw delivery identity and rule version remain available; arbitrary cross-checkpoint replay is not deduplicated by this design.

## ADR-009 — One package, unchanged cloud identities

**Status:** Accepted

Shared code lives in a single `telehealth` package at the repository root: `contracts`, `simulator` and `streaming`. Command-line scripts and notebooks depend on the package, never the reverse. It stays at the root rather than under `src/` because Databricks Git folders already make the repository root importable on Python workers.

Tables, checkpoints, app IDs, Kafka topics and Volume directories created before the restructure keep their original names, such as `clickstream_raw_day07_check02`. A checkpoint is bound to its source, target and app ID, so renaming them would break restart or replay data.

## ADR-010 — Enrichment as a separate stream

**Status:** Accepted

Customer enrichment runs as its own stream (S04) over `clickstream_events` instead of inside the S03 micro-batch. Writing two tables in one S03 batch would allow a partial write between them, and a late event repaired into `clickstream_events` would need a second, separate enrichment path. With a separate stream, every stored event is enriched once, and a missing customer snapshot stops enrichment without blocking deduplication. The cost is one more checkpoint to operate and the latency of one more micro-batch.
