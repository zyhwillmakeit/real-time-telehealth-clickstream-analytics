# Roadmap

Work is organized into six milestones. Each has one exit criterion, and a work item is complete only when its acceptance evidence is recorded.

**States:** Complete · Acceptance pending (implemented and tested locally, cloud checks outstanding) · Planned

## M1 — Contracts and source data

Exit criterion: any reviewer can regenerate the same valid source data from the contracts.

| Work item | State |
|---|---|
| Scope, business questions, metric contracts and architecture | Complete |
| Avro event schema V1, validation rules and customer DDL | Complete |
| Deterministic customer seed, updates and 10,000-customer extract | Complete |
| Causal journey simulator with an expected-results manifest | Complete |
| Connectivity to Kafka, Schema Registry, PostgreSQL, Databricks, object storage and SQL Warehouse | Acceptance pending; see [environment guide](docs/guides/environment.md) |

## M2 — Reliable ingestion

Exit criterion: Kafka deliveries reach Bronze and survive a normal stop and restart on the same checkpoint. **Met** (owner-confirmed).

| Work item | State |
|---|---|
| Kafka producer with Avro framing, retries, delays, reordering, corruption and missing customers | Acceptance pending; live evidence is not recorded, see [Kafka delivery](docs/guides/kafka-delivery.md) |
| S01 Kafka to Bronze ingestion with persistent checkpoint | Complete; see [evidence](evidence/bronze-ingestion/README.md) |

## M3 — Trusted Silver data

Exit criterion: a deterministic fixture reconciles end to end to unique events and explainable quarantine output.

| Work item | State |
|---|---|
| S02 parsing, validation and multi-reason quarantine | Core complete; tombstone, unknown-schema and post-restart input checks pending, see [evidence](evidence/validation/README.md) |
| S03 watermark, event-ID deduplication and insert-only merge | Acceptance pending; see [event deduplication](docs/guides/event-deduplication.md) |
| Controlled arrival order around the watermark and first reconciliation comparison | Acceptance pending; see [reconciliation](docs/guides/event-deduplication.md#reconciliation) |
| Customer snapshot validation, Type 1 merge, tombstones and 30-minute schedule | Acceptance pending; see [customer snapshot](docs/guides/customer-snapshot.md) |
| Versioned left enrichment with anonymous and `customer_not_found` outcomes | Acceptance pending; see [customer enrichment](docs/guides/customer-enrichment.md) |
| Missing-customer repair and idempotent recovery after partial multi-table writes | Planned, next |
| End-to-end reconciliation of a deterministic fixture | Planned |

## M4 — Analytics

Exit criterion: business and platform-health dashboards form a demonstrable end-to-end loop.

| Work item | State |
|---|---|
| dbt sources, staging models, documentation and key tests | Planned |
| `fct_booking_journey` with ordered stages, attribution and instrumentation completeness | Planned |
| `fct_appointment` with cross-session visits, observation deadline and maturity | Planned |
| Three business marts with verified distinct counts and rollups | Planned |
| Affected-ID incremental rebuilds and a non-overlapping two-minute analytics job | Planned |
| Journey analytics dashboard | Planned |
| Platform-health dashboard | Planned |

## M5 — Recovery and production readiness

Exit criterion: measured results exist for recovery, load, freshness and schema evolution, including any missed targets.

| Work item | State |
|---|---|
| Ingestion-time reconciliation, late-event and customer repair, parameterized replay | Planned |
| Process termination, dependency outage and partial-write failure tests | Planned |
| Backward-compatible schema V2 and incompatible-change rejection | Planned |
| Load tests: 100 events/s for 60 minutes and 500 events/s for 5 minutes, with customer freshness and cost | Planned |
| Optimization of measured bottlenecks with before and after evidence | Planned |
| CI, configuration templates, access checks, secret scanning and restart rehearsal | Planned |

## M6 — Release

Exit criterion: a reviewer can reproduce, operate, fail, recover and inspect the platform from the documentation alone.

| Work item | State |
|---|---|
| Runbook, data dictionary, dbt docs and clean-room reproduction review | Planned |
| Demonstration of normal flow, quarantine, reconciliation and recovery | Planned |
| Tagged release, final acceptance table and shutdown of paid resources | Planned |

## Scope control

If a milestone slips, reduce chart count, visual polish, additional aggregate tables and deployment automation first. Do not remove contracts, deduplication, quarantine, late-data repair, cross-day metric semantics or recovery testing.
