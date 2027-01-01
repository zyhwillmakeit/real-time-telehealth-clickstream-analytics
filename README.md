# Real-Time Telehealth Clickstream Analytics Platform

An end-to-end data engineering project that turns unreliable, continuously arriving telehealth product events and periodically refreshed customer attributes into reliable analytics data.

The platform simulates patient booking and virtual-visit journeys, transports events through Kafka, processes them with Spark Structured Streaming on Databricks, and stores raw and curated data in Delta Lake. Customer master data is ingested from PostgreSQL on a schedule and joined to behavioral events. dbt then builds business-ready facts and marts for product analytics and platform-health dashboards.

## Business questions

- Where do users leave the booking journey?
- How does booking conversion vary by device, specialty, membership plan, acquisition channel, and region?
- Which booked appointments progress to a started and completed virtual visit?
- Which appointments are still inside their observation window and should not yet count as incomplete?
- Are dashboards based on fresh, valid, deduplicated, and recoverable data?

## Architecture

```mermaid
flowchart LR
    G[Python journey simulator] --> K[Kafka + Schema Registry]
    K --> B[(Bronze raw events)]
    B --> V[Validate and quarantine]
    V --> S[Watermark and deduplicate]
    S --> C[(Silver clickstream)]

    P[(PostgreSQL customer master)] --> CB[Scheduled snapshot ingestion]
    CB --> D[(Silver customer dimension)]

    C --> J[Micro-batch customer enrichment]
    D --> J
    J --> E[(Silver enriched events)]
    E --> DBT[dbt facts and marts]
    DBT --> BI[Journey analytics dashboard]

    B --> R[Daily reconciliation and replay]
    R --> C
    R --> E

    V -. quality .-> O[(Operations metrics)]
    S -. latency and duplicates .-> O
    CB -. freshness .-> O
    DBT -. tests and publish state .-> O
    R -. reconciliation .-> O
    O --> H[Platform health dashboard]
```

See [Architecture](docs/architecture.md) for component responsibilities, data layers, recovery behavior, and deployment boundaries.

## Data products

| Product | Grain | Purpose |
|---|---|---|
| `fct_booking_journey` | One booking attempt | Ordered funnel stages and journey attribution |
| `fct_appointment` | One booked appointment | Cross-session, cross-day visit outcomes and maturity |
| `mart_booking_funnel` | Journey cohort day × business dimensions | Funnel counts, denominators, and conversion rates |
| `mart_visit_cohort` | Appointment cohort day × business dimensions | Mature appointment outcomes and completion rates |
| `mart_customer_activity_daily` | Day × customer × activity dimensions | Correct distinct-customer analysis after filtering |
| Platform health marts | Job × five-minute window | Freshness, latency, duplicates, invalid records, and recovery |

## Reliability rules

- Bronze preserves each Kafka delivery and its topic, partition, offset, schema ID, and raw payload.
- Invalid records are quarantined with explicit error codes; they are never silently discarded.
- A 30-minute event-time watermark bounds streaming deduplication state.
- An insert-only merge on `event_id` protects the durable event table from replay duplicates.
- Data that arrives beyond the real-time window is recovered from pre-watermark data during reconciliation.
- Customer enrichment is a left join and records the customer snapshot used.
- Each streaming query has an independent persistent checkpoint.
- dbt incremental models rebuild the complete history of affected journeys and appointments.

## Initial service objectives

These are targets to validate, not claimed results.

| Objective | Initial target |
|---|---:|
| Valid clickstream event to published Gold data, warm compute | p95 < 5 minutes |
| Customer source change to published dimension | p95 < 60 minutes |
| Real-time event-time lateness threshold | 30 minutes |
| Duplicate business events downstream | 0 in the acceptance dataset |
| Invalid event handling | 100% traceable to raw delivery and quarantine reason |
| Failure recovery | Resume and catch up within 10 minutes in the controlled test |
| Eventual completeness | Reconciled output matches the generator manifest |

See [Metric contracts](docs/metrics.md) for formulas, the [V1 data contract](docs/data-contract.md) for event and customer-source rules, [deterministic customer data](docs/guides/customer-data.md) for source fixtures and update behavior, and [project scope](docs/project-scope.md) for assumptions and exclusions.

## Status

| Capability | State |
|---|---|
| Event contracts, customer source and journey simulator | Complete |
| Kafka to Bronze ingestion (S01) | Accepted on Databricks for normal stop and restart |
| Validation and quarantine (S02) | Core acceptance passed on Databricks; three live checks pending |
| Watermark, deduplication, unique events (S03) and reconciliation report | Implemented and tested locally; Databricks acceptance pending |
| Customer snapshot and current dimension (B01) | Implemented and tested locally; Databricks acceptance pending |
| Customer enrichment (S04) | Implemented and tested locally; Databricks acceptance pending |
| Missing-customer and scheduled late-event repair | Planned |
| dbt facts, marts and dashboards | Planned |
| Failure recovery, load tests and CI | Planned |

Databricks results are owner-reported; the [evidence index](evidence/README.md) records the basis and limits of each one. The [roadmap](ROADMAP.md) lists the remaining work.

## Getting started

Requires Python 3.11.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.lock
```

Check the contracts and run the tests. No cloud account is needed:

```bash
python -m telehealth.contracts
python -m pytest -q
```

Generate a deterministic journey dataset and plan its Kafka deliveries offline:

```bash
python -m scripts.generate_journeys
python -m scripts.publish_events --output-dir data/deliveries-preview
```

The S03 tests run on a real local Spark and Delta. They are skipped unless you install `requirements-spark-test.txt` and have Java 17 or 21.

To connect cloud services, copy `.env.example` to `.env` and follow [Environment and connectivity](docs/guides/environment.md).

## Repository layout

```text
telehealth/          Shared Python package
  contracts.py         Event contract loading and validation
  customers.py         Customer contract and validation
  simulator/           Customers, journeys, delivery faults and Kafka producer
  streaming/           S01 ingestion, S02 validation, S03 unique events, S04 enrichment
  batch/               B01 customer snapshot
scripts/             Command-line entry points
notebooks/           Databricks job runners and acceptance notebooks
jobs/                Databricks job templates
contracts/           Avro schema, business rules, fixtures and source DDL
dbt_telehealth/      Facts, marts and dbt tests (planned)
dashboards/          Dashboard exports (planned)
tests/               Unit and local Spark tests
docs/                Architecture, contracts, decisions and operating guides
evidence/            Reviewed acceptance records and fixtures
```

## Documentation

| Topic | Document |
|---|---|
| Design | [Architecture](docs/architecture.md), [decisions](docs/decisions.md), [scope](docs/project-scope.md) |
| Definitions | [Data contract](docs/data-contract.md), [metric contracts](docs/metrics.md) |
| Source data | [Customer data](docs/guides/customer-data.md), [journey simulation](docs/guides/journey-simulation.md), [Kafka delivery](docs/guides/kafka-delivery.md) |
| Customer dimension | [Customer snapshot](docs/guides/customer-snapshot.md) |
| Streaming | [Bronze ingestion](docs/guides/bronze-ingestion.md), [validation and quarantine](docs/guides/validation-and-quarantine.md), [event deduplication](docs/guides/event-deduplication.md), [customer enrichment](docs/guides/customer-enrichment.md) |
| Acceptance | [Validation boundary test](docs/guides/validation-boundary-test.md), [notebooks](notebooks/README.md), [evidence](evidence/README.md) |

## Safety and privacy

The project uses synthetic product-analytics data only. It contains no real patient, clinical, diagnosis, payment, or protected health information. `visit_completed` represents an observed product event in the simulation, not independently verified clinical care.
