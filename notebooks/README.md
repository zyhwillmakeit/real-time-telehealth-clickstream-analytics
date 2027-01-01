# Notebooks

Databricks source notebooks. Import the repository as a Git folder so the sibling `telehealth/` package is importable, or set the `repo_root` widget.

| Notebook | Type | Purpose |
|---|---|---|
| `ingest_bronze.py` | Job runner | S01: Kafka to Bronze, once or continuously |
| `validate_deliveries.py` | Job runner | S02: decode, validate and quarantine |
| `deduplicate_events.py` | Job runner | S03: unique events, followed by a reconciliation query |
| `enrich_events.py` | Job runner | S04: customer context for unique events, followed by a coverage check |
| `ingest_customers.py` | Job runner | B01: check and publish the current customer snapshot |
| `kafka_avro_roundtrip_check.py` | Check | Decode one acknowledged Kafka record and compare its event ID |
| `bronze_ingestion_acceptance.py` | Acceptance | Staged A/B/C restart test; the default `REVIEW` stage only reads saved evidence |
| `validation_boundary_acceptance.py` | Acceptance | Six-delivery classification and restart test |

Widget defaults in the acceptance notebooks and `validate_deliveries.py` name cloud resources that already exist. Keep them when reviewing an accepted run. For a new run, change the source, target, checkpoint and evidence directory together, and never overwrite completed evidence.

Credentials come from Databricks Secrets. Notebooks are committed without outputs.
