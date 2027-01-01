# Tests

Tests are added with their production contracts and code.

- `test_connectivity.py` checks the redacted environment gate behavior.
- `test_contracts.py` checks the Avro/rule agreement, all valid and invalid fixtures, retry identity, fail-closed unknown fields, and customer DDL controls.
- `test_customer_data.py` checks deterministic customer generation and updates, CSV round trips, the complete 10,000-row fixture, its manifest checksum, domains, and PostgreSQL configuration safety.

Planned work adds integration, reconciliation, schema-evolution, failure-recovery, and performance scenarios.

`test_journeys.py` verifies causal ordering, cross-day sessions, contract validity, deterministic IDs, expected outcomes and observation cutoffs. Test discovery is limited to `tests/` so manual connection scripts are not executed.

`test_delivery.py` checks Avro round trips, duplicate identity, corruption, customer remapping, Registry requests and acknowledgement failures with offline fakes.

`test_bronze.py` checks configuration boundaries, JAAS escaping, missing/duplicate Kafka coordinates and producer-report integrity. It does not simulate or certify Spark/Delta runtime recovery.

`test_silver_events.py` and `test_reconciliation.py` run the S03 stream on real local Spark and Delta. They need `requirements-spark-test.txt` and Java 17/21, and are skipped otherwise.

`test_event_validation.py` checks decoding, routing and Registry failure handling. `test_streaming_config.py` checks shared name, checkpoint and binding rules.

`test_customer_snapshot.py` runs B01 on local Spark. Its PostgreSQL tests also need `TEST_POSTGRES_DSN` for a disposable local server.

`test_enrichment.py` runs S04 on local Spark against customers published by B01.
