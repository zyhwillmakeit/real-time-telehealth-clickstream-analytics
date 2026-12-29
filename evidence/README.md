# Evidence

Reviewed acceptance records and fixtures. Large raw logs and generated payloads are excluded from version control.

| Area | Record | Basis |
|---|---|---|
| Environment | [environment](environment/README.md) | Local setup verified; cloud connectivity gate blocked |
| Customer source | [customer-snapshot](customer-snapshot/README.md) | Reproducible 10,000-customer V1 snapshot and manifest |
| Journey simulation | [acceptance](journey-simulation/acceptance.json) | Deterministic journey counts and checksums |
| Kafka delivery | [acceptance](kafka-delivery/acceptance.json) | Offline validation; no live Registry or Avro evidence recorded |
| Bronze ingestion | [bronze-ingestion](bronze-ingestion/README.md) | Owner-confirmed restart: 40 reported offsets matched, 30 → 50 rows |
| Validation and quarantine | [validation](validation/README.md) | Owner-confirmed: 50 → 50 rows, and six deliveries as 4 valid and 2 quarantined |

Original cloud reports stay in the Databricks Volume paths named in each record.

## Earlier numbering

Records written before the repository was restructured refer to numbered days or steps. Their results are unchanged.

| Number | Work item |
|---|---|
| 2 | Environment and connectivity |
| 4 | Customer source data |
| 5 | Journey simulation |
| 6 | Kafka delivery |
| 7 | Bronze ingestion (S01) |
| 8 | Validation and quarantine (S02) |
| 9 | Event deduplication (S03) |
| 23 | Failure-recovery testing |
