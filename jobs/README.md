# Jobs

Versioned Databricks job templates.

`bronze_ingestion.template.json` runs `notebooks/ingest_bronze.py` once per manual start on an existing, tested classic cluster. It has no schedule and allows one concurrent run. Replace every placeholder and the catalog and storage parameters before creating the job. The `telehealth/` package must be in the same workspace Git folder.

`customer_snapshot.template.json` runs `notebooks/ingest_customers.py` every 30 minutes, one run at a time, with one retry. It is created paused. Replace the placeholders and storage names, complete the manual runs in the [guide](../docs/guides/customer-snapshot.md), then enable the schedule.
