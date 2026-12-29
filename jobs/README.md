# Jobs

Versioned Databricks job templates.

`bronze_ingestion.template.json` runs `notebooks/ingest_bronze.py` once per manual start on an existing, tested classic cluster. It has no schedule and allows one concurrent run. Replace every placeholder and the catalog and storage parameters before creating the job. The `telehealth/` package must be in the same workspace Git folder.
