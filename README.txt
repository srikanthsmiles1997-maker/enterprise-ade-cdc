ENTERPRISE ADE CDC PROJECT

ADLS root:
abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/

Unity Catalog:
enterprise_cdc_catalog

Run order:
1. 01_setup/00_project_setup
2. 01_setup/01_create_metadata_tables
3. 01_setup/02_create_audit_tables
4. 01_setup/03_load_metadata
5. 02_bronze/00_generic_bronze_ingestion
6. 03_silver/00_generic_silver_processing
7. 04_gold/00_build_dimensions
8. 04_gold/01_build_facts
9. 05_quality/00_reconciliation
10. 05_quality/01_schema_monitoring

Initial load: run Bronze + Silver with LOAD_MODE=SNAPSHOT for each entity.
CDC: after adding a CDC batch, rerun Bronze + Silver with LOAD_MODE=CDC.

Each .py file is Databricks source-notebook format. Cells are separated by # COMMAND ----------.
Each teaching cell contains one function and a short comment describing what it does.
