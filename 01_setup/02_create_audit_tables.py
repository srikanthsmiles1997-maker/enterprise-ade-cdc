# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# Cell 1: Create the run-level audit table.
def create_pipeline_run_log():
    spark.sql("""
        CREATE TABLE IF NOT EXISTS enterprise_cdc_catalog.audit.pipeline_run_log (
            run_id STRING, pipeline_name STRING, source_entity STRING, load_type STRING,
            start_timestamp TIMESTAMP, end_timestamp TIMESTAMP, status STRING,
            records_read BIGINT, records_written BIGINT, records_rejected BIGINT,
            insert_count BIGINT, update_count BIGINT, delete_count BIGINT,
            error_code STRING, error_message STRING, triggered_by STRING, created_timestamp TIMESTAMP
        ) USING DELTA LOCATION 'abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/audit/pipeline_run_log'
    """)

create_pipeline_run_log()

# COMMAND ----------

# Cell 2: Create the file-level audit table.
def create_file_processing_log():
    spark.sql("""
        CREATE TABLE IF NOT EXISTS enterprise_cdc_catalog.audit.file_processing_log (
            run_id STRING, source_system STRING, source_entity STRING,
            file_name STRING, file_path STRING, file_modification_time TIMESTAMP,
            load_type STRING, processing_status STRING, records_read BIGINT,
            records_written BIGINT, records_rejected BIGINT,
            start_timestamp TIMESTAMP, end_timestamp TIMESTAMP,
            error_message STRING, created_timestamp TIMESTAMP
        ) USING DELTA LOCATION 'abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/audit/file_processing_log'
    """)

create_file_processing_log()

# COMMAND ----------

# Cell 3: Create the reconciliation audit table.
def create_reconciliation_log():
    spark.sql("""
        CREATE TABLE IF NOT EXISTS enterprise_cdc_catalog.audit.reconciliation_log (
            run_id STRING, source_system STRING, source_entity STRING, load_type STRING,
            source_record_count BIGINT, bronze_record_count BIGINT, silver_record_count BIGINT,
            rejected_record_count BIGINT, insert_count BIGINT, update_count BIGINT, delete_count BIGINT,
            reconciliation_status STRING, reconciliation_message STRING, reconciliation_timestamp TIMESTAMP
        ) USING DELTA LOCATION 'abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/audit/reconciliation_log'
    """)

create_reconciliation_log()

# COMMAND ----------

# Cell 4: Create the schema-change audit table.
def create_schema_change_log():
    spark.sql("""
        CREATE TABLE IF NOT EXISTS enterprise_cdc_catalog.audit.schema_change_log (
            run_id STRING, source_system STRING, source_entity STRING, change_type STRING,
            column_name STRING, old_data_type STRING, new_data_type STRING,
            old_schema_json STRING, new_schema_json STRING, evolution_action STRING,
            evolution_status STRING, error_message STRING,
            detected_timestamp TIMESTAMP, created_timestamp TIMESTAMP
        ) USING DELTA LOCATION 'abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/audit/schema_change_log'
    """)

create_schema_change_log()

# COMMAND ----------

# Cell 5: Create the generic quarantine table.
def create_rejected_records():
    spark.sql("""
        CREATE TABLE IF NOT EXISTS enterprise_cdc_catalog.quarantine.rejected_records (
            run_id STRING, source_system STRING, source_entity STRING, business_key_value STRING,
            rule_id STRING, rule_name STRING, error_code STRING, error_message STRING, severity STRING,
            failed_column STRING, failed_value STRING, source_file_name STRING, source_file_path STRING,
            raw_record STRING, rejected_timestamp TIMESTAMP, created_timestamp TIMESTAMP
        ) USING DELTA LOCATION 'abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/quarantine/rejected_records'
    """)

create_rejected_records()