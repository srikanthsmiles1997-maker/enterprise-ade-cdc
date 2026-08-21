# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# Cell 1: Create entity-level ingestion metadata.
def create_ingestion_metadata():
    spark.sql("""
        CREATE TABLE IF NOT EXISTS enterprise_cdc_catalog.config.ingestion_metadata (
            source_system STRING, source_entity STRING, source_snapshot_path STRING, source_cdc_path STRING,
            source_format STRING, delimiter STRING, header_flag BOOLEAN,
            bronze_table STRING, bronze_path STRING, silver_table STRING, silver_path STRING,
            business_key STRING, load_type STRING, scd_type INT,
            cdc_operation_column STRING, cdc_sequence_column STRING, cdc_timestamp_column STRING,
            schema_enforcement_flag BOOLEAN, schema_evolution_mode STRING,
            deduplicate_flag BOOLEAN, data_quality_flag BOOLEAN,
            checkpoint_path STRING, schema_location STRING, active_flag BOOLEAN,
            created_timestamp TIMESTAMP, updated_timestamp TIMESTAMP
        ) USING DELTA
        LOCATION 'abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/uc_managed/config/ingestion_metadata'
    """)

create_ingestion_metadata()

# COMMAND ----------

# Cell 2: Create column-level schema contract metadata.
def create_schema_metadata():
    spark.sql("""
        CREATE TABLE IF NOT EXISTS enterprise_cdc_catalog.config.schema_metadata (
            source_entity STRING, column_name STRING, expected_data_type STRING,
            nullable_flag BOOLEAN, primary_key_flag BOOLEAN, dq_rule STRING,
            active_flag BOOLEAN, created_timestamp TIMESTAMP, updated_timestamp TIMESTAMP
        ) USING DELTA
        LOCATION 'abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/uc_managed/config/schema_metadata'
    """)

create_schema_metadata()

# COMMAND ----------

# Cell 3: Create reusable DQ-rule definitions.
def create_dq_rule_metadata():
    spark.sql("""
        CREATE TABLE IF NOT EXISTS enterprise_cdc_catalog.config.dq_rule_metadata (
            rule_id STRING, rule_name STRING, rule_type STRING, rule_expression STRING,
            error_code STRING, error_message STRING, severity STRING,
            active_flag BOOLEAN, created_timestamp TIMESTAMP, updated_timestamp TIMESTAMP
        ) USING DELTA
        LOCATION 'abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/uc_managed/config/dq_rule_metadata'
    """)

create_dq_rule_metadata()