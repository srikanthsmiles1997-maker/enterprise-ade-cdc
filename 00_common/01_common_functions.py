# Databricks notebook source
# Cell 1: Generate a unique pipeline run ID.
def generate_run_id(source_entity):
    from datetime import datetime
    import uuid
    return f"{source_entity}_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"

# COMMAND ----------

# Cell 2: Read exactly one active ingestion-metadata row.
def get_ingestion_metadata(source_entity):
    from pyspark.sql.functions import col
    df = spark.table("enterprise_cdc_catalog.config.ingestion_metadata").filter((col("source_entity") == source_entity) & (col("active_flag") == True))
    if df.count() != 1:
        raise ValueError(f"Expected exactly one active metadata row for {source_entity}.")
    return df.first()

# COMMAND ----------

# Cell 3: Resolve snapshot or CDC source path from metadata.
def resolve_source_path(metadata, load_mode):
    mode = load_mode.upper()
    if mode == "SNAPSHOT":
        return metadata["source_snapshot_path"]
    if mode == "CDC":
        return metadata["source_cdc_path"]
    raise ValueError(f"Unsupported LOAD_MODE={load_mode}")

# COMMAND ----------

# Cell 4: Register an existing Delta path as a Unity Catalog external table.
def register_external_delta_table(table_name, table_path):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name} USING DELTA LOCATION '{table_path}'")
    return table_name
