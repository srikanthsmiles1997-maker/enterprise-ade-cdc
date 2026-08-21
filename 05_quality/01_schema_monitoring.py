# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# Cell 1: Detect Bronze columns that are not yet approved in schema metadata.
def detect_schema_drift():
    from pyspark.sql import Row
    technical = {
    "operation",
    "source_lsn",
    "commit_ts",
    "business_date", 
    "_rescued_data",            
    "_run_id",
    "_ingestion_timestamp",
    "_source_system",
    "_source_entity",
    "_load_mode",
    "_source_file_path",
    "_source_file_name",
    "_source_file_modification_time",
    "_business_date"
}
    output=[]
    for m in spark.table("enterprise_cdc_catalog.config.ingestion_metadata").filter("active_flag=true").collect():
        if not spark.catalog.tableExists(m["bronze_table"]): continue
        bronze=set(spark.table(m["bronze_table"]).columns)-technical
        approved={r["column_name"] for r in spark.table("enterprise_cdc_catalog.config.schema_metadata").filter(f"source_entity='{m['source_entity']}' AND active_flag=true").select("column_name").collect()}
        for c in sorted(bronze-approved): output.append(Row(source_entity=m["source_entity"],column_name=c,change_type="ADD_COLUMN",status="UNAPPROVED"))
    return spark.createDataFrame(output) if output else spark.createDataFrame([],"source_entity STRING, column_name STRING, change_type STRING, status STRING")

display(detect_schema_drift())

# COMMAND ----------

