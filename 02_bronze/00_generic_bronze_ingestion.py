# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# Cell 1: Create runtime parameters for the generic Bronze notebook.
def create_runtime_parameters():
    dbutils.widgets.removeAll()
    dbutils.widgets.text("SOURCE_ENTITY","customers")
    dbutils.widgets.dropdown("LOAD_MODE","SNAPSHOT",["SNAPSHOT","CDC"])
    dbutils.widgets.text("TRIGGERED_BY","MANUAL")
    return {"source_entity":dbutils.widgets.get("SOURCE_ENTITY").strip().lower(),"load_mode":dbutils.widgets.get("LOAD_MODE").strip().upper(),"triggered_by":dbutils.widgets.get("TRIGGERED_BY").strip().upper()}

PARAMS=create_runtime_parameters()
print(PARAMS)

# COMMAND ----------

# Cell 2: Resolve one entity's metadata and create execution context.
# Cell 2: Build execution context and keep Snapshot/CDC Auto Loader state separate.
def build_execution_context():
    from datetime import datetime
    import uuid

    entity = PARAMS["source_entity"]

    metadata_df = (
        spark.table("enterprise_cdc_catalog.config.ingestion_metadata")
        .filter(
            f"source_entity = '{entity}' "
            f"AND active_flag = true"
        )
    )

    if metadata_df.count() != 1:
        raise ValueError(
            f"Expected one active metadata row for {entity}."
        )

    m = metadata_df.first().asDict()

    # Resolve source path
    if PARAMS["load_mode"] == "SNAPSHOT":
        m["source_path"] = m["source_snapshot_path"]

        # Keep existing snapshot state
        m["runtime_checkpoint_path"] = m["checkpoint_path"]
        m["runtime_schema_location"] = m["schema_location"]

    elif PARAMS["load_mode"] == "CDC":
        m["source_path"] = m["source_cdc_path"]

        # CDC has extra columns: operation, source_lsn, commit_ts.
        # Therefore it gets its own Auto Loader state.
        m["runtime_checkpoint_path"] = (
            f"{m['checkpoint_path']}/cdc"
        )

        m["runtime_schema_location"] = (
            f"{m['schema_location']}/cdc"
        )

    else:
        raise ValueError(
            f"Invalid LOAD_MODE: {PARAMS['load_mode']}"
        )

    m["run_id"] = (
        f"{entity}_"
        f"{datetime.now().strftime('%Y%m%d_%H%M%S')}_"
        f"{uuid.uuid4().hex[:8]}"
    )

    m["start_ts"] = datetime.now()
    m["pipeline_name"] = "generic_bronze_ingestion"

    return m


CTX = build_execution_context()

print("Entity       :", CTX["source_entity"])
print("Load Mode    :", PARAMS["load_mode"])
print("Source       :", CTX["source_path"])
print("Checkpoint   :", CTX["runtime_checkpoint_path"])
print("Schema State :", CTX["runtime_schema_location"])

# COMMAND ----------

# Cell 3: Validate the metadata-resolved source path is accessible and non-empty.
def validate_source_path():
    items=dbutils.fs.ls(CTX["source_path"])
    if not items:
        raise ValueError(f"Source path is empty: {CTX['source_path']}")
    return spark.createDataFrame([(x.name,x.path) for x in items],["name","path"])

display(validate_source_path())

# COMMAND ----------

# Cell 4: Read Snapshot or CDC using its independent Auto Loader schema state.
def create_autoloader_stream():

    mode_map = {
        "ADD_NEW_COLUMNS": "addNewColumns",
        "RESCUE": "rescue",
        "FAIL_ON_NEW_COLUMNS": "failOnNewColumns",
        "NONE": "none"
    }

    evolution = mode_map.get(
        CTX["schema_evolution_mode"].upper(),
        "addNewColumns"
    )

    return (
        spark.readStream
        .format("cloudFiles")

        .option(
            "cloudFiles.format",
            CTX["source_format"]
        )

        .option(
            "cloudFiles.schemaLocation",
            CTX["runtime_schema_location"]
        )

        .option(
            "cloudFiles.schemaEvolutionMode",
            evolution
        )

        .option(
            "cloudFiles.includeExistingFiles",
            "true"
        )

        .option(
            "header",
            str(CTX["header_flag"]).lower()
        )

        .option(
            "delimiter",
            CTX["delimiter"]
        )

        .load(
            CTX["source_path"]
        )
    )


BRONZE_STREAM_DF = create_autoloader_stream()

BRONZE_STREAM_DF.printSchema()

# COMMAND ----------

# Cell 5: Add technical lineage columns while preserving source data.
def enrich_bronze_records():
    from pyspark.sql.functions import col,lit,current_timestamp,regexp_extract
    return (BRONZE_STREAM_DF.withColumn("_run_id",lit(CTX["run_id"]))
            .withColumn("_ingestion_timestamp",current_timestamp())
            .withColumn("_source_system",lit(CTX["source_system"]))
            .withColumn("_source_entity",lit(CTX["source_entity"]))
            .withColumn("_load_mode",lit(PARAMS["load_mode"]))
            .withColumn("_source_file_path",col("_metadata.file_path"))
            .withColumn("_source_file_name",col("_metadata.file_name"))
            .withColumn("_source_file_modification_time",col("_metadata.file_modification_time"))
            .withColumn("_business_date",regexp_extract(col("_metadata.file_path"),r"business_date=(\d{4}-\d{2}-\d{2})",1).cast("date")))

BRONZE_ENRICHED_DF=enrich_bronze_records()
BRONZE_ENRICHED_DF.printSchema()

# COMMAND ----------

# Cell 6: Write new files to Bronze and allow additive Bronze schema evolution.
def write_bronze_available_now():

    query = (
        BRONZE_ENRICHED_DF.writeStream
        .format("delta")

        # Allow new CDC/additive columns in Bronze
        .option(
            "mergeSchema",
            "true"
        )

        .option(
            "checkpointLocation",
            CTX["runtime_checkpoint_path"]
        )

        .trigger(
            availableNow=True
        )

        .start(
            CTX["bronze_path"]
        )
    )

    query.awaitTermination()

    return query.lastProgress


print(write_bronze_available_now())

# COMMAND ----------

# Cell 7: Register the Bronze path as a Unity Catalog external Delta table.
def register_bronze_table():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {CTX['bronze_table']} USING DELTA LOCATION '{CTX['bronze_path']}'")
    return spark.sql(f"DESCRIBE DETAIL {CTX['bronze_table']}")

display(register_bronze_table())

# COMMAND ----------

# Cell 8: Write run, file and reconciliation audit records for this Bronze execution.
def audit_bronze_run():
    from datetime import datetime
    from pyspark.sql.functions import col,lit,current_timestamp,count as spark_count
    end_ts=datetime.now()
    bronze_count=spark.table(CTX["bronze_table"]).filter(col("_run_id")==CTX["run_id"]).count()
    source_count=(spark.read.format(CTX["source_format"]).option("header",str(CTX["header_flag"]).lower()).option("delimiter",CTX["delimiter"]).load(CTX["source_path"]).count())
    run=[(CTX["run_id"],"generic_bronze_ingestion",CTX["source_entity"],PARAMS["load_mode"],CTX["start_ts"],end_ts,"SUCCESS",source_count,bronze_count,0,0,0,0,None,None,PARAMS["triggered_by"],end_ts)]
    run_schema="run_id STRING, pipeline_name STRING, source_entity STRING, load_type STRING, start_timestamp TIMESTAMP, end_timestamp TIMESTAMP, status STRING, records_read BIGINT, records_written BIGINT, records_rejected BIGINT, insert_count BIGINT, update_count BIGINT, delete_count BIGINT, error_code STRING, error_message STRING, triggered_by STRING, created_timestamp TIMESTAMP"
    spark.createDataFrame(run,run_schema).write.mode("append").saveAsTable("enterprise_cdc_catalog.audit.pipeline_run_log")
    files=(spark.table(CTX["bronze_table"]).filter(col("_run_id")==CTX["run_id"]).groupBy("_source_file_name","_source_file_path","_source_file_modification_time").agg(spark_count(lit(1)).alias("records_read"))
           .withColumn("run_id",lit(CTX["run_id"])).withColumn("source_system",lit(CTX["source_system"])).withColumn("source_entity",lit(CTX["source_entity"])).withColumn("load_type",lit(PARAMS["load_mode"])).withColumn("processing_status",lit("SUCCESS")).withColumn("records_written",col("records_read")).withColumn("records_rejected",lit(0).cast("bigint")).withColumn("start_timestamp",lit(CTX["start_ts"]).cast("timestamp")).withColumn("end_timestamp",lit(end_ts).cast("timestamp")).withColumn("error_message",lit(None).cast("string")).withColumn("created_timestamp",current_timestamp())
           .select("run_id","source_system","source_entity",col("_source_file_name").alias("file_name"),col("_source_file_path").alias("file_path"),col("_source_file_modification_time").alias("file_modification_time"),"load_type","processing_status","records_read","records_written","records_rejected","start_timestamp","end_timestamp","error_message","created_timestamp"))
    if files.count(): files.write.mode("append").saveAsTable("enterprise_cdc_catalog.audit.file_processing_log")
    status="MATCHED" if source_count==bronze_count else "MISMATCHED"
    rec=[(CTX["run_id"],CTX["source_system"],CTX["source_entity"],PARAMS["load_mode"],source_count,bronze_count,0,0,0,0,0,status,f"Source={source_count}, Bronze={bronze_count}",end_ts)]
    rec_schema="run_id STRING, source_system STRING, source_entity STRING, load_type STRING, source_record_count BIGINT, bronze_record_count BIGINT, silver_record_count BIGINT, rejected_record_count BIGINT, insert_count BIGINT, update_count BIGINT, delete_count BIGINT, reconciliation_status STRING, reconciliation_message STRING, reconciliation_timestamp TIMESTAMP"
    spark.createDataFrame(rec,rec_schema).write.mode("append").saveAsTable("enterprise_cdc_catalog.audit.reconciliation_log")
    return {"source":source_count,"bronze":bronze_count,"status":status}

print(audit_bronze_run())

# COMMAND ----------

# MAGIC %sql
# MAGIC show tables in enterprise_cdc_catalog.bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE enterprise_cdc_catalog.silver.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE enterprise_cdc_catalog.bronze.customers;

# COMMAND ----------

