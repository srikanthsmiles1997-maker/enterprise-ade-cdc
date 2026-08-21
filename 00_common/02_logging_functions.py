# Databricks notebook source
# Cell 1: Append one run-level audit record.
def log_pipeline_run(run_id, pipeline_name, source_entity, load_type, start_ts, end_ts, status, records_read=0, records_written=0, records_rejected=0, insert_count=0, update_count=0, delete_count=0, error_code=None, error_message=None, triggered_by="MANUAL"):
    from datetime import datetime
    row = [(run_id,pipeline_name,source_entity,load_type,start_ts,end_ts,status,int(records_read),int(records_written),int(records_rejected),int(insert_count),int(update_count),int(delete_count),error_code,error_message,triggered_by,datetime.now())]
    schema = "run_id STRING, pipeline_name STRING, source_entity STRING, load_type STRING, start_timestamp TIMESTAMP, end_timestamp TIMESTAMP, status STRING, records_read BIGINT, records_written BIGINT, records_rejected BIGINT, insert_count BIGINT, update_count BIGINT, delete_count BIGINT, error_code STRING, error_message STRING, triggered_by STRING, created_timestamp TIMESTAMP"
    spark.createDataFrame(row, schema).write.mode("append").saveAsTable("enterprise_cdc_catalog.audit.pipeline_run_log")

# COMMAND ----------

# Cell 2: Append one reconciliation result.
def log_reconciliation(run_id, source_system, source_entity, load_type, source_count, bronze_count, silver_count, rejected_count, insert_count=0, update_count=0, delete_count=0):
    from datetime import datetime
    status = "MATCHED" if source_count == bronze_count else "MISMATCHED"
    message = f"Source={source_count}, Bronze={bronze_count}, Silver={silver_count}, Rejected={rejected_count}"
    row = [(run_id,source_system,source_entity,load_type,int(source_count),int(bronze_count),int(silver_count),int(rejected_count),int(insert_count),int(update_count),int(delete_count),status,message,datetime.now())]
    schema = "run_id STRING, source_system STRING, source_entity STRING, load_type STRING, source_record_count BIGINT, bronze_record_count BIGINT, silver_record_count BIGINT, rejected_record_count BIGINT, insert_count BIGINT, update_count BIGINT, delete_count BIGINT, reconciliation_status STRING, reconciliation_message STRING, reconciliation_timestamp TIMESTAMP"
    spark.createDataFrame(row, schema).write.mode("append").saveAsTable("enterprise_cdc_catalog.audit.reconciliation_log")
