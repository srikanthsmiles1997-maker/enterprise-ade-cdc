# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# Cell 1: Show current Bronze, Silver and quarantine counts for every active entity.
def reconciliation_dashboard():
    from pyspark.sql import Row
    rows=[]
    for m in spark.table("enterprise_cdc_catalog.config.ingestion_metadata").filter("active_flag=true").collect():
        e=m["source_entity"]
        b=spark.table(m["bronze_table"]).count() if spark.catalog.tableExists(m["bronze_table"]) else 0
        s=spark.table(m["silver_table"]).count() if spark.catalog.tableExists(m["silver_table"]) else 0
        q=spark.table("enterprise_cdc_catalog.quarantine.rejected_records").filter(f"source_entity='{e}'").count()
        rows.append(Row(source_entity=e,bronze_count=b,silver_count=s,quarantine_count=q))
    return spark.createDataFrame(rows)

display(reconciliation_dashboard())