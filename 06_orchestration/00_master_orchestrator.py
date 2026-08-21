# Databricks notebook source
# Cell 1: Run generic Bronze and Silver notebooks for every active entity.
def run_master_pipeline():
    dbutils.widgets.removeAll()
    dbutils.widgets.dropdown("LOAD_MODE","SNAPSHOT",["SNAPSHOT","CDC"])
    mode=dbutils.widgets.get("LOAD_MODE")
    entities=[r["source_entity"] for r in spark.table("enterprise_cdc_catalog.config.ingestion_metadata").filter("active_flag=true").select("source_entity").collect()]
    result=[]
    for entity in entities:
        bronze=dbutils.notebook.run("../02_bronze/00_generic_bronze_ingestion",0,{"SOURCE_ENTITY":entity,"LOAD_MODE":mode,"TRIGGERED_BY":"DATABRICKS_WORKFLOW"})
        silver=dbutils.notebook.run("../03_silver/00_generic_silver_processing",0,{"SOURCE_ENTITY":entity,"LOAD_MODE":mode})
        result.append((entity,bronze,silver))
    return result

print(run_master_pipeline())
