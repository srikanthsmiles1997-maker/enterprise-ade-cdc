# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# Cell 1: Create the Unity Catalog catalog inside the existing ADLS root....
def create_catalog():
    spark.sql("""
        CREATE CATALOG IF NOT EXISTS enterprise_cdc_catalog
        MANAGED LOCATION 'abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/uc_managed'
        COMMENT 'Enterprise metadata-driven CDC platform'
    """)
    return "enterprise_cdc_catalog"

print(create_catalog())

# COMMAND ----------

# Cell 2: Create logical config, medallion, audit and quarantine schemas.
def create_schemas():
    for schema in ["config","bronze","silver","gold","audit","quarantine"]:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS enterprise_cdc_catalog.{schema}")
    return spark.sql("SHOW SCHEMAS IN enterprise_cdc_catalog")

display(create_schemas())

# COMMAND ----------

# Cell 3: Verify the existing external location covering the landing container.
def verify_external_location():
    return spark.sql("SHOW EXTERNAL LOCATIONS").filter("name='raw_data'")

display(verify_external_location())