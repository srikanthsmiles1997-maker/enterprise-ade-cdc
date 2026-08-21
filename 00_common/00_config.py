# Databricks notebook source
# Cell 1: Return all project paths and Unity Catalog names.
def get_project_config():
    project_root = "abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc"
    medallion_root = f"{project_root}/medArch"
    return {
        "PROJECT_ROOT": project_root,
        "SOURCE_ROOT": f"{project_root}/source",
        "REFERENCE_ROOT": f"{project_root}/reference",
        "MEDALLION_ROOT": medallion_root,
        "BRONZE_ROOT": f"{medallion_root}/bronze",
        "SILVER_ROOT": f"{medallion_root}/silver",
        "GOLD_ROOT": f"{medallion_root}/gold",
        "QUARANTINE_ROOT": f"{medallion_root}/quarantine",
        "AUDIT_ROOT": f"{medallion_root}/audit",
        "CHECKPOINT_ROOT": f"{medallion_root}/system/checkpoints",
        "SCHEMA_ROOT": f"{medallion_root}/system/schemas",
        "UC_MANAGED_ROOT": f"{medallion_root}/uc_managed",
        "CATALOG": "enterprise_cdc_catalog",
    }

CONFIG = get_project_config()
print(CONFIG)

# COMMAND ----------

# Cell 2: Validate the main ADLS folders are accessible.
def validate_project_storage():
    paths = [CONFIG[k] for k in ["PROJECT_ROOT","SOURCE_ROOT","REFERENCE_ROOT","MEDALLION_ROOT","BRONZE_ROOT","SILVER_ROOT","GOLD_ROOT","QUARANTINE_ROOT","AUDIT_ROOT","CHECKPOINT_ROOT","SCHEMA_ROOT","UC_MANAGED_ROOT"]]
    result = []
    for path in paths:
        try:
            dbutils.fs.ls(path)
            result.append((path, "OK"))
        except Exception as exc:
            result.append((path, f"FAILED: {exc}"))
    return spark.createDataFrame(result, ["path","status"])

display(validate_project_storage())
