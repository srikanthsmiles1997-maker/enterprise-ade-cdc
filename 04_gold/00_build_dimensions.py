# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# Cell 1: Build current customer and product Gold dimensions from Silver SCD2 tables.
def build_dimensions():
    root="abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/gold"
    customers=spark.table("enterprise_cdc_catalog.silver.customers").filter("is_current=true").select("customer_id","first_name","last_name","email","city","state","country","customer_tier")
    products=spark.table("enterprise_cdc_catalog.silver.products").filter("is_current=true").select("product_id","product_name","category","brand","unit_price","active_flag")
    customers.write.format("delta").mode("overwrite").option("overwriteSchema","true").option("path",f"{root}/dim_customer").saveAsTable("enterprise_cdc_catalog.gold.dim_customer")
    products.write.format("delta").mode("overwrite").option("overwriteSchema","true").option("path",f"{root}/dim_product").saveAsTable("enterprise_cdc_catalog.gold.dim_product")
    return {"dim_customer":customers.count(),"dim_product":products.count()}

print(build_dimensions())

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN enterprise_cdc_catalog.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN enterprise_cdc_catalog.silver;

# COMMAND ----------

