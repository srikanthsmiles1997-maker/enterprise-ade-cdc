# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# Cell 1: Build a Gold sales fact by joining trusted Silver orders, items and payments.
def build_fact_sales():
    from pyspark.sql.functions import col
    orders=spark.table("enterprise_cdc_catalog.silver.orders").alias("o")
    items=spark.table("enterprise_cdc_catalog.silver.order_items").alias("i")
    payments=spark.table("enterprise_cdc_catalog.silver.payments").alias("p")
    fact=(orders.join(items,col("o.order_id")==col("i.order_id"),"inner").join(payments,col("o.order_id")==col("p.order_id"),"left").select(col("o.order_id"),col("o.customer_id"),col("i.order_item_id"),col("i.product_id"),col("o.order_ts"),col("o.order_status"),col("i.quantity"),col("i.unit_price"),col("i.line_amount"),col("p.payment_id"),col("p.payment_status"),col("p.payment_method")))
    path="abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc/medArch/gold/fact_sales"
    fact.write.format("delta").mode("overwrite").option("overwriteSchema","true").option("path",path).saveAsTable("enterprise_cdc_catalog.gold.fact_sales")
    return fact.count()

print("fact_sales rows:",build_fact_sales())

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN enterprise_cdc_catalog.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM enterprise_cdc_catalog.gold.dim_customer;
# MAGIC
# MAGIC SELECT COUNT(*) FROM enterprise_cdc_catalog.gold.dim_product;
# MAGIC
# MAGIC SELECT COUNT(*) FROM enterprise_cdc_catalog.gold.fact_sales;

# COMMAND ----------

