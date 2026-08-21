# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# Cell 1: Upsert all five entity-level ingestion configurations idempotently.
def load_ingestion_metadata():
    root = "abfss://landing@landingadls27.dfs.core.windows.net/enterprisecdc"
    entities = [
        ("erp","customers","source/erp/customers","customer_id",2),
        ("erp","products","source/erp/products","product_id",2),
        ("erp","orders","source/erp/orders","order_id",1),
        ("erp","order_items","source/erp/order_items","order_item_id",1),
        ("payment","payments","source/payment/payments","payment_id",1),
    ]
    rows = []
    for system, entity, rel, key, scd in entities:
        rows.append((system,entity,f"{root}/{rel}/snapshot/",f"{root}/{rel}/cdc/","csv",",",True,
                     f"enterprise_cdc_catalog.bronze.{entity}",f"{root}/medArch/bronze/{entity}",
                     f"enterprise_cdc_catalog.silver.{entity}",f"{root}/medArch/silver/{entity}",
                     key,"CDC",scd,"operation","source_lsn","commit_ts",True,"ADD_NEW_COLUMNS",True,True,
                     f"{root}/medArch/system/checkpoints/{entity}",f"{root}/medArch/system/schemas/{entity}",True))
    schema = "source_system STRING, source_entity STRING, source_snapshot_path STRING, source_cdc_path STRING, source_format STRING, delimiter STRING, header_flag BOOLEAN, bronze_table STRING, bronze_path STRING, silver_table STRING, silver_path STRING, business_key STRING, load_type STRING, scd_type INT, cdc_operation_column STRING, cdc_sequence_column STRING, cdc_timestamp_column STRING, schema_enforcement_flag BOOLEAN, schema_evolution_mode STRING, deduplicate_flag BOOLEAN, data_quality_flag BOOLEAN, checkpoint_path STRING, schema_location STRING, active_flag BOOLEAN"
    spark.createDataFrame(rows, schema).createOrReplaceTempView("v_ingestion_metadata")
    spark.sql("""
        MERGE INTO enterprise_cdc_catalog.config.ingestion_metadata t
        USING (SELECT *, current_timestamp() created_timestamp, current_timestamp() updated_timestamp FROM v_ingestion_metadata) s
        ON t.source_system=s.source_system AND t.source_entity=s.source_entity
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    return spark.table("enterprise_cdc_catalog.config.ingestion_metadata")

display(load_ingestion_metadata())

# COMMAND ----------

# Cell 2: Upsert all business-column schema contracts idempotently.
def load_schema_metadata():
    contracts = {
        "customers":[("customer_id","STRING",False,True,"NOT_NULL"),("first_name","STRING",False,False,"NOT_NULL"),("last_name","STRING",False,False,"NOT_NULL"),("email","STRING",True,False,"VALID_EMAIL"),("phone","STRING",True,False,None),("city","STRING",True,False,None),("state","STRING",True,False,None),("country","STRING",True,False,None),("customer_tier","STRING",True,False,"VALID_CUSTOMER_TIER"),("created_at","TIMESTAMP",False,False,"VALID_TIMESTAMP")],
        "products":[("product_id","STRING",False,True,"NOT_NULL"),("product_name","STRING",False,False,"NOT_NULL"),("category","STRING",True,False,None),("brand","STRING",True,False,None),("unit_price","DECIMAL(18,2)",False,False,"NON_NEGATIVE"),("active_flag","STRING",False,False,"VALID_YN_FLAG"),("created_at","TIMESTAMP",False,False,"VALID_TIMESTAMP")],
        "orders":[("order_id","STRING",False,True,"NOT_NULL"),("customer_id","STRING",False,False,"NOT_NULL"),("order_ts","TIMESTAMP",False,False,"VALID_TIMESTAMP"),("order_status","STRING",False,False,"VALID_ORDER_STATUS"),("currency","STRING",False,False,"VALID_CURRENCY"),("order_amount","DECIMAL(18,2)",False,False,"NON_NEGATIVE"),("shipping_city","STRING",True,False,None)],
        "order_items":[("order_item_id","STRING",False,True,"NOT_NULL"),("order_id","STRING",False,False,"NOT_NULL"),("product_id","STRING",False,False,"NOT_NULL"),("quantity","INT",False,False,"POSITIVE_INTEGER"),("unit_price","DECIMAL(18,2)",False,False,"NON_NEGATIVE"),("line_amount","DECIMAL(18,2)",False,False,"NON_NEGATIVE")],
        "payments":[("payment_id","STRING",False,True,"NOT_NULL"),("order_id","STRING",False,False,"NOT_NULL"),("payment_ts","TIMESTAMP",False,False,"VALID_TIMESTAMP"),("payment_method","STRING",False,False,"VALID_PAYMENT_METHOD"),("payment_status","STRING",False,False,"VALID_PAYMENT_STATUS"),("amount","DECIMAL(18,2)",False,False,"NON_NEGATIVE")]
    }
    rows = [(entity,*c,True) for entity, cols in contracts.items() for c in cols]
    schema = "source_entity STRING, column_name STRING, expected_data_type STRING, nullable_flag BOOLEAN, primary_key_flag BOOLEAN, dq_rule STRING, active_flag BOOLEAN"
    spark.createDataFrame(rows,schema).createOrReplaceTempView("v_schema_metadata")
    spark.sql("""
        MERGE INTO enterprise_cdc_catalog.config.schema_metadata t
        USING (SELECT *, current_timestamp() created_timestamp, current_timestamp() updated_timestamp FROM v_schema_metadata) s
        ON t.source_entity=s.source_entity AND t.column_name=s.column_name
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    return spark.table("enterprise_cdc_catalog.config.schema_metadata")

display(load_schema_metadata())

# COMMAND ----------

# Cell 3: Upsert all reusable DQ rules idempotently.
def load_dq_rules():
    rows = [
        ("DQ001","NOT_NULL","NULL_CHECK","{column} IS NOT NULL","NULL_VALUE","Mandatory column contains NULL","CRITICAL"),
        ("DQ002","NON_NEGATIVE","RANGE_CHECK","{column} >= 0","NEGATIVE_VALUE","Column contains a negative value","CRITICAL"),
        ("DQ003","POSITIVE_INTEGER","RANGE_CHECK","{column} > 0","INVALID_POSITIVE_VALUE","Column must contain a positive value","CRITICAL"),
        ("DQ004","VALID_EMAIL","FORMAT_CHECK",r"{column} IS NULL OR {column} RLIKE '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$'","INVALID_EMAIL","Email format is invalid","WARN"),
        ("DQ005","VALID_CUSTOMER_TIER","DOMAIN_CHECK","{column} IS NULL OR {column} IN ('BRONZE','SILVER','GOLD')","INVALID_CUSTOMER_TIER","Customer tier is invalid","WARN"),
        ("DQ006","VALID_TIMESTAMP","TYPE_CHECK","{column} IS NOT NULL","INVALID_TIMESTAMP","Timestamp cannot be converted","CRITICAL"),
        ("DQ007","VALID_YN_FLAG","DOMAIN_CHECK","{column} IN ('Y','N')","INVALID_YN_FLAG","Flag must be Y or N","CRITICAL"),
        ("DQ008","VALID_ORDER_STATUS","DOMAIN_CHECK","{column} IN ('CONFIRMED','SHIPPED','DELIVERED','CANCELLED')","INVALID_ORDER_STATUS","Order status is invalid","CRITICAL"),
        ("DQ009","VALID_CURRENCY","DOMAIN_CHECK","{column} IN ('INR')","INVALID_CURRENCY","Currency is invalid","WARN"),
        ("DQ010","VALID_PAYMENT_METHOD","DOMAIN_CHECK","{column} IN ('UPI','CARD','NETBANKING','COD')","INVALID_PAYMENT_METHOD","Payment method is invalid","CRITICAL"),
        ("DQ011","VALID_PAYMENT_STATUS","DOMAIN_CHECK","{column} IN ('SUCCESS','PENDING','REFUNDED','CANCELLED')","INVALID_PAYMENT_STATUS","Payment status is invalid","CRITICAL")]
    schema = "rule_id STRING, rule_name STRING, rule_type STRING, rule_expression STRING, error_code STRING, error_message STRING, severity STRING"
    df=spark.createDataFrame(rows,schema).withColumn("active_flag",__import__('pyspark').sql.functions.lit(True))
    df.createOrReplaceTempView("v_dq_rules")
    spark.sql("""
        MERGE INTO enterprise_cdc_catalog.config.dq_rule_metadata t
        USING (SELECT *, current_timestamp() created_timestamp, current_timestamp() updated_timestamp FROM v_dq_rules) s
        ON t.rule_name=s.rule_name
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    return spark.table("enterprise_cdc_catalog.config.dq_rule_metadata")

display(load_dq_rules())

# COMMAND ----------

# Cell 4: Validate business keys and DQ-rule mappings before ingestion.
def validate_metadata():
    missing_rules=spark.sql("""SELECT s.source_entity,s.column_name,s.dq_rule FROM enterprise_cdc_catalog.config.schema_metadata s LEFT JOIN enterprise_cdc_catalog.config.dq_rule_metadata d ON s.dq_rule=d.rule_name AND d.active_flag=true WHERE s.active_flag=true AND s.dq_rule IS NOT NULL AND d.rule_name IS NULL""")
    invalid_keys=spark.sql("""SELECT i.source_entity,i.business_key FROM enterprise_cdc_catalog.config.ingestion_metadata i LEFT JOIN enterprise_cdc_catalog.config.schema_metadata s ON i.source_entity=s.source_entity AND i.business_key=s.column_name AND s.active_flag=true WHERE i.active_flag=true AND s.column_name IS NULL""")
    if missing_rules.count() or invalid_keys.count():
        raise ValueError("Metadata validation failed.")
    return "Metadata validation passed."

print(validate_metadata())