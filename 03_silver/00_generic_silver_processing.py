# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# Cell 1: Create runtime parameters for generic Silver processing.
def create_silver_parameters():
    dbutils.widgets.removeAll()
    dbutils.widgets.text("SOURCE_ENTITY","customers")
    dbutils.widgets.dropdown("LOAD_MODE","SNAPSHOT",["SNAPSHOT","CDC"])
    return {"source_entity":dbutils.widgets.get("SOURCE_ENTITY").strip().lower(),"load_mode":dbutils.widgets.get("LOAD_MODE").strip().upper()}

SILVER_PARAMS=create_silver_parameters()
print(SILVER_PARAMS)

# COMMAND ----------

# Cell 2: Load metadata and Bronze rows for the selected entity/load mode.
def load_silver_input():
    from pyspark.sql.functions import col
    entity=SILVER_PARAMS["source_entity"]
    mdf=spark.table("enterprise_cdc_catalog.config.ingestion_metadata").filter((col("source_entity")==entity)&(col("active_flag")==True))
    if mdf.count()!=1: raise ValueError(f"Expected one active metadata row for {entity}")
    meta=mdf.first().asDict()
    df=spark.table(meta["bronze_table"]).filter(col("_load_mode")==SILVER_PARAMS["load_mode"])
    return meta,df

SILVER_META,SILVER_INPUT_DF=load_silver_input()
print(SILVER_INPUT_DF.count())

# COMMAND ----------



# COMMAND ----------

# Cell 3: Enforce approved business datatypes using schema metadata.
def enforce_silver_schema():
    from pyspark.sql.functions import expr
    df=SILVER_INPUT_DF
    for r in spark.table("enterprise_cdc_catalog.config.schema_metadata").filter(f"source_entity='{SILVER_PARAMS['source_entity']}' AND active_flag=true").collect():
        if r["column_name"] in df.columns:
            df=df.withColumn(r["column_name"],expr(f"try_cast(`{r['column_name']}` AS {r['expected_data_type']})"))
    return df

SILVER_TYPED_DF=enforce_silver_schema()
SILVER_TYPED_DF.printSchema()

# COMMAND ----------

# Cell 4: Apply critical metadata-driven DQ rules and persist rejected records.
def validate_silver_data():
    from pyspark.sql.functions import col,lit,expr,to_json,struct,current_timestamp
    mappings=spark.sql(f"""SELECT s.column_name,s.dq_rule,d.rule_id,d.rule_expression,d.error_code,d.error_message,d.severity FROM enterprise_cdc_catalog.config.schema_metadata s JOIN enterprise_cdc_catalog.config.dq_rule_metadata d ON s.dq_rule=d.rule_name WHERE s.source_entity='{SILVER_PARAMS['source_entity']}' AND s.active_flag=true AND d.active_flag=true""").collect()
    valid=SILVER_TYPED_DF
    reject_frames=[]
    for r in mappings:
        if r["severity"].upper()!="CRITICAL" or r["column_name"] not in valid.columns: continue
        condition=r["rule_expression"].replace("{column}",f"`{r['column_name']}`")
        bad=valid.filter(~expr(condition))
        if bad.count():
            q=(bad.withColumn("run_id",col("_run_id")).withColumn("source_system",lit(SILVER_META["source_system"])).withColumn("source_entity",lit(SILVER_PARAMS["source_entity"])).withColumn("business_key_value",col(SILVER_META["business_key"]).cast("string")).withColumn("rule_id",lit(r["rule_id"])).withColumn("rule_name",lit(r["dq_rule"])).withColumn("error_code",lit(r["error_code"])).withColumn("error_message",lit(r["error_message"])).withColumn("severity",lit(r["severity"])).withColumn("failed_column",lit(r["column_name"])).withColumn("failed_value",col(r["column_name"]).cast("string")).withColumn("source_file_name",col("_source_file_name")).withColumn("source_file_path",col("_source_file_path")).withColumn("raw_record",to_json(struct(*[col(c) for c in SILVER_TYPED_DF.columns]))).withColumn("rejected_timestamp",current_timestamp()).withColumn("created_timestamp",current_timestamp()).select("run_id","source_system","source_entity","business_key_value","rule_id","rule_name","error_code","error_message","severity","failed_column","failed_value","source_file_name","source_file_path","raw_record","rejected_timestamp","created_timestamp"))
            reject_frames.append(q)
        valid=valid.filter(expr(condition))
    if reject_frames:
        rejected=reject_frames[0]
        for q in reject_frames[1:]: rejected=rejected.unionByName(q)
        rejected.write.mode("append").saveAsTable("enterprise_cdc_catalog.quarantine.rejected_records")
        return valid,rejected.count()
    return valid,0

SILVER_VALID_DF,SILVER_REJECT_COUNT=validate_silver_data()
print("Valid:",SILVER_VALID_DF.count(),"Rejected:",SILVER_REJECT_COUNT)

# COMMAND ----------

# Normalize CDC technical columns before SCD1/SCD2 processing.
def normalize_cdc_columns(df):
    from pyspark.sql.functions import col, to_timestamp

    return (
        df
        .withColumn("operation", col("operation").cast("string"))
        .withColumn("source_lsn", col("source_lsn").cast("bigint"))
        .withColumn("commit_ts", to_timestamp(col("commit_ts")))
    )

# COMMAND ----------

# Standardize CDC datatypes before Delta MERGE.
if SILVER_PARAMS["load_mode"] == "CDC":
    SILVER_VALID_DF = normalize_cdc_columns(SILVER_VALID_DF)

# COMMAND ----------

# Cell 5: Apply metadata-selected SCD1 or SCD2 CDC merge logic.
def apply_silver_merge():
    from delta.tables import DeltaTable
    from pyspark.sql.functions import col,lit,row_number,concat_ws,sha2,to_timestamp
    from pyspark.sql.window import Window
    entity=SILVER_PARAMS["source_entity"]
    key=SILVER_META["business_key"]
    scd=int(SILVER_META["scd_type"])
    df=SILVER_VALID_DF
    if SILVER_PARAMS["load_mode"]=="SNAPSHOT":
        df=df.withColumn("operation",lit("I")).withColumn("source_lsn",lit(0).cast("long")).withColumn("commit_ts",col("_ingestion_timestamp"))
    w=Window.partitionBy(key).orderBy(col("source_lsn").cast("long").desc())
    latest=df.withColumn("_rn",row_number().over(w)).filter(col("_rn")==1).drop("_rn")
    if scd==1:
        cols=[c for c in latest.columns if c!="operation"]
        if not spark.catalog.tableExists(SILVER_META["silver_table"]):
            latest.filter(col("operation")!="D").drop("operation").write.format("delta").mode("overwrite").option("path",SILVER_META["silver_path"]).saveAsTable(SILVER_META["silver_table"])
        else:
            target=DeltaTable.forName(spark,SILVER_META["silver_table"]); sets={c:f"src.`{c}`" for c in cols}
            (target.alias("tgt").merge(latest.alias("src"),f"tgt.`{key}`=src.`{key}`").whenMatchedDelete(condition="src.operation='D'").whenMatchedUpdate(condition="src.operation='U'",set=sets).whenNotMatchedInsert(condition="src.operation='I'",values=sets).execute())
    elif scd==2:
        compare=[r["column_name"] for r in spark.table("enterprise_cdc_catalog.config.schema_metadata").filter(f"source_entity='{entity}' AND active_flag=true").collect()]
        latest=latest.withColumn("record_hash",sha2(concat_ws("||",*[col(c).cast("string") for c in compare]),256)).withColumn("_effective_ts",to_timestamp(col("commit_ts")))
        if not spark.catalog.tableExists(SILVER_META["silver_table"]):
            initial=latest.filter(col("operation")!="D").withColumn("effective_from",col("_effective_ts")).withColumn("effective_to",lit("9999-12-31 23:59:59").cast("timestamp")).withColumn("is_current",lit(True)).drop("operation","_effective_ts")
            initial.write.format("delta").mode("overwrite").option("path",SILVER_META["silver_path"]).saveAsTable(SILVER_META["silver_table"])
        else:
            target=DeltaTable.forName(spark,SILVER_META["silver_table"])
            current=spark.table(SILVER_META["silver_table"]).filter(col("is_current")==True).select(key,col("record_hash").alias("_target_hash"))
            changed=latest.join(current,key,"left").filter((col("operation")=="D")|col("_target_hash").isNull()|(col("record_hash")!=col("_target_hash")))
            updates=changed.filter(col("_target_hash").isNotNull())
            if updates.count():
                (target.alias("t").merge(updates.alias("s"),f"t.`{key}`=s.`{key}` AND t.is_current=true").whenMatchedUpdate(set={"is_current":"false","effective_to":"s._effective_ts"}).execute())
            inserts=changed.filter(col("operation")!="D").withColumn("effective_from",col("_effective_ts")).withColumn("effective_to",lit("9999-12-31 23:59:59").cast("timestamp")).withColumn("is_current",lit(True)).drop("operation","_effective_ts","_target_hash")
            if inserts.count(): inserts.write.mode("append").saveAsTable(SILVER_META["silver_table"])
    else: raise ValueError(f"Unsupported SCD type: {scd}")
    return SILVER_META["silver_table"]

print(apply_silver_merge())

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN enterprise_cdc_catalog.silver;

# COMMAND ----------

