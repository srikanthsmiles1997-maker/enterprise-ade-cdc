# Databricks notebook source
# Cell 1: Safely cast business columns using schema metadata.
def apply_schema_contract(df, source_entity):
    from pyspark.sql.functions import expr
    rows = spark.table("enterprise_cdc_catalog.config.schema_metadata").filter(f"source_entity='{source_entity}' AND active_flag=true").collect()
    result = df
    for row in rows:
        if row["column_name"] in result.columns:
            result = result.withColumn(row["column_name"], expr(f"try_cast(`{row['column_name']}` AS {row['expected_data_type']})"))
    return result

# COMMAND ----------

# Cell 2: Split critical DQ failures from trusted rows using metadata expressions.
def split_dq_records(df, source_entity):
    from pyspark.sql.functions import expr
    mappings = spark.sql(f"""
        SELECT s.column_name, s.dq_rule, d.rule_id, d.rule_expression, d.error_code, d.error_message, d.severity
        FROM enterprise_cdc_catalog.config.schema_metadata s
        JOIN enterprise_cdc_catalog.config.dq_rule_metadata d ON s.dq_rule=d.rule_name
        WHERE s.source_entity='{source_entity}' AND s.active_flag=true AND d.active_flag=true
    """).collect()
    valid = df
    failures = []
    for r in mappings:
        if r["column_name"] not in valid.columns or r["severity"].upper() != "CRITICAL":
            continue
        condition = r["rule_expression"].replace("{column}", f"`{r['column_name']}`")
        bad = valid.filter(~expr(condition))
        if bad.count():
            failures.append((bad, r.asDict()))
        valid = valid.filter(expr(condition))
    return valid, failures
