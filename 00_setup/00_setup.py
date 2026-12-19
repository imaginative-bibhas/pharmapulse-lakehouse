# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # PharmaPulse – 00 Setup
# MAGIC Creates the Unity Catalog objects for the exercise:
# MAGIC
# MAGIC | Object | Purpose |
# MAGIC |---|---|
# MAGIC | catalog `pharmapulse` | one catalog for the whole data product (falls back to `workspace` if catalog creation is not allowed) |
# MAGIC | schema `landing` + volume `raw` | where the synthetic "source system" drops files |
# MAGIC | schemas `bronze`, `silver`, `gold` | medallion layers |
# MAGIC | schema `ops` | data-quality results, audit, job metadata |

# COMMAND ----------

dbutils.widgets.text("catalog", "pharmapulse")
CATALOG = dbutils.widgets.get("catalog").strip()

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG} COMMENT 'PharmaPulse biopharma lakehouse exercise'")
    print(f"Catalog '{CATALOG}' is ready.")
except Exception as e:
    print(f"Could not create catalog '{CATALOG}': {str(e)[:200]}")
    print("Falling back to the built-in 'workspace' catalog.")
    CATALOG = "workspace"

layers = {
    "landing": "Raw files from source systems (volume)",
    "bronze": "Raw, append-only ingested data with audit columns",
    "silver": "Cleaned, conformed, CDC-applied data",
    "gold": "Business-level star schema and aggregates",
    "ops": "Data quality, audit and operational tables",
}
for schema, comment in layers.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.landing.raw COMMENT 'Landing zone for synthetic source files'")

print(f"\nUse catalog = '{CATALOG}' in the generator notebook.")
print(f"Landing path: /Volumes/{CATALOG}/landing/raw")

# COMMAND ----------

display('result')
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))
