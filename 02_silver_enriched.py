# Databricks notebook source
# MAGIC %md
# MAGIC Silver Layer
# MAGIC Reads Delta tables from Bronze, applies
# MAGIC business transformations and creates an
# MAGIC enriched dataset.
# MAGIC Configuration

# COMMAND ----------

# ============================================
# Silver Layer
#
# Reads Delta tables from Bronze, applies
# business transformations and creates an
# enriched dataset.
# ============================================

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.functions import to_date, col

# --------------------------------------------
# Configuration
# --------------------------------------------
CATALOG = "ws_beverage_sales"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"

SALES_TABLE = "beverage_sales"
CHANNEL_TABLE = "channel_features"

TARGET_TABLE = "sales_enriched"


# COMMAND ----------

# MAGIC %md
# MAGIC Read Bronze tables

# COMMAND ----------

# --------------------------------------------
# Read Bronze tables
# --------------------------------------------
df_sales = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.{SALES_TABLE}")

df_channel = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.{CHANNEL_TABLE}")


# COMMAND ----------

# MAGIC %md
# MAGIC Data Cleansing

# COMMAND ----------

# --------------------------------------------
# Data Cleansing
# --------------------------------------------

# Remove duplicated records
df_sales = df_sales.dropDuplicates()

# Remove duplicated lookup values
df_channel = df_channel.dropDuplicates()

# Remove records without mandatory fields
df_sales = df_sales.filter(col("brand_nm").isNotNull())

# Convert numeric columns
df_sales = df_sales.withColumn(
    "sales_volume",
    regexp_replace(col("sales_volume"), ",", ".").cast("double")
)

# Convert date
# df_sales = df_sales.withColumn(
#     "date",
#     to_date(col("date"), "yyyy-MM-dd")
# )

df_sales = df_sales.withColumn(
    "date",
    to_date(col("date"), "M/d/yyyy")
)


# COMMAND ----------

# MAGIC %md
# MAGIC Business Join

# COMMAND ----------

# --------------------------------------------
# Business Join
# --------------------------------------------
df_silver = (
    df_sales.alias("s")
    .join(
        df_channel.alias("c"),
        col("s.trade_chnl_desc") == col("c.trade_chnl_desc"),
        "left"
    ).drop(col("c.trade_chnl_desc")) 
)

df_silver = (
    df_silver
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_system", lit("Beverage Sales"))
)


# COMMAND ----------

# MAGIC %md
# MAGIC Validation

# COMMAND ----------

# --------------------------------------------
# Validation
# --------------------------------------------
print("=" * 60)
print(f"Rows: {df_silver.count():,}")
print(f"Columns: {len(df_silver.columns)}")
print("=" * 60)

display(df_silver.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Write Silver Delta Table

# COMMAND ----------

# --------------------------------------------
# Write Silver Delta Table
# --------------------------------------------
(
    df_silver.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{CATALOG}.{SILVER_SCHEMA}.{TARGET_TABLE}")
)

print(f"Silver table created: {CATALOG}.{SILVER_SCHEMA}.{TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC Validation and tests

# COMMAND ----------

# df_silver.printSchema()