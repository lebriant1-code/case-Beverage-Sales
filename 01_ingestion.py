# Databricks notebook source
# MAGIC %md
# MAGIC Bronze Ingestion - Dynamic CSV Loader

# COMMAND ----------

# ============================================
# Bronze Ingestion - Dynamic CSV Loader
# ============================================

import re
from pyspark.sql.functions import col

# -----------------------------
# Configuration
# -----------------------------
CATALOG = "ws_beverage_sales"      # Change if necessary
SCHEMA = "bronze"
VOLUME = "raw_files"

BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

FILES = [
    {
        "file_name": "abi_bus_case1_beverage_sales_20210726.csv",
        "table_name": "beverage_sales"
    },
    {
        "file_name": "abi_bus_case1_beverage_channel_group_20210726.csv",
        "table_name": "channel_features"
    }
]


# COMMAND ----------

# MAGIC %md
# MAGIC Normalize column names

# COMMAND ----------

# -----------------------------
# Normalize column names
# -----------------------------
def normalize_column_name(col_name):

    # Remove the BOM (Byte Order Mark) if present in the first column name
    col_name = col_name.replace("\ufeff", "")

    # Remove leading and trailing whitespace
    col_name = col_name.strip()

    # Replace special symbols with meaningful text
    replacements = {
        "$": "sales",
        "%": "pct",
        "#": "num",
        "&": "and"
    }

    # Apply all replacements
    for old, new in replacements.items():
        col_name = col_name.replace(old, new)

    # Convert the column name to lowercase
    col_name = col_name.lower()

    # Replace any non-alphanumeric character with an underscore
    col_name = re.sub(r"[^a-zA-Z0-9]", "_", col_name)

    # Replace multiple consecutive underscores with a single underscore
    col_name = re.sub(r"_+", "_", col_name)

    # Remove leading and trailing underscores
    return col_name.strip("_")

def normalize_columns(df):
    return df.toDF(*[normalize_column_name(c) for c in df.columns])


# COMMAND ----------

# MAGIC %md
# MAGIC Validation

# COMMAND ----------

# -----------------------------
# Validation
# -----------------------------
def validate_dataframe(df):

    total_rows = df.count()
    total_columns = len(df.columns)

    print("=" * 60)
    print(f"Rows    : {total_rows:,}")
    print(f"Columns : {total_columns}")
    print("=" * 60)

    for c in df.columns:
        nulls = df.filter(col(c).isNull()).count()
        print(f"{c:<35} Nulls: {nulls}")

    print("=" * 60)


# COMMAND ----------

# MAGIC %md
# MAGIC Ingestion

# COMMAND ----------

# -----------------------------
# Ingestion
# -----------------------------
def ingest_file(file_name, table_name):

    file_path = f"{BASE_PATH}/{file_name}"

    print(f"\nReading: {file_name}")    
    if table_name == "beverage_sales":        
        df = (
            spark.read
                .option("header", "true")
                .option("delimiter", "\t")
                .option("encoding", "UTF-16")
                .option("inferSchema", "true")
                .csv(file_path)
        )

    if table_name == "channel_features":        
        df = (
            spark.read
                .option("header", "true")
                .option("delimiter", ",")
                .option("encoding", "UTF-8")
                .option("inferSchema", "true")
                .csv(file_path)
        )

    df = normalize_columns(df)
    print("Validando dataframe")
    validate_dataframe(df)
    print("Validado dataframe!")
    
    (
        df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(f"{CATALOG}.{SCHEMA}.{table_name}")
    )

    print(f"Table created: {CATALOG}.{SCHEMA}.{table_name}")

    display(df.limit(10))


# COMMAND ----------

# MAGIC %md
# MAGIC Process all files

# COMMAND ----------

# -----------------------------
# Process all files
# -----------------------------
for file in FILES:
    ingest_file(
        file["file_name"],
        file["table_name"]
    )

print("\nBronze ingestion completed successfully.")
