# Databricks notebook source
# MAGIC %md
# MAGIC Configuração

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window

CATALOG = "ws_beverage_sales"

SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

SOURCE_TABLE = "sales_enriched"

# Window used to generate surrogate keys
window_spec = Window.orderBy(lit(1))

# COMMAND ----------

# MAGIC %md
# MAGIC Ler Silver

# COMMAND ----------

df = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.{SOURCE_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC Dim Product

# COMMAND ----------

window_product = Window.orderBy("brand_nm")

df_dim_product = (
    df.select(
        "brand_nm"
    )
    .dropDuplicates()
    .withColumn(
        "product_key",
        row_number().over(window_product)
    )
    .select(
        "product_key",
        "brand_nm"
    )
)

(
    df_dim_product.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema","true")
        .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.dim_product")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Dim Region

# COMMAND ----------

df_dim_region = (
    df.select("btlr_org_lvl_c_desc")
    .dropDuplicates()
    .withColumn("region_key", row_number().over(window_spec))
    .select(
        "region_key",
        "btlr_org_lvl_c_desc"
    )
)

(
    df_dim_region.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema","true")
        .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.dim_region")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Dim Channel

# COMMAND ----------

df_dim_channel = (
    df.select(
        "chnl_group",
        "trade_chnl_desc",
        "trade_group_desc",
        "trade_type_desc"
    )
    .dropDuplicates()
    .withColumn("channel_key", row_number().over(window_spec))
    .select(
        "channel_key",
        "chnl_group",
        "trade_chnl_desc",
        "trade_group_desc",
        "trade_type_desc"
    )
)

(
    df_dim_channel.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema","true")
        .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.dim_channel")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Dim Date

# COMMAND ----------

df_dim_date = (
    df.select(
        "date",
        "year",
        "month",
        "period"
    )
    .dropDuplicates()
    .withColumn("date_key", row_number().over(window_spec))
    .select(
        "date_key",
        "date",
        "year",
        "month",
        "period"
    )
)

(
    df_dim_date.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema","true")
        .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.dim_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Fact Sales

# COMMAND ----------

f = df.alias("f")
p = df_dim_product.alias("p")
r = df_dim_region.alias("r")
c = df_dim_channel.alias("c")
d = df_dim_date.alias("d")

df_fact_sales = (
    f

    .join(
        p,
        f.brand_nm == p.brand_nm,
        "inner"
    )

    .join(
        r,
        f.btlr_org_lvl_c_desc == r.btlr_org_lvl_c_desc,
        "inner"
    )

    .join(
        c,
        (f.chnl_group == c.chnl_group) &
        (f.trade_chnl_desc == c.trade_chnl_desc),
        "inner"
    )

    .join(
        d,
        f.date == d.date,
        "inner"
    )

    .select(

        d.date_key,

        p.product_key,

        r.region_key,

        c.channel_key,

        f.year,

        f.month,

        f.pkg_cat,
        f.pkg_cat_desc,
        f.tsr_pckg_nm,

        f.sales_volume,

        f.ingestion_timestamp,

        f.source_system

    )
)
(
    df_fact_sales.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("year")
        .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.fact_sales")
) 

# COMMAND ----------

# MAGIC %md
# MAGIC OPTIMIZE

# COMMAND ----------

# OPTIMIZE ws_beverage_sales.gold.fact_sales;
spark.sql("""
OPTIMIZE ws_beverage_sales.gold.fact_sales
""")

# COMMAND ----------

# MAGIC %md
# MAGIC Summary Table

# COMMAND ----------

df_summary = (
    df.groupBy(
        "year",
        "month",
        "brand_nm",
        "btlr_org_lvl_c_desc"
    )
    .agg(
        sum("sales_volume").alias("total_sales")
    )
)

(
    df_summary.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema","true")
        .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.sales_summary")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validation

# COMMAND ----------

for table in [
    "dim_product",
    "dim_region",
    "dim_channel",
    "dim_date",
    "fact_sales",
    "sales_summary"
]:

    df_table = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.{table}")

    print("=" * 60)
    print(f"Table : {table}")
    print(f"Rows  : {df_table.count():,}")

    display(df_table.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Validation and tests

# COMMAND ----------

# display(df_fact_sales.limit(5))

# df_dim_channel.groupBy(
#     "chnl_group",
#     "trade_chnl_desc"
# ).count().filter("count > 1").show()

# df_dim_product.groupBy(
#     "ce_brand_flvr"
# ).count().filter("count > 1").show()

#encontrando motivo duplicidade
# df.select(
#     "ce_brand_flvr",
#     "brand_nm",
#     "pkg_cat",
#     "pkg_cat_desc",
#     "tsr_pckg_nm"
# ).filter(col("ce_brand_flvr")==3440).show(50,False)