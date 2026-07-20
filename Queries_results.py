# Databricks notebook source
# ==========================================================
# Beverage Sales Analytics - Business Queries
# ==========================================================
# Project : Beverage Sales Analytics MVP
# Layer   : Gold
# Purpose : Answer business questions using the dimensional model
# ==========================================================

from pyspark.sql.functions import *
from pyspark.sql.window import Window

# ==========================================================
# Configuration
# ==========================================================

CATALOG = "ws_beverage_sales"
GOLD_SCHEMA = "gold"

# ==========================================================
# Load Gold Tables
# ==========================================================

fact_sales = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.fact_sales")
dim_product = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.dim_product")
dim_region = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.dim_region")
dim_channel = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.dim_channel")
dim_date = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.dim_date")

# ==========================================================
# Business Question 4.1
# Top 3 Trade Groups by Region (Sales Volume)
# ==========================================================

df_top3_trade_group = (
    fact_sales.alias("f")
    .join(dim_region.alias("r"), "region_key")
    .join(dim_channel.alias("c"), "channel_key")
    .groupBy(
        "r.btlr_org_lvl_c_desc",
        "c.trade_group_desc"
    )
    .agg(
        sum("sales_volume").alias("total_sales")
    )
)

window = (
    Window
    .partitionBy("btlr_org_lvl_c_desc")
    .orderBy(desc("total_sales"))
)

df_top3_trade_group = (
    df_top3_trade_group
    .withColumn(
        "ranking",
        row_number().over(window)
    )
    .filter(col("ranking") <= 3)
)

print("=" * 80)
print("Business Question 4.1")
print("Top 3 Trade Groups by Region")
print("=" * 80)

display(
    df_top3_trade_group
    .withColumn(
        "Sales Volume ($)",
        format_number(col("total_sales"), 2)
    )
    .drop("total_sales")
    .withColumnRenamed("btlr_org_lvl_c_desc", "Region")
    .withColumnRenamed("trade_group_desc", "Trade Group")
    .withColumnRenamed("ranking", "Rank")
    .orderBy("Region", "Rank")
)

# ==========================================================
# Business Question 4.2
# Sales Volume by Brand and Month
# ==========================================================

df_sales_by_brand_month = (
    fact_sales.alias("f")
    .join(dim_product.alias("p"), "product_key")
    .join(dim_date.alias("d"), "date_key")
    .groupBy(
        "d.year",
        "d.month",
        "p.brand_nm"
    )
    .agg(
        sum("sales_volume").alias("total_sales")
    )
)

print("=" * 80)
print("Business Question 4.2")
print("Sales Volume by Brand and Month")
print("=" * 80)

display(
    df_sales_by_brand_month
    .withColumn(
        "Sales Volume ($)",
        format_number(col("total_sales"), 2)
    )
    .drop("total_sales")
    .withColumnRenamed("year", "Year")
    .withColumnRenamed("month", "Month")
    .withColumnRenamed("brand_nm", "Brand")
    .orderBy("Year", "Month", "Brand")
)

# ==========================================================
# Business Question 4.3
# Lowest Brand by Region (Sales Volume)
# ==========================================================

df_lowest_brand = (
    fact_sales.alias("f")
    .join(dim_product.alias("p"), "product_key")
    .join(dim_region.alias("r"), "region_key")
    .groupBy(
        "r.btlr_org_lvl_c_desc",
        "p.brand_nm"
    )
    .agg(
        sum("sales_volume").alias("total_sales")
    )
)

window = (
    Window
    .partitionBy("btlr_org_lvl_c_desc")
    .orderBy(asc("total_sales"))
)

df_lowest_brand = (
    df_lowest_brand
    .withColumn(
        "ranking",
        row_number().over(window)
    )
    .filter(col("ranking") == 1)
)

print("=" * 80)
print("Business Question 4.3")
print("Lowest Brand by Region")
print("=" * 80)

display(
    df_lowest_brand
    .withColumn(
        "Sales Volume ($)",
        format_number(col("total_sales"), 2)
    )
    .drop("total_sales")
    .drop("ranking")
    .withColumnRenamed("btlr_org_lvl_c_desc", "Region")
    .withColumnRenamed("brand_nm", "Brand")
    .orderBy("Region")
)

# ==========================================================
# End of Notebook
# ==========================================================

print("=" * 80)
print("Business Queries Executed Successfully")
print("=" * 80)