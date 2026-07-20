# case-Beverage-Sales
Case Beverage Sales

# Beverage Sales Analytics Platform - MVP

## Overview

This project implements an MVP of a Beverage Sales Analytics Platform using Azure Databricks and the Medallion Architecture (Bronze, Silver and Gold).

The solution ingests raw CSV files, applies data cleansing and business transformations, and delivers a dimensional model optimized for analytics.

---

# Architecture

```
CSV Files
     │
     ▼
Bronze
(Raw Data)
     │
     ▼
Silver
(Enriched Data)
     │
     ▼
Gold
(Dimensional Model)
     │
     ▼
Analytics / SQL Queries
```

---

# Technology Stack

- Azure Databricks Community Edition
- Apache Spark
- PySpark
- Delta Lake
- SQL
- Unity Catalog

---

# Project Structure

```
ws_beverage_sales/

├── bronze
│   ├── beverage_sales
│   └── channel_features
│
├── silver│   
│   └── sales_enriched
│
├── gold
│   ├── dim_product
│   ├── dim_region
│   ├── dim_channel
│   ├── dim_date
│   ├── fact_sales
│   └── sales_summary
│
└── volumes
    └── case1
        ├── abi_bus_case1_beverage_sales.csv
        └── abi_bus_case1_beverage_channel_group.csv
```

---

# Notebooks

### 01_Bronze

Responsible for:

- Read CSV files from Volume
- Validate source files
- Normalize column names
- Data type inspection
- Save raw data as Delta tables

Output:

- bronze.beverage_sales
- bronze.channel_features

---

### 02_Silver

Responsible for:

- Read Bronze tables
- Data cleansing
- Remove duplicates
- Convert data types
- Business transformations
- Merge transactional sales with channel features
- Audit columns

Output:

- silver.sales_clean
- silver.sales_enriched

---

### 03_Gold

Responsible for:

- Create dimensional model
- Generate surrogate keys
- Build Star Schema
- Create fact and dimensions
- Create summary table for reporting

Output:

- dim_product
- dim_region
- dim_channel
- dim_date
- fact_sales
- sales_summary

---

# Data Model

## Dimensions

### dim_product

Contains product (Brand) information.

### dim_region

Contains sales regions.

### dim_channel

Contains sales channel information.

### dim_date

Contains calendar attributes.

---

## Fact

### fact_sales

Stores transactional sales linked to all dimensions.

Measures:

- sales_volume

---

# Data Pipeline

1. Load raw CSV files
2. Store raw data in Bronze
3. Clean and enrich data in Silver
4. Create Star Schema in Gold
5. Execute analytical queries

---

# Business Questions

The solution answers the following business requirements:

- Top 3 Trade Groups by Region based on Sales Volume
- Sales Volume by Brand and Month
- Lowest Brand by Region based on Sales Volume

---

# Design Decisions

- Medallion Architecture
- Delta Lake storage format
- Star Schema dimensional modeling
- Surrogate Keys for dimensions
- Partitioned Fact table by Year
- Audit columns (ingestion_timestamp, source_system)

---

# Future Improvements

- Incremental ingestion using Auto Loader
- Delta Live Tables
- Change Data Capture (CDC)
- Slowly Changing Dimensions (SCD Type 2)
- Unity Catalog Governance
- Data Quality Framework
- Monitoring and Alerting
- CI/CD with Azure DevOps
- Power BI Semantic Model
- Performance optimization using OPTIMIZE and ZORDER

---

# Author

Leandro Chagas

Data Engineer
