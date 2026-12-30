# 🛒 Retail & E-Commerce Databricks Lakehouse

## End-to-End Retail Data Engineering Platform

An end-to-end retail and e-commerce data engineering platform built using Azure Databricks, PySpark, Delta Lake, Unity Catalog, and Medallion Architecture.

<p align="left">
  <img src="https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?style=for-the-badge&logo=databricks&logoColor=white"/>
  <img src="https://img.shields.io/badge/Python-3.x-3776AB?style=for-the-badge&logo=python&logoColor=white"/>
  <img src="https://img.shields.io/badge/PySpark-Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white"/>
  <img src="https://img.shields.io/badge/Delta%20Lake-Storage-003366?style=for-the-badge"/>
  <img src="https://img.shields.io/badge/Unity%20Catalog-Governance-FF3621?style=for-the-badge"/>
  <img src="https://img.shields.io/badge/Architecture-Medallion-blue?style=for-the-badge"/>
</p>

⸻

## 📑 Table of Contents

1. Project Overview
2. Architecture
3. Technology Stack
4. Source Datasets
5. Project Implementation
6. Bronze Layer
7. Silver Layer
8. Gold Layer
9. Dimensional Modeling
10. Notebook Execution
11. Project Results
12. Business Use Cases
13. Documentation
14. Repository Structure
15. Setup and Execution
16. Current Limitations
17. Future Enhancements
18. Project Information

⸻

## 🎯 Project Overview

This project demonstrates an end-to-end Retail & E-Commerce Lakehouse built using Azure Databricks, PySpark, Delta Lake, and Unity Catalog.

It implements a complete data engineering pipeline that ingests multiple retail datasets, applies data cleansing and transformation rules, creates business-level aggregations, and builds analytical data models.

The solution follows the Medallion Architecture:

<p align="center">
  <b>Bronze → Silver → Gold</b>
</p>

The platform processes six synthetic retail datasets covering:

* Customers
* Products
* Orders
* Order Items
* Payments
* Deliveries

The objective is to demonstrate how raw e-commerce data can be transformed into structured, reliable, and analytics-ready datasets.

Key Capabilities

* Multi-dataset CSV ingestion.
* Distributed data processing using PySpark.
* Medallion Architecture implementation.
* Delta Lake storage and transformations.
* Unity Catalog-based data governance.
* Batch ID and ingestion metadata tracking.
* Data cleansing and standardization.
* Duplicate record handling.
* Business-level data aggregations.
* Kimball-style dimensional modeling.
* Customer purchase and product sales analysis.
* Monthly revenue and delivery performance reporting.

⸻

## 🏗️ Architecture

The platform uses a layered architecture to separate raw data ingestion, data cleansing, and business-ready analytical datasets.

<p align="center">
  <img src="images/retail_ecommerce_lakehouse_architecture.png"
       alt="Retail and E-Commerce Databricks Lakehouse Architecture"
       width="100%">
</p>

## 🏗️ Retail Lakehouse Architecture

```mermaid
flowchart LR

    A["Retail Source Data<br/>Customers | Products | Orders<br/>Order Items | Payments | Deliveries"]

    B["Raw CSV Datasets"]

    C["Bronze Layer<br/>Raw Delta Tables"]

    D["Silver Layer<br/>Cleansed Delta Tables"]

    E["Gold Layer<br/>Business Aggregations"]

    F["Gold Layer<br/>Kimball Star Schema"]

    G["Business Analytics<br/>& Reporting"]

    H["Unity Catalog<br/>Data Governance"]

    A --> B --> C --> D

    D --> E --> G
    D --> F --> G

    H -.-> C
    H -.-> D
    H -.-> E
    H -.-> F

    classDef source fill:#eaf2f8,stroke:#2874a6,color:#154360
    classDef bronze fill:#fdebd0,stroke:#ca6f1e,color:#784212
    classDef silver fill:#e5e7e9,stroke:#717d7e,color:#273746
    classDef gold fill:#fcf3cf,stroke:#b7950b,color:#7d6608
    classDef analytics fill:#e8f8f5,stroke:#148f77,color:#0e6251
    classDef platform fill:#ebdef0,stroke:#884ea0,color:#512e5f

    class A,B source
    class C bronze
    class D silver
    class E,F gold
    class G analytics
    class H platform
```

## 🏗️ Medallion Architecture

**Bronze Layer**
- **Responsibility:** Raw data ingestion and ingestion metadata.
- **Storage:** Delta Tables.

**Silver Layer**
- **Responsibility:** Data cleansing, standardization, and transformations.
- **Storage:** Delta Tables.

**Gold Layer**
- **Responsibility:** Business aggregations and dimensional models.
- **Storage:** Delta Tables.

⸻

## 🛠️ Technology Stack

- **Cloud Data Platform:** Databricks Free Edition
- **Programming Language:** Python
- **Distributed Processing:** PySpark, Apache Spark
- **Query Language:** Spark SQL
- **Storage Format:** Delta Lake
- **Data Governance:** Unity Catalog
- **Architecture:** Medallion Architecture
- **Data Modeling:** Kimball Star Schema
- **Version Control:** Git, GitHub

⸻

## 📂 Source Datasets

The platform processes six synthetic retail datasets.

Dataset Summary

* Customers: 1,005 records
* Products: 500 records
* Orders: 10,000 records
* Order Items: 24,966 records
* Payments: 10,000 records
* Deliveries: 10,000 records

<p align="center">
  <b>6 Datasets | 46,471 Records | CSV Format</b>
</p>

The customer dataset contains 1,000 original records and five deliberately introduced duplicate records.

## Sample Data Quality Scenarios

The source datasets include deliberately introduced data-quality issues:

* Duplicate customer records.
* Missing customer email addresses.
* Missing product categories.
* Invalid product prices.
* Unknown order statuses.
* Missing payment methods.
* Missing delivery dates.

These scenarios demonstrate data cleansing and business-rule enforcement across the pipeline.

⸻

## ⚙️ Project Implementation

The project implements an end-to-end data pipeline across three Medallion layers.

🥉 Bronze Layer – Data Ingestion

Responsible for ingesting raw retail datasets into Bronze Delta tables.

Implementation Includes:

* Ingestion of six CSV datasets.
* Explicit source schema definitions.
* Raw data ingestion from Unity Catalog volumes.
* Delta table creation.
* Source file path tracking.
* Ingestion timestamp tracking.
* Batch ID tracking.
* Source system identification.
* Reusable ingestion function.

### Bronze Metadata Columns

<table>
  <tr>
    <td width="50%" valign="top">
      <h4>_source_file</h4>
      Original source file path.
    </td>
    <td width="50%" valign="top">
      <h4>_ingestion_timestamp</h4>
      Data ingestion timestamp.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h4>_batch_id</h4>
      Unique ingestion batch identifier.
    </td>
    <td width="50%" valign="top">
      <h4>_source_system</h4>
      Source system identifier.
    </td>
  </tr>
</table>

**Purpose:** These metadata columns provide source traceability, ingestion auditing, and batch-level tracking.

These metadata columns provide source traceability, ingestion auditing, and batch-level tracking.

⸻

## 🥈 Silver Layer – Data Cleansing

Transforms raw Bronze datasets into standardized and structured Silver tables.

Implementation Includes:

* Data type conversions.
* Duplicate record removal.
* Missing value handling.
* String standardization.
* Date standardization.
* Numeric data conversion.
* Invalid product price filtering.
* Order status standardization.
* Payment method standardization.
* Derived order item amount calculation.

Silver Layer Tables

Silver Table	Description
customers	Cleansed customer information
products	Standardized product catalog
orders	Cleansed customer orders
order_items	Standardized order line items
payments	Cleansed payment transactions
deliveries	Standardized delivery information

⸻

## 🥇 Gold Layer – Business Aggregations

Creates four business-ready aggregate tables for retail analytics.

## Gold Business Aggregations

- **customer_purchase_summary:** Customer spending and purchase behavior.
- **product_sales_summary:** Product-level sales and revenue analysis.
- **monthly_sales_summary:** Monthly sales and order trends.
- **delivery_performance:** Delivery performance by shipping provider and status.

## Business Aggregation Details

1. Customer Purchase Summary

* Total orders per customer.
* Total customer spending.
* Average order value.
* First and last order dates.

2. Product Sales Summary

* Total units sold.
* Total sales revenue.
* Number of orders.
* Average selling price.
* Product category and brand.

3. Monthly Sales Summary

* Monthly order count.
* Total revenue.
* Average order value.
* Completed orders.
* Cancelled orders.
* Returned orders.

4. Delivery Performance

* Total deliveries.
* Delivery status.
* Average delivery time.
* Minimum and maximum delivery time.
* Shipping provider performance.

⸻

## ⭐ Dimensional Modeling

Implements a Kimball-style Star Schema to support analytical reporting and business intelligence.

## Dimension Tables

* dim_customer: Customer attributes.
* dim_product: Product and category attributes.
* dim_date: Calendar and date attributes.
* dim_payment: Payment method attributes.

## Fact Tables

* fact_orders
    * Grain: One row per order.
    * Description: Order-level transactional information.
* fact_order_items
    * Grain: One row per order item.
    * Description: Product-level sales information.
* fact_payments
    * Grain: One row per payment.
    * Description: Payment transaction information.

## Dimensional Modeling Features

* Surrogate key generation.
* Business key preservation.
* Fact-to-dimension relationships.
* Defined fact table grain.
* Date dimension attributes.
* Delta Lake-based dimensional storage.

⸻

## 📓 Notebook Execution Sequence

The project is organized into six notebooks:

1. 00_environment_setup – Set up the catalog, schemas, and volume.
2. 01_generate_sample_data – Generate synthetic retail datasets.
3. 02_bronze_ingestion – Ingest source data into the Bronze layer.
4. 03_silver_cleansing – Cleanse and standardize Silver data.
5. 04_gold_aggregations – Build Gold business aggregations.
6. 05_gold_star_schema – Create the dimensional model.

Execution Notes:

* Run 00_environment_setup first to create the required Databricks environment.
* Run 01_generate_sample_data separately to generate the raw CSV datasets.
* Execute the remaining notebooks sequentially, from Bronze ingestion through Gold modeling.

⸻

## 📊 Project Results

## Bronze Layer

Successfully ingested six retail datasets into Bronze Delta tables.

## 📥 Bronze Layer Record Summary

- **Customers:** 1,005
- **Products:** 500
- **Orders:** 10,000
- **Order Items:** 24,966
- **Payments:** 10,000
- **Deliveries:** 10,000

**Total Records:** 46,471

## Silver Layer

The Silver layer applies deduplication, data standardization, type conversion, and business cleansing rules.

Expected Processing Results:

## 📊 Bronze to Silver Record Summary

- **Customers:** 1,005 → 1,000
- **Products:** 500 → 495
- **Orders:** 10,000 → 10,000
- **Order Items:** 24,966 → 24,966
- **Payments:** 10,000 → 10,000
- **Deliveries:** 10,000 → 10,000

**Total Records:** 46,471 → 46,461

The record differences reflect duplicate customer removal and filtering of products with invalid prices.

## Gold Layer

The Gold layer provides four business aggregation tables and a dimensional model.

Business Aggregation Tables

## 📊 Gold Aggregation Tables

- **customer_purchase_summary:** Customer-level purchase analytics.
- **product_sales_summary:** Product-level sales analytics.
- **monthly_sales_summary:** Monthly revenue and order trends.
- **delivery_performance:** Delivery performance analytics.

## 📐 Dimension Tables

- **dim_customer:** Stores customer information.
- **dim_product:** Stores product information.
- **dim_date:** Stores date-related attributes.
- **dim_payment:** Stores payment method information.

## ⭐ Fact Tables

- **fact_orders:** Stores order transaction details.
- **fact_order_items:** Stores individual order item transaction details.
- **fact_payments:** Stores payment transaction details.

⸻

## 📈 Business Use Cases

The platform supports common retail and e-commerce analytical requirements.

1. Customer Analytics

* Identify high-value customers.
* Understand customer purchasing behavior.

2. Sales Analytics

* Analyze revenue and order trends.
* Track sales performance.

3. Product Analytics

* Identify top-performing products.
* Analyze product sales and demand.

4. Revenue Analytics

* Understand monthly sales performance.
* Track revenue trends.

5. Payment Analytics

* Analyze payment methods and statuses.
* Understand payment transaction patterns.

6. Logistics Analytics

* Monitor delivery performance.
* Analyze shipping provider performance.

⸻

## 📚 Project Documentation

* architecture.md
    Platform architecture and processing layers.
* business_requirements.md
    Business objectives and requirements.
* data_dictionary.md
    Table definitions and column descriptions.

⸻
## 🗂️ Repository Structure

```text
retail-ecommerce-databricks-lakehouse/
│
├── README.md
├── architecture.md
│
├── images/
│   └── retail_ecommerce_lakehouse_architecture.png
│
├── data/
│   └── raw-data/
│
├── notebooks/
│   ├── common/
│   │   ├── config.py
│   │   ├── job_util.py
│   │   ├── data_schema.py
│   │   └── transformations.py
│   │
│   ├── 00_environment_setup.py
│   ├── 01_generate_sample_data.py
│   ├── 02_bronze_ingestion.py
│   ├── 03_silver_cleansing.py
│   ├── 04_gold_aggregations.py
│   └── 05_gold_star_schema.py
│
└── docs/
    ├── architecture.md
    ├── data_dictionary.md
    └── business_requirements.md
```

⸻

## 🚀 Setup and Execution

Prerequisites

* Databricks Free Edition workspace.
* GitHub account.
* Basic knowledge of Python, PySpark, and Spark SQL.

## Execution Steps

1. Clone the repository.
2. Import the notebooks into your Databricks workspace.
3. Execute 00_environment_setup.
4. Execute 01_generate_sample_data.
5. Execute 02_bronze_ingestion.
6. Execute 03_silver_cleansing.
7. Execute 04_gold_aggregations.
8. Execute 05_gold_star_schema.

## Unity Catalog Configuration

The project uses the following Unity Catalog catalog:

Catalog: retail_lakehouse

Schemas:

* bronze
* silver
* gold

Raw Dataset Volume:

retail_lakehouse.bronze.raw_data

⸻

## ⚠️ Current Limitations

* Uses synthetic retail datasets.
* Raw data ingestion uses CSV files.
* Bronze ingestion currently uses full-load overwrite processing.
* Incremental processing is not implemented.
* Auto Loader is not implemented.
* Rejected records are not persisted in a dedicated quarantine table.
* Workflow orchestration is not implemented.
* Dimensional surrogate keys are regenerated during full refreshes.
* SCD Type 2 historical tracking is not implemented.
* Payment and order amounts are generated independently rather than reconciled.

⸻

## 🔮 Future Enhancements

* Implement Auto Loader for scalable data ingestion.
* Introduce incremental processing using Delta Lake MERGE.
* Implement Databricks Workflows orchestration.
* Introduce persistent quarantine tables.
* Implement SCD Type 2 dimensions.
* Add automated data quality monitoring.
* Integrate Power BI for business reporting.
* Introduce automated deployment using CI/CD pipelines.
* Add notebook-level automated testing.

⸻

## 👨‍💻 Project Information

* Project: Retail & E-Commerce Databricks Lakehouse
* Domain: Retail & E-Commerce
* Architecture: Medallion Architecture (Bronze, Silver, Gold)
* Platform: Databricks Free Edition
* Language: Python / PySpark
* Storage: Delta Lake
* Governance: Unity Catalog
* Data Modeling: Kimball Star Schema
* Author: Tajamul Hussain

⸻

<p align="center">
  <b>Designed and developed by Tajamul Hussain</b>
  <br>
  Senior Data Engineer | Toronto, Canada
</p>
<p align="center">
  <i>This is a personal portfolio project developed using synthetic data for demonstrating data engineering architecture and implementation concepts.</i>
</p>
