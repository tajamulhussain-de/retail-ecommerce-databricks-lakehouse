# Databricks notebook source
# DBTITLE 1,02_bronze_ingestion.py
# Databricks notebook source
# MAGIC %md
# MAGIC # Retail & E-Commerce Lakehouse
# MAGIC ## 02 - Bronze Ingestion
# MAGIC
# MAGIC Ingest raw retail datasets into Bronze Delta tables
# MAGIC with standard ingestion metadata.

# COMMAND ----------

# Import Libraries

from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql import types as T

# COMMAND ----------

# Project Configuration

CATALOG_NAME = "retail_lakehouse"
BRONZE_SCHEMA = "bronze"
RAW_VOLUME = "raw_data"

RAW_DATA_PATH = (
    f"/Volumes/{CATALOG_NAME}/"
    f"{BRONZE_SCHEMA}/{RAW_VOLUME}/"
)

SOURCE_SYSTEM = "ECOMMERCE"
BATCH_ID = str(uuid4())

print(f"Batch ID: {BATCH_ID}")
print(f"Source System: {SOURCE_SYSTEM}")

# COMMAND ----------

# Define Source Schemas
# IMPORTANT: StructField order must match the physical CSV header order.

schemas = {

    # CSV Header:
    # city,country,customer_id,email,first_name,last_name,registration_date

    "customers": T.StructType([
        T.StructField("city", T.StringType()),
        T.StructField("country", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("email", T.StringType()),
        T.StructField("first_name", T.StringType()),
        T.StructField("last_name", T.StringType()),
        T.StructField("registration_date", T.StringType())
    ]),

    # CSV Header:
    # brand,category,product_id,product_name,unit_price

    "products": T.StructType([
        T.StructField("brand", T.StringType()),
        T.StructField("category", T.StringType()),
        T.StructField("product_id", T.StringType()),
        T.StructField("product_name", T.StringType()),
        T.StructField("unit_price", T.StringType())
    ]),

    # CSV Header:
    # customer_id,order_date,order_id,order_status,total_amount

    "orders": T.StructType([
        T.StructField("customer_id", T.StringType()),
        T.StructField("order_date", T.StringType()),
        T.StructField("order_id", T.StringType()),
        T.StructField("order_status", T.StringType()),
        T.StructField("total_amount", T.StringType())
    ]),

    # CSV Header:
    # line_amount,order_id,order_item_id,product_id,quantity,unit_price

    "order_items": T.StructType([
        T.StructField("line_amount", T.StringType()),
        T.StructField("order_id", T.StringType()),
        T.StructField("order_item_id", T.StringType()),
        T.StructField("product_id", T.StringType()),
        T.StructField("quantity", T.StringType()),
        T.StructField("unit_price", T.StringType())
    ]),

    # CSV Header:
    # order_id,payment_amount,payment_date,payment_id,payment_method,payment_status

    "payments": T.StructType([
        T.StructField("order_id", T.StringType()),
        T.StructField("payment_amount", T.StringType()),
        T.StructField("payment_date", T.StringType()),
        T.StructField("payment_id", T.StringType()),
        T.StructField("payment_method", T.StringType()),
        T.StructField("payment_status", T.StringType())
    ]),

    # CSV Header:
    # delivery_date,delivery_id,delivery_status,order_id,shipping_provider

    "deliveries": T.StructType([
        T.StructField("delivery_date", T.StringType()),
        T.StructField("delivery_id", T.StringType()),
        T.StructField("delivery_status", T.StringType()),
        T.StructField("order_id", T.StringType()),
        T.StructField("shipping_provider", T.StringType())
    ])
}

# COMMAND ----------

# Bronze Ingestion Function

def ingest_to_bronze(dataset_name, schema):

    source_path = f"{RAW_DATA_PATH}{dataset_name}/"

    target_table = (
        f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{dataset_name}"
    )

    # Read Raw CSV Data

    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .schema(schema)
        .load(source_path)
    )

    # Add Bronze Metadata Columns

    df = (
        df
        .withColumn(
            "_source_file",
            F.col("_metadata.file_path")
        )
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_batch_id",
            F.lit(BATCH_ID)
        )
        .withColumn(
            "_source_system",
            F.lit(SOURCE_SYSTEM)
        )
    )

    # Write to Bronze Delta Table

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    record_count = df.count()

    print(
        f"Loaded {record_count} records "
        f"into {target_table}"
    )

    return {
        "dataset": dataset_name,
        "target_table": target_table,
        "record_count": record_count,
        "batch_id": BATCH_ID
    }

# COMMAND ----------

# Ingest All Datasets

ingestion_results = []

for dataset_name, schema in schemas.items():

    result = ingest_to_bronze(
        dataset_name,
        schema
    )

    ingestion_results.append(result)

# COMMAND ----------

# Display Ingestion Summary

summary_df = spark.createDataFrame(ingestion_results)

display(summary_df)

# COMMAND ----------

# Display Sample Bronze Products

display(
    spark.table(
        f"{CATALOG_NAME}.{BRONZE_SCHEMA}.products"
    ).limit(10)
)

# COMMAND ----------

# Display Sample Bronze Customers

display(
    spark.table(
        f"{CATALOG_NAME}.{BRONZE_SCHEMA}.customers"
    ).limit(10)
)

# COMMAND ----------

# Display Bronze Tables

spark.sql(
    f"SHOW TABLES IN {CATALOG_NAME}.{BRONZE_SCHEMA}"
).show(truncate=False)

# COMMAND ----------

print("Retail & E-Commerce Bronze ingestion completed successfully.")
