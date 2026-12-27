# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # Retail & E-Commerce Lakehouse
# MAGIC ## 03 - Silver Cleansing
# MAGIC
# MAGIC Clean, standardize and transform Bronze datasets
# MAGIC into Silver Delta tables.

# COMMAND ----------

# Import Libraries

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# Project Configuration

CATALOG_NAME = "retail_lakehouse"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"

# COMMAND ----------

# Read Bronze Tables

customers_df = spark.table(
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.customers"
)

products_df = spark.table(
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.products"
)

orders_df = spark.table(
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.orders"
)

order_items_df = spark.table(
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.order_items"
)

payments_df = spark.table(
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.payments"
)

deliveries_df = spark.table(
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.deliveries"
)

# COMMAND ----------

# Clean Customers

customers_silver = (
    customers_df
    .dropDuplicates(["customer_id"])
    .withColumn(
        "first_name",
        F.initcap(F.trim(F.col("first_name")))
    )
    .withColumn(
        "last_name",
        F.initcap(F.trim(F.col("last_name")))
    )
    .withColumn(
        "email",
        F.coalesce(
            F.lower(F.trim(F.col("email"))),
            F.lit("unknown@email.com")
        )
    )
    .withColumn(
        "city",
        F.initcap(F.trim(F.col("city")))
    )
    .withColumn(
        "country",
        F.initcap(F.trim(F.col("country")))
    )
    .withColumn(
        "registration_date",
        F.to_date("registration_date", "yyyy-MM-dd")
    )
)

# COMMAND ----------

# Clean Products

products_silver = (
    products_df
    .dropDuplicates(["product_id"])
    .withColumn(
        "product_name",
        F.trim(F.col("product_name"))
    )
    .withColumn(
        "category",
        F.coalesce(
            F.initcap(F.trim(F.col("category"))),
            F.lit("Uncategorized")
        )
    )
    .withColumn(
        "unit_price",
        F.col("unit_price").cast("decimal(18,2)")
    )
    .withColumn(
        "brand",
        F.trim(F.col("brand"))
    )
    .filter(
        F.col("unit_price").isNotNull() &
        (F.col("unit_price") > 0)
    )
)

# COMMAND ----------

# Clean Orders

orders_silver = (
    orders_df
    .dropDuplicates(["order_id"])
    .withColumn(
        "order_date",
        F.to_date("order_date", "yyyy-MM-dd")
    )
    .withColumn(
        "order_status",
        F.initcap(F.trim(F.col("order_status")))
    )
    .withColumn(
        "order_status",
        F.when(
            ~F.col("order_status").isin(
                "Completed",
                "Pending",
                "Shipped",
                "Cancelled",
                "Returned"
            ),
            "Pending Review"
        ).otherwise(F.col("order_status"))
    )
    .withColumn(
        "total_amount",
        F.col("total_amount").cast("decimal(18,2)")
    )
)

# COMMAND ----------

# Clean Order Items

order_items_silver = (
    order_items_df
    .dropDuplicates(["order_item_id"])
    .withColumn(
        "quantity",
        F.col("quantity").cast("integer")
    )
    .withColumn(
        "unit_price",
        F.col("unit_price").cast("decimal(18,2)")
    )
    .withColumn(
        "line_amount",
        F.col("line_amount").cast("decimal(18,2)")
    )
    .filter(
        (F.col("quantity") > 0) &
        (F.col("unit_price") > 0)
    )
    .withColumn(
        "line_amount",
        F.round(
            F.col("quantity") * F.col("unit_price"),
            2
        )
    )
)

# COMMAND ----------

# Clean Payments

payments_silver = (
    payments_df
    .dropDuplicates(["payment_id"])
    .withColumn(
        "payment_date",
        F.to_date("payment_date", "yyyy-MM-dd")
    )
    .withColumn(
        "payment_method",
        F.coalesce(
            F.initcap(F.trim(F.col("payment_method"))),
            F.lit("Unknown")
        )
    )
    .withColumn(
        "payment_status",
        F.initcap(F.trim(F.col("payment_status")))
    )
    .withColumn(
        "payment_amount",
        F.col("payment_amount").cast("decimal(18,2)")
    )
)

# COMMAND ----------

# Clean Deliveries

deliveries_silver = (
    deliveries_df
    .dropDuplicates(["delivery_id"])
    .withColumn(
        "delivery_date",
        F.to_date("delivery_date", "yyyy-MM-dd")
    )
    .withColumn(
        "delivery_status",
        F.initcap(F.trim(F.col("delivery_status")))
    )
    .withColumn(
        "shipping_provider",
        F.initcap(F.trim(F.col("shipping_provider")))
    )
)

# COMMAND ----------

# Write Silver Delta Tables

silver_datasets = {
    "customers": customers_silver,
    "products": products_silver,
    "orders": orders_silver,
    "order_items": order_items_silver,
    "payments": payments_silver,
    "deliveries": deliveries_silver
}

for dataset_name, dataframe in silver_datasets.items():

    target_table = (
        f"{CATALOG_NAME}.{SILVER_SCHEMA}.{dataset_name}"
    )

    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"Silver table created: {target_table}")

# COMMAND ----------

# Display Silver Tables

spark.sql(
    f"SHOW TABLES IN {CATALOG_NAME}.{SILVER_SCHEMA}"
).show(truncate=False)

# COMMAND ----------

# Display Silver Customer Data

display(customers_silver.limit(10))

# COMMAND ----------

# Display Silver Product Data

display(products_silver.limit(10))

# COMMAND ----------

# Silver Processing Summary

summary_data = [
    (name, dataframe.count())
    for name, dataframe in silver_datasets.items()
]

summary_df = spark.createDataFrame(
    summary_data,
    ["dataset_name", "record_count"]
)

display(summary_df)

# COMMAND ----------

print("Retail & E-Commerce Silver cleansing completed successfully.")
