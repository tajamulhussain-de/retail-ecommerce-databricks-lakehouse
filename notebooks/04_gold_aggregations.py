# Databricks notebook source
# DBTITLE 1,Gold Aggregations
# Databricks notebook source
# MAGIC %md
# MAGIC # Retail & E-Commerce Lakehouse
# MAGIC ## 04 - Gold Aggregations
# MAGIC
# MAGIC Generate business-ready Gold aggregation tables
# MAGIC using Silver layer datasets.

# COMMAND ----------

# Import Libraries

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# Project Configuration

CATALOG_NAME = "retail_lakehouse"

SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

# COMMAND ----------

# Read Silver Tables

customers_df = spark.table(
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.customers"
)

products_df = spark.table(
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.products"
)

orders_df = spark.table(
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.orders"
)

order_items_df = spark.table(
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.order_items"
)

payments_df = spark.table(
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.payments"
)

deliveries_df = spark.table(
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.deliveries"
)

# COMMAND ----------

# 1. Customer Purchase Summary

customer_orders = (
    orders_df
    .groupBy("customer_id")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("total_amount").alias("total_spending"),
        F.avg("total_amount").alias("average_order_value"),
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date")
    )
)

customer_purchase_summary = (
    customers_df
    .join(
        customer_orders,
        on="customer_id",
        how="left"
    )
    .select(
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "city",
        "country",
        F.coalesce(
            F.col("total_orders"), F.lit(0)
        ).alias("total_orders"),
        F.coalesce(
            F.col("total_spending"), F.lit(0)
        ).alias("total_spending"),
        "average_order_value",
        "first_order_date",
        "last_order_date"
    )
)

# COMMAND ----------

# 2. Product Sales Summary

product_sales = (
    order_items_df
    .join(
        orders_df.select("order_id", "order_status"),
        on="order_id",
        how="inner"
    )
    .filter(
        F.col("order_status").isin("Completed", "Shipped")
    )
    .groupBy("product_id")
    .agg(
        F.sum("quantity").alias("total_units_sold"),
        F.sum("line_amount").alias("total_revenue"),
        F.countDistinct("order_id").alias("total_orders"),
        F.avg("unit_price").alias("average_selling_price")
    )
)

product_sales_summary = (
    products_df
    .join(
        product_sales,
        on="product_id",
        how="left"
    )
    .select(
        "product_id",
        "product_name",
        "category",
        "brand",
        F.coalesce(
            F.col("total_units_sold"), F.lit(0)
        ).alias("total_units_sold"),
        F.coalesce(
            F.col("total_revenue"), F.lit(0)
        ).alias("total_revenue"),
        F.coalesce(
            F.col("total_orders"), F.lit(0)
        ).alias("total_orders"),
        "average_selling_price"
    )
)

# COMMAND ----------

# 3. Monthly Sales Summary

monthly_sales_summary = (
    orders_df
    .withColumn(
        "sales_month",
        F.date_format("order_date", "yyyy-MM")
    )
    .groupBy("sales_month")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum(
            F.when(
                F.col("order_status").isin("Completed", "Shipped"),
                F.col("total_amount")
            ).otherwise(F.lit(0))
        ).alias("total_revenue"),
        F.sum(
            F.when(
                F.col("order_status") == "Completed",
                1
            ).otherwise(0)
        ).alias("completed_orders"),
        F.sum(
            F.when(
                F.col("order_status") == "Cancelled",
                1
            ).otherwise(0)
        ).alias("cancelled_orders"),
        F.sum(
            F.when(
                F.col("order_status") == "Returned",
                1
            ).otherwise(0)
        ).alias("returned_orders")
    )
    .withColumn(
        "average_order_value",
        F.when(
            F.col("total_orders") > 0,
            F.col("total_revenue") / F.col("total_orders")
        ).otherwise(F.lit(0))
    )
)

# COMMAND ----------

# 4. Delivery Performance

delivery_performance = (
    deliveries_df
    .join(
        orders_df.select("order_id", "order_date"),
        on="order_id",
        how="left"
    )
    .withColumn(
        "delivery_days",
        F.datediff(
            F.col("delivery_date"),
            F.col("order_date")
        )
    )
    .groupBy("shipping_provider", "delivery_status")
    .agg(
        F.countDistinct("delivery_id").alias("total_deliveries"),
        F.avg("delivery_days").alias("average_delivery_days"),
        F.min("delivery_days").alias("minimum_delivery_days"),
        F.max("delivery_days").alias("maximum_delivery_days")
    )
)

# COMMAND ----------

# Write Gold Delta Tables

gold_datasets = {
    "customer_purchase_summary": customer_purchase_summary,
    "product_sales_summary": product_sales_summary,
    "monthly_sales_summary": monthly_sales_summary,
    "delivery_performance": delivery_performance
}

for dataset_name, dataframe in gold_datasets.items():

    target_table = (
        f"{CATALOG_NAME}.{GOLD_SCHEMA}.{dataset_name}"
    )

    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"Gold table created: {target_table}")

# COMMAND ----------

# Display Gold Tables

spark.sql(
    f"SHOW TABLES IN {CATALOG_NAME}.{GOLD_SCHEMA}"
).show(truncate=False)

# COMMAND ----------

# Display Customer Purchase Summary

display(
    spark.table(
        f"{CATALOG_NAME}.{GOLD_SCHEMA}.customer_purchase_summary"
    ).limit(10)
)

# COMMAND ----------

# Display Product Sales Summary

display(
    spark.table(
        f"{CATALOG_NAME}.{GOLD_SCHEMA}.product_sales_summary"
    ).limit(10)
)

# COMMAND ----------

# Display Monthly Sales Summary

display(
    spark.table(
        f"{CATALOG_NAME}.{GOLD_SCHEMA}.monthly_sales_summary"
    )
)

# COMMAND ----------

# Display Delivery Performance

display(
    spark.table(
        f"{CATALOG_NAME}.{GOLD_SCHEMA}.delivery_performance"
    )
)

# COMMAND ----------

print("Retail & E-Commerce Gold aggregations completed successfully.")
