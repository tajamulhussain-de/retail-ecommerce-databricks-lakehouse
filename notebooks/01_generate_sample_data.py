# Databricks notebook source
# MAGIC %md
# MAGIC # Generate Sample Data
# MAGIC Retail & E-Commerce Lakehouse

# COMMAND ----------

# DBTITLE 1,Generate Sample Data
# Databricks notebook source
# MAGIC %md
# MAGIC # Retail & E-Commerce Lakehouse
# MAGIC ## 01 - Generate Sample Data
# MAGIC
# MAGIC Generate sample retail datasets with intentional
# MAGIC data-quality issues for Bronze and Silver processing.

# COMMAND ----------

# Import Libraries

import random
from datetime import datetime, timedelta

from pyspark.sql import functions as F

# COMMAND ----------

# Project Configuration

CATALOG_NAME = "retail_lakehouse"
BRONZE_SCHEMA = "bronze"
RAW_VOLUME = "raw_data"

RAW_DATA_PATH = (
    f"/Volumes/{CATALOG_NAME}/"
    f"{BRONZE_SCHEMA}/{RAW_VOLUME}/"
)

random.seed(42)

print(f"Raw data location: {RAW_DATA_PATH}")

# COMMAND ----------

# Generate Customers

customers = []

first_names = [
    "John", "David", "Sarah", "Emma", "Michael",
    "Olivia", "James", "Sophia", "Daniel", "Ava"
]

last_names = [
    "Smith", "Johnson", "Brown", "Wilson", "Taylor",
    "Anderson", "Thomas", "Martin", "Lee", "White"
]

cities = [
    "Toronto", "Vancouver", "Calgary",
    "Montreal", "Ottawa", "Edmonton"
]

for i in range(1, 1001):

    first_name = random.choice(first_names)
    last_name = random.choice(last_names)

    customers.append({
        "customer_id": f"CUST{i:05d}",
        "first_name": first_name,
        "last_name": last_name,
        "email": (
            None if i % 75 == 0
            else f"{first_name.lower()}.{last_name.lower()}{i}@email.com"
        ),
        "city": random.choice(cities),
        "country": "Canada",
        "registration_date": (
            datetime(2024, 1, 1) +
            timedelta(days=random.randint(0, 700))
        ).strftime("%Y-%m-%d")
    })

# Introduce duplicate customer records
customers.extend(customers[:5])

customers_df = spark.createDataFrame(customers)

# COMMAND ----------

# Generate Products

products = []

categories = [
    "Electronics", "Clothing", "Home",
    "Sports", "Books", "Beauty"
]

for i in range(1, 501):

    products.append({
        "product_id": f"PROD{i:05d}",
        "product_name": f"Product {i}",
        "category": (
            None if i % 60 == 0
            else random.choice(categories)
        ),
        "unit_price": (
            -10.0 if i % 100 == 0
            else round(random.uniform(10, 1000), 2)
        ),
        "brand": f"Brand_{random.randint(1, 20)}"
    })

products_df = spark.createDataFrame(products)

# COMMAND ----------

# Generate Orders

orders = []

order_statuses = [
    "Completed", "Pending", "Shipped",
    "Cancelled", "Returned"
]

for i in range(1, 10001):

    order_date = (
        datetime(2025, 1, 1) +
        timedelta(days=random.randint(0, 364))
    )

    orders.append({
        "order_id": f"ORD{i:06d}",
        "customer_id": f"CUST{random.randint(1, 1000):05d}",
        "order_date": order_date.strftime("%Y-%m-%d"),
        "order_status": (
            "UNKNOWN" if i % 200 == 0
            else random.choice(order_statuses)
        ),
        "total_amount": round(random.uniform(20, 3000), 2)
    })

orders_df = spark.createDataFrame(orders)

# COMMAND ----------

# Generate Order Items

order_items = []

for i in range(1, 10001):

    number_of_items = random.randint(1, 4)

    for item_number in range(1, number_of_items + 1):

        quantity = random.randint(1, 5)
        unit_price = round(random.uniform(10, 500), 2)

        order_items.append({
            "order_item_id": (
                f"ITEM{i:06d}_{item_number}"
            ),
            "order_id": f"ORD{i:06d}",
            "product_id": f"PROD{random.randint(1, 500):05d}",
            "quantity": quantity,
            "unit_price": unit_price,
            "line_amount": round(quantity * unit_price, 2)
        })

order_items_df = spark.createDataFrame(order_items)

# COMMAND ----------

# Generate Payments

payments = []

payment_methods = [
    "Credit Card", "Debit Card",
    "PayPal", "Gift Card"
]

payment_statuses = [
    "Success", "Failed", "Pending"
]

for i in range(1, 10001):

    payments.append({
        "payment_id": f"PAY{i:06d}",
        "order_id": f"ORD{i:06d}",
        "payment_date": (
            datetime(2025, 1, 1) +
            timedelta(days=random.randint(0, 364))
        ).strftime("%Y-%m-%d"),
        "payment_method": (
            None if i % 100 == 0
            else random.choice(payment_methods)
        ),
        "payment_status": random.choice(payment_statuses),
        "payment_amount": round(random.uniform(20, 3000), 2)
    })

payments_df = spark.createDataFrame(payments)

# COMMAND ----------

# Generate Deliveries

deliveries = []

delivery_statuses = [
    "Delivered", "In Transit",
    "Processing", "Delayed"
]

for i in range(1, 10001):

    delivery_date = (
        datetime(2025, 1, 1) +
        timedelta(days=random.randint(0, 364))
    )

    deliveries.append({
        "delivery_id": f"DEL{i:06d}",
        "order_id": f"ORD{i:06d}",
        "delivery_date": (
            None if i % 80 == 0
            else (
                delivery_date +
                timedelta(days=random.randint(2, 10))
            ).strftime("%Y-%m-%d")
        ),
        "delivery_status": random.choice(delivery_statuses),
        "shipping_provider": (
            random.choice(["FedEx", "UPS", "Canada Post", "DHL"])
        )
    })

deliveries_df = spark.createDataFrame(deliveries)

# COMMAND ----------

# Write Raw Datasets to Volume

datasets = {
    "customers": customers_df,
    "products": products_df,
    "orders": orders_df,
    "order_items": order_items_df,
    "payments": payments_df,
    "deliveries": deliveries_df
}

for dataset_name, dataframe in datasets.items():

    output_path = f"{RAW_DATA_PATH}{dataset_name}/"

    (
        dataframe.write
        .format("csv")
        .mode("overwrite")
        .option("header", "true")
        .option("dateFormat", "yyyy-MM-dd")
        .save(output_path)
    )

    print(
        f"{dataset_name}: {dataframe.count()} records written"
    )

# COMMAND ----------

# Display Generated Dataset Summary

summary_data = [
    (name, dataframe.count(), len(dataframe.columns))
    for name, dataframe in datasets.items()
]

summary_df = spark.createDataFrame(
    summary_data,
    ["dataset_name", "record_count", "column_count"]
)

display(summary_df)

# COMMAND ----------

# Display Sample Customer Records

display(customers_df.limit(10))

# COMMAND ----------

# Display Sample Order Records

display(orders_df.limit(10))

# COMMAND ----------

print("Retail sample data generation completed successfully.")
