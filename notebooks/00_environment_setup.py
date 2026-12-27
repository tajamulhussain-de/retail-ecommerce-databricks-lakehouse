# Databricks notebook source
# MAGIC %md
# MAGIC # Retail & E-Commerce Lakehouse

# COMMAND ----------

# MAGIC %md
# MAGIC ## 00 - Environment Setup
# MAGIC Creates the Unity Catalog environment and storage structure required for the Retail & E-Commerce Lakehouse project.

# COMMAND ----------

# DBTITLE 1,Environment Setup
# Databricks notebook source
# MAGIC %md
# MAGIC # Retail & E-Commerce Lakehouse
# MAGIC ## 00 - Environment Setup
# MAGIC
# MAGIC Creates the Unity Catalog environment and storage structure
# MAGIC required for the Retail & E-Commerce Lakehouse project.

# COMMAND ----------

# Import Libraries

from pyspark.sql import SparkSession

# COMMAND ----------

# Project Configuration

PROJECT_NAME = "Retail & E-Commerce Lakehouse"

CATALOG_NAME = "retail_lakehouse"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

RAW_VOLUME = "raw_data"

# COMMAND ----------

# Create Unity Catalog Catalog

spark.sql(f"""
    CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}
""")

print(f"Catalog created: {CATALOG_NAME}")

# COMMAND ----------

# Create Bronze, Silver and Gold Schemas

spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{BRONZE_SCHEMA}
""")

spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{SILVER_SCHEMA}
""")

spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{GOLD_SCHEMA}
""")

print("Bronze, Silver and Gold schemas created successfully.")

# COMMAND ----------

# Create Raw Data Volume

spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS
    {CATALOG_NAME}.{BRONZE_SCHEMA}.{RAW_VOLUME}
""")

RAW_DATA_PATH = (
    f"/Volumes/{CATALOG_NAME}/"
    f"{BRONZE_SCHEMA}/{RAW_VOLUME}/"
)

print(f"Raw data volume: {RAW_DATA_PATH}")

# COMMAND ----------

# Display Environment Configuration

environment_config = [
    ("Project", PROJECT_NAME),
    ("Catalog", CATALOG_NAME),
    ("Bronze Schema", BRONZE_SCHEMA),
    ("Silver Schema", SILVER_SCHEMA),
    ("Gold Schema", GOLD_SCHEMA),
    ("Raw Data Volume", RAW_DATA_PATH)
]

config_df = spark.createDataFrame(
    environment_config,
    ["Configuration", "Value"]
)

display(config_df)

# COMMAND ----------

# Display Created Schemas

spark.sql(f"SHOW SCHEMAS IN {CATALOG_NAME}").show(
    truncate=False
)

# COMMAND ----------

print("Retail & E-Commerce Lakehouse environment setup completed.")
