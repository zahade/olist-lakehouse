# Databricks notebook source
# MAGIC %md
# MAGIC ## Bronze: raw CSV to Delta, unchanged except for audit columns
# MAGIC Everything is stored as strings so no bad value can fail ingestion. Typing happens in silver.

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
from pyspark.sql import functions as F

SOURCES = {
    "orders": "olist_orders_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

for name, filename in SOURCES.items():
    df = (
        spark.read.option("header", True)
        .option("multiLine", True)        # review comments contain line breaks
        .option("escape", '"')
        .csv(f"{RAW_PATH}/{filename}")
        .select("*", F.col("_metadata.file_path").alias("_source_file"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
        .saveAsTable(table(BRONZE, name))
    print(f"bronze.{name}: {spark.table(table(BRONZE, name)).count():,} rows")
