# Databricks notebook source
# MAGIC %md
# MAGIC ## Silver: typed, de-duplicated, validated
# MAGIC Orders are upserted with a Delta `MERGE`, so re-running with new data updates rows
# MAGIC instead of duplicating them. Quality checks run on the silver tables and fail the job
# MAGIC if a critical rule is broken.

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
from delta.tables import DeltaTable
from lakehouse import transforms as T
from lakehouse import quality as Q

orders = T.clean_orders(spark.table(table(BRONZE, "orders")).drop("_source_file", "_ingested_at"))
customers = T.clean_customers(spark.table(table(BRONZE, "customers")).drop("_source_file", "_ingested_at"))
items = T.clean_order_items(spark.table(table(BRONZE, "order_items")).drop("_source_file", "_ingested_at"))
reviews = T.clean_reviews(spark.table(table(BRONZE, "order_reviews")).drop("_source_file", "_ingested_at"))

# COMMAND ----------
# Upsert orders (idempotent), overwrite the other small tables
target = table(SILVER, "orders")
if spark.catalog.tableExists(target):
    (DeltaTable.forName(spark, target).alias("t")
        .merge(orders.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
else:
    orders.write.format("delta").saveAsTable(target)

for name, df in {"customers": customers, "order_items": items, "order_reviews": reviews}.items():
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
        .saveAsTable(table(SILVER, name))

# COMMAND ----------
silver_orders = spark.table(target)
results = [
    Q.not_null(silver_orders, "orders", "order_id"),
    Q.unique(silver_orders, "orders", ["order_id"]),
    Q.not_null(silver_orders, "orders", "order_purchase_timestamp"),
    Q.unique(customers, "customers", ["customer_id"]),
    Q.unique(items, "order_items", ["order_id", "order_item_id"]),
    Q.in_range(items, "order_items", "price", 0, 100000),
    Q.in_range(reviews, "order_reviews", "review_score", 1, 5),
    Q.referential(items, silver_orders, "order_items", "order_id"),
    Q.referential(silver_orders, customers, "orders", "customer_id"),
]
qdf = Q.to_dataframe(spark, results)
qdf.write.format("delta").mode("append").saveAsTable(table(SILVER, "quality_results"))
display(qdf)
Q.assert_no_critical_failures(results)
