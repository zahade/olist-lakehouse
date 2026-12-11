# Databricks notebook source
# MAGIC %md
# MAGIC ## Gold: analytics-ready tables
# MAGIC `fact_orders`, `monthly_revenue`, `delivery_review_impact`, `customer_rfm`

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
from lakehouse import transforms as T

fact = T.build_fact_orders(
    spark.table(table(SILVER, "orders")),
    spark.table(table(SILVER, "customers")),
    spark.table(table(SILVER, "order_items")),
    spark.table(table(SILVER, "order_reviews")),
)
marts = {
    "fact_orders": fact,
    "monthly_revenue": T.build_monthly_revenue(fact),
    "delivery_review_impact": T.build_delivery_review_impact(fact),
    "customer_rfm": T.build_customer_rfm(fact),
}
for name, df in marts.items():
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
        .saveAsTable(table(GOLD, name))
    print(f"gold.{name}: {spark.table(table(GOLD, name)).count():,} rows")

# COMMAND ----------
# Delta housekeeping: compact small files and co-locate by the most-filtered column
spark.sql(f"OPTIMIZE {table(GOLD, 'fact_orders')} ZORDER BY (purchase_date)")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Headline results (run after the pipeline and copy the numbers into the README)

# COMMAND ----------
display(spark.sql(f"""
  SELECT COUNT(*) AS customers,
         ROUND(100 * AVG(CASE WHEN frequency = 1 THEN 1 ELSE 0 END), 2) AS pct_one_time_buyers
  FROM {table(GOLD, 'customer_rfm')}"""))
display(spark.table(table(GOLD, "delivery_review_impact")))
display(spark.sql(f"SELECT segment, COUNT(*) AS customers, ROUND(SUM(monetary),0) AS revenue "
                  f"FROM {table(GOLD, 'customer_rfm')} GROUP BY segment ORDER BY customers DESC"))

# COMMAND ----------
# Delta time travel demo: row count of fact_orders at its first version
display(spark.sql(f"DESCRIBE HISTORY {table(GOLD, 'fact_orders')}"))
