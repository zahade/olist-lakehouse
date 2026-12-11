"""Pure PySpark transformations for the Olist medallion pipeline.

Every function takes DataFrames and returns a DataFrame, with no I/O, so it can be
unit-tested locally and reused unchanged inside Databricks notebooks.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"


# ---------------------------------------------------------------- silver
def clean_orders(df: DataFrame) -> DataFrame:
    """Cast timestamps, normalise status, de-duplicate and derive delivery metrics."""
    ts_cols = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    out = df.filter(F.col("order_id").isNotNull()).dropDuplicates(["order_id"])
    for c in ts_cols:
        out = out.withColumn(c, F.to_timestamp(F.col(c), TS_FORMAT))
    out = out.withColumn("order_status", F.lower(F.trim(F.col("order_status"))))
    delivered = F.col("order_delivered_customer_date")
    return (
        out.withColumn("is_delivered", F.col("order_status") == F.lit("delivered"))
        .withColumn(
            "delivery_days",
            F.datediff(delivered, F.col("order_purchase_timestamp")),
        )
        .withColumn(
            "delay_days",
            F.datediff(delivered, F.col("order_estimated_delivery_date")),
        )
        .withColumn("is_late", F.col("delay_days") > 0)
    )


def clean_customers(df: DataFrame) -> DataFrame:
    return (
        df.filter(F.col("customer_id").isNotNull())
        .dropDuplicates(["customer_id"])
        .withColumn("customer_state", F.upper(F.trim(F.col("customer_state"))))
    )


def clean_order_items(df: DataFrame) -> DataFrame:
    return (
        df.filter(F.col("order_id").isNotNull())
        .withColumn("order_item_id", F.col("order_item_id").cast("int"))
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("freight_value", F.col("freight_value").cast("double"))
        .dropDuplicates(["order_id", "order_item_id"])
    )


def clean_reviews(df: DataFrame) -> DataFrame:
    """One row per review_id; invalid scores (outside 1-5) become null."""
    score = F.col("review_score").cast("int")
    return (
        df.filter(F.col("review_id").isNotNull())
        .withColumn(
            "review_score", F.when(score.between(1, 5), score).otherwise(F.lit(None))
        )
        .withColumn(
            "review_answer_timestamp",
            F.to_timestamp(F.col("review_answer_timestamp"), TS_FORMAT),
        )
        .dropDuplicates(["review_id"])
    )


# ---------------------------------------------------------------- gold
def build_fact_orders(
    orders: DataFrame,
    customers: DataFrame,
    items: DataFrame,
    reviews: DataFrame,
) -> DataFrame:
    """One row per order with revenue, item count, review score and customer identity.

    Olist's customer_id is per order; customer_unique_id identifies the real person,
    so repeat-purchase and RFM metrics must use customer_unique_id.
    """
    item_agg = items.groupBy("order_id").agg(
        F.count("*").alias("items"),
        F.round(F.sum("price"), 2).alias("revenue"),
        F.round(F.sum("freight_value"), 2).alias("freight"),
    )
    # an order can have several reviews: keep the latest one
    w = Window.partitionBy("order_id").orderBy(F.col("review_answer_timestamp").desc())
    latest_review = (
        reviews.withColumn("rn", F.row_number().over(w))
        .filter("rn = 1")
        .select("order_id", "review_score")
    )
    return (
        orders.join(customers.select("customer_id", "customer_unique_id", "customer_state"),
                    "customer_id", "left")
        .join(item_agg, "order_id", "left")
        .join(latest_review, "order_id", "left")
        .withColumn("purchase_date", F.to_date("order_purchase_timestamp"))
        .select(
            "order_id", "customer_unique_id", "customer_state", "order_status",
            "purchase_date", "order_purchase_timestamp", "is_delivered",
            "delivery_days", "delay_days", "is_late",
            F.coalesce("items", F.lit(0)).alias("items"),
            F.coalesce("revenue", F.lit(0.0)).alias("revenue"),
            F.coalesce("freight", F.lit(0.0)).alias("freight"),
            "review_score",
        )
    )


def build_monthly_revenue(fact: DataFrame) -> DataFrame:
    return (
        fact.filter(F.col("is_delivered"))
        .withColumn("month", F.date_format("purchase_date", "yyyy-MM"))
        .groupBy("month")
        .agg(
            F.count("*").alias("orders"),
            F.round(F.sum("revenue"), 2).alias("revenue"),
            F.round(F.avg("revenue"), 2).alias("avg_order_value"),
        )
        .orderBy("month")
    )


def build_delivery_review_impact(fact: DataFrame) -> DataFrame:
    """Average review score by how late the order arrived."""
    d = F.col("delay_days")
    bucket = (
        F.when(d <= 0, "on time or early")
        .when(d <= 3, "1-3 days late")
        .when(d <= 7, "4-7 days late")
        .otherwise("8+ days late")
    )
    return (
        fact.filter(F.col("is_delivered") & F.col("delay_days").isNotNull()
                    & F.col("review_score").isNotNull())
        .withColumn("delay_bucket", bucket)
        .groupBy("delay_bucket")
        .agg(
            F.count("*").alias("orders"),
            F.round(F.avg("review_score"), 2).alias("avg_review_score"),
        )
    )


def build_customer_rfm(fact: DataFrame, as_of=None) -> DataFrame:
    """RFM per real customer (customer_unique_id) on delivered orders.

    Recency and monetary use quintile scores (5 = best). Frequency is banded because
    almost all customers buy once: 1 order -> 1, 2 orders -> 3, 3+ -> 5.
    """
    d = fact.filter(F.col("is_delivered") & F.col("customer_unique_id").isNotNull())
    if as_of is None:  # day after the last purchase in the data
        as_of = d.agg(F.date_add(F.max("purchase_date"), 1)).first()[0]
    base = (
        d.groupBy("customer_unique_id")
        .agg(
            F.max("purchase_date").alias("last_purchase"),
            F.count("*").alias("frequency"),
            F.round(F.sum("revenue"), 2).alias("monetary"),
        )
        .withColumn("recency_days", F.datediff(F.lit(as_of).cast("date"), F.col("last_purchase")))
    )

    r = F.ntile(5).over(Window.orderBy(F.col("recency_days").desc()))   # recent = high
    m = F.ntile(5).over(Window.orderBy(F.col("monetary").asc()))
    f = (F.when(F.col("frequency") == 1, 1).when(F.col("frequency") == 2, 3).otherwise(5))
    scored = (
        base.withColumn("r_score", r).withColumn("f_score", f).withColumn("m_score", m)
    )
    seg = (
        F.when((F.col("r_score") >= 4) & (F.col("f_score") >= 3), "Champions")
        .when(F.col("f_score") >= 3, "Loyal / At risk")
        .when(F.col("r_score") >= 4, "New customers")
        .when(F.col("r_score") <= 2, "Lost")
        .otherwise("Needs attention")
    )
    return scored.withColumn("segment", seg)
