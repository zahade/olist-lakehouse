from lakehouse import transforms as T

ORDER_COLS = ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
              "order_approved_at", "order_delivered_carrier_date",
              "order_delivered_customer_date", "order_estimated_delivery_date"]


def _orders(spark):
    return spark.createDataFrame([
        ("o1", "c1", " Delivered ", "2018-01-01 10:00:00", None, None, "2018-01-06 10:00:00", "2018-01-10 00:00:00"),
        ("o1", "c1", "delivered", "2018-01-01 10:00:00", None, None, "2018-01-06 10:00:00", "2018-01-10 00:00:00"),  # duplicate
        ("o2", "c2", "delivered", "2018-01-02 10:00:00", None, None, "2018-01-20 10:00:00", "2018-01-10 00:00:00"),  # 10 days late
        ("o3", "c3", "canceled", "2018-01-03 10:00:00", None, None, None, "2018-01-12 00:00:00"),
        (None, "c4", "delivered", "2018-01-03 10:00:00", None, None, None, None),                                     # null key
    ], ",".join(f"{c} string" for c in ORDER_COLS))


def test_clean_orders_dedupes_and_drops_null_keys(spark):
    out = T.clean_orders(_orders(spark))
    assert out.count() == 3


def test_clean_orders_normalises_status_and_flags_lateness(spark):
    rows = {r.order_id: r for r in T.clean_orders(_orders(spark)).collect()}
    assert rows["o1"].order_status == "delivered" and rows["o1"].is_late is False
    assert rows["o1"].delivery_days == 5
    assert rows["o2"].delay_days == 10 and rows["o2"].is_late is True
    assert rows["o3"].is_delivered is False and rows["o3"].delay_days is None


def test_clean_reviews_invalidates_out_of_range_scores(spark):
    df = spark.createDataFrame(
        [("r1", "o1", "5", "2018-01-07 00:00:00"), ("r2", "o2", "9", "2018-01-08 00:00:00"),
         ("r1", "o1", "5", "2018-01-07 00:00:00")],
        ["review_id", "order_id", "review_score", "review_answer_timestamp"])
    rows = {r.review_id: r.review_score for r in T.clean_reviews(df).collect()}
    assert rows == {"r1": 5, "r2": None}


def _fact_inputs(spark):
    orders = T.clean_orders(_orders(spark))
    customers = spark.createDataFrame(
        [("c1", "u1", "SP"), ("c2", "u2", "RJ"), ("c3", "u1", "SP")],
        ["customer_id", "customer_unique_id", "customer_state"])
    items = T.clean_order_items(spark.createDataFrame(
        [("o1", "1", "10.0", "2.0"), ("o1", "2", "15.5", "3.0"), ("o2", "1", "100", "20")],
        ["order_id", "order_item_id", "price", "freight_value"]))
    reviews = T.clean_reviews(spark.createDataFrame(
        [("r1", "o1", "5", "2018-01-07 00:00:00"), ("r2", "o1", "3", "2018-01-09 00:00:00"),
         ("r3", "o2", "1", "2018-01-21 00:00:00")],
        ["review_id", "order_id", "review_score", "review_answer_timestamp"]))
    return orders, customers, items, reviews


def test_fact_orders_is_one_row_per_order_with_correct_totals(spark):
    fact = T.build_fact_orders(*_fact_inputs(spark))
    assert fact.count() == fact.select("order_id").distinct().count() == 3
    o1 = fact.filter("order_id = 'o1'").first()
    assert o1.items == 2 and o1.revenue == 25.5 and o1.freight == 5.0
    assert o1.review_score == 3          # latest of the two reviews
    assert fact.filter("order_id = 'o3'").first().revenue == 0.0   # no items -> 0, not null


def test_fact_orders_uses_customer_unique_id(spark):
    fact = T.build_fact_orders(*_fact_inputs(spark))
    # c1 and c3 are the same real customer
    assert fact.filter("customer_unique_id = 'u1'").count() == 2


def test_delivery_review_impact_buckets(spark):
    fact = T.build_fact_orders(*_fact_inputs(spark))
    rows = {r.delay_bucket: r for r in T.build_delivery_review_impact(fact).collect()}
    assert rows["on time or early"].avg_review_score == 3.0
    assert rows["8+ days late"].avg_review_score == 1.0


def test_monthly_revenue_counts_only_delivered(spark):
    fact = T.build_fact_orders(*_fact_inputs(spark))
    row = T.build_monthly_revenue(fact).first()
    assert row.month == "2018-01" and row.orders == 2 and row.revenue == 125.5


def test_rfm_one_row_per_customer_and_segments(spark):
    fact = T.build_fact_orders(*_fact_inputs(spark))
    rfm = T.build_customer_rfm(fact)
    assert rfm.count() == 2                       # u1 and u2 (o3 is not delivered)
    u1 = rfm.filter("customer_unique_id = 'u1'").first()
    assert u1.frequency == 1 and u1.monetary == 25.5
    assert {r.segment for r in rfm.collect()} <= {
        "Champions", "Loyal / At risk", "New customers", "Lost", "Needs attention"}
