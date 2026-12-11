import pytest

from lakehouse import quality as Q


def test_checks_detect_bad_data(spark):
    df = spark.createDataFrame([("a", 5), ("a", 7), (None, 99)], "id string, score int")
    assert Q.not_null(df, "t", "id").failed_rows == 1
    assert Q.unique(df, "t", ["id"]).failed_rows == 1
    assert Q.in_range(df, "t", "score", 1, 5).failed_rows == 2


def test_referential_integrity(spark):
    child = spark.createDataFrame([("o1",), ("o2",), ("o9",)], "order_id string")
    parent = spark.createDataFrame([("o1",), ("o2",)], "order_id string")
    assert Q.referential(child, parent, "items", "order_id").failed_rows == 1


def test_critical_failure_raises_but_noncritical_does_not():
    ok = Q.CheckResult("t", "c", 0)
    soft = Q.CheckResult("t", "c", 3, critical=False)
    Q.assert_no_critical_failures([ok, soft])
    with pytest.raises(AssertionError):
        Q.assert_no_critical_failures([Q.CheckResult("t", "c", 3, critical=True)])
