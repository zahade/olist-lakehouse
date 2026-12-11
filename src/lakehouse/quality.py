"""Small data-quality framework: each check returns one result row, so a run can be
stored as a Delta table and the pipeline can fail fast on critical checks."""
from dataclasses import dataclass
from typing import List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


@dataclass
class CheckResult:
    table: str
    check: str
    failed_rows: int
    critical: bool = True

    @property
    def passed(self) -> bool:
        return self.failed_rows == 0


def not_null(df: DataFrame, table: str, col: str, critical: bool = True) -> CheckResult:
    return CheckResult(table, f"not_null({col})", df.filter(F.col(col).isNull()).count(), critical)


def unique(df: DataFrame, table: str, cols: List[str], critical: bool = True) -> CheckResult:
    dupes = df.groupBy(*cols).count().filter("count > 1").count()
    return CheckResult(table, f"unique({', '.join(cols)})", dupes, critical)


def in_range(df: DataFrame, table: str, col: str, lo: float, hi: float,
             critical: bool = False) -> CheckResult:
    bad = df.filter(F.col(col).isNotNull() & ~F.col(col).between(lo, hi)).count()
    return CheckResult(table, f"range({col}, {lo}..{hi})", bad, critical)


def referential(child: DataFrame, parent: DataFrame, table: str, key: str,
                critical: bool = False) -> CheckResult:
    orphans = (child.select(key).distinct()
               .join(parent.select(key).distinct(), key, "left_anti").count())
    return CheckResult(table, f"foreign_key({key})", orphans, critical)


def to_dataframe(spark: SparkSession, results: List[CheckResult]) -> DataFrame:
    rows = [(r.table, r.check, r.failed_rows, r.critical, r.passed) for r in results]
    return spark.createDataFrame(rows, "table string, `check` string, failed_rows long, critical boolean, passed boolean")


def assert_no_critical_failures(results: List[CheckResult]) -> None:
    failed = [r for r in results if r.critical and not r.passed]
    if failed:
        msg = "; ".join(f"{r.table}:{r.check} ({r.failed_rows} rows)" for r in failed)
        raise AssertionError(f"Critical data-quality checks failed: {msg}")
