"""Exercise GE against Bronze-shaped Spark data before wiring in the loader."""

from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession

from quality.ge_checks import BRONZE_COLUMNS, validate_expression


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[1]").appName("ge-init-test").getOrCreate()
    yield session
    session.stop()


def _frame(spark, rows):
    stamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return spark.createDataFrame(
        [(project, sample, gene, value, "load-1", "fixture", stamp)
         for project, sample, gene, value in rows],
        BRONZE_COLUMNS,
    )


def test_clean_expression_passes(spark):
    data = _frame(spark, [("TCGA-CHOL", "S1", "G1", 1.0),
                          ("TCGA-CHOL", "S1", "G2", 2.0)])
    assert validate_expression(data, "TCGA-CHOL").success


@pytest.mark.parametrize("rows", [
    [("TCGA-CHOL", "S1", "G1", 1.0), ("TCGA-CHOL", "S1", "G1", 2.0)],
    [("TCGA-CHOL", "S1", "G1", -0.5)],
    [("TCGA-CHOL", "S1", "G1", float("nan"))],
    [("TCGA-BRCA", "S1", "G1", 1.0)],
])
def test_invalid_expression_fails(spark, rows):
    assert not validate_expression(_frame(spark, rows), "TCGA-CHOL").success
