"""Run the Bronze expression GE suite against one project in an Iceberg table.

The Spark session must already be configured with the catalog used by the table.
Example: python -m quality.run_ge --table iceberg.bronze.expression_long --project TCGA-CHOL
"""

import argparse

from pyspark.sql import SparkSession, functions as F

from quality.ge_checks import validate_expression


def check_project(spark: SparkSession, table: str, project_id: str) -> list[str]:
    """Return failures for one project, including an empty-partition check."""
    data = spark.table(table).where(F.col("project_id") == project_id)
    if data.limit(1).count() == 0:
        return [f"no expression rows found for {project_id}"]

    result = validate_expression(data, project_id)
    failures = []
    for check in result.results:
        if not check.success:
            count = (check.result or {}).get("unexpected_count")
            suffix = f" ({count} unexpected rows)" if count is not None else ""
            failures.append(f"{check.expectation_config.type}{suffix}")
    return failures


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate one project's Bronze expression rows with GE")
    parser.add_argument("--table", default="iceberg.bronze.expression_long")
    parser.add_argument("--project", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("bronze-ge-check").getOrCreate()
    try:
        failures = check_project(spark, args.table, args.project)
    finally:
        spark.stop()

    if failures:
        for failure in failures:
            print(f"FAIL {args.project}: {failure}")
        raise SystemExit(1)
    print(f"PASS {args.project}")


if __name__ == "__main__":
    main()
