"""Quality gate on Bronze (Great Expectations 1.x on the Spark DataFrame of one project).

    schema        the columns Silver expects, in order
    not null      project_id, sample_barcode, gene_id, value
    belongs       every row carries the project being judged
    unique        (sample_barcode, gene_id) appears once (DQ-02)
    range         0 <= value <= VALUE_MAX, which also rejects NaN and infinity (DQ-03)
    row count     Bronze still holds exactly the rows the last load recorded

The verdict is written to audit.ingest_audit as `gate_passed` / `gate_failed` (message = the
failures), next to the load it judges. Only the project asked about is read.

    python -m ingestion.ge_checks --project TCGA-CHOL      # exit 1 when the gate fails
"""
import os
from dataclasses import dataclass, field

os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")  # no usage telemetry from a data platform

import great_expectations as gx  # noqa: E402
import great_expectations.expectations as gxe  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from ingestion import audit  # noqa: E402
from ingestion.audit import Tables  # noqa: E402

# log2(FPKM-UQ + 1) of real TCGA data tops out around 17-20 (CHOL max 17.09); 30 leaves room
# for outliers yet catches un-logged values (raw FPKM-UQ reaches 10^5-10^6).
VALUE_MAX = 30.0
COLUMNS = ["project_id", "sample_barcode", "gene_id", "value", "ingest_id", "source_file", "ingested_at",
           "source_release"]


@dataclass(frozen=True)
class CheckReport:
    passed: bool
    failures: list[str] = field(default_factory=list)


def _describe(result) -> str:
    kind = result.expectation_config.type
    cfg = result.expectation_config.kwargs
    res = result.result or {}
    bad = res.get("unexpected_count")
    if kind == "expect_compound_columns_to_be_unique":
        return f"unique({', '.join(cfg['column_list'])}): {bad} duplicated row(s)"
    if kind == "expect_column_values_to_be_between":
        return f"{cfg['column']} range [{cfg['min_value']}, {cfg['max_value']}]: {bad} value(s) outside (or NaN/inf)"
    if kind == "expect_column_values_to_not_be_null":
        return f"{cfg['column']} not null: {bad} null(s)"
    if kind == "expect_column_values_to_be_in_set":
        return f"{cfg['column']} must be {cfg['value_set']}: {bad} other value(s)"
    if kind == "expect_table_columns_to_match_ordered_list":
        return f"schema: columns are {res.get('observed_value')}, expected {cfg['column_list']}"
    return f"{kind} failed: {res}"


def _validate(df, project_id: str):
    context = gx.get_context(mode="ephemeral")
    asset = context.data_sources.add_spark(name="bronze").add_dataframe_asset(name="expression")
    batch = asset.add_batch_definition_whole_dataframe("project").get_batch(batch_parameters={"dataframe": df})
    suite = gx.ExpectationSuite(name="bronze_expression")
    for expectation in (
        gxe.ExpectTableColumnsToMatchOrderedList(column_list=COLUMNS),
        *[gxe.ExpectColumnValuesToNotBeNull(column=c) for c in ("project_id", "sample_barcode", "gene_id", "value")],
        gxe.ExpectColumnValuesToBeInSet(column="project_id", value_set=[project_id]),
        gxe.ExpectCompoundColumnsToBeUnique(column_list=["sample_barcode", "gene_id"]),
        gxe.ExpectColumnValuesToBeBetween(column="value", min_value=0.0, max_value=VALUE_MAX),
    ):
        suite.add_expectation(expectation)
    return batch.validate(suite)


def run_bronze_checks(spark: SparkSession, project_id: str, *, tables: Tables = Tables()) -> CheckReport:
    audit.ensure_tables(spark, tables)
    last = audit.last_load(spark, tables, project_id, "expression")
    if last is None:
        failures = [f"no successful load recorded for {project_id}"]
        audit.record(spark, tables, ingest_id="none", project_id=project_id, file="", sha256="", rows=0, quarantined=0,
                     status="gate_failed", message="; ".join(failures))
        return CheckReport(False, failures)

    df = spark.table(tables.bronze).where(f"project_id = '{project_id}'")
    failures = [_describe(r) for r in _validate(df, project_id).results if not r.success]
    present = df.count()
    if present != last.rows:
        failures.append(f"row count: Bronze has {present} row(s) for {project_id}, the last load recorded {last.rows}")

    audit.record(spark, tables, ingest_id=last.ingest_id, project_id=project_id, file=last.file,
                 sha256=last.sha256, rows=present, quarantined=0,
                 status="gate_failed" if failures else "gate_passed", message="; ".join(failures)[:1000])
    return CheckReport(not failures, failures)


def pending_gate_projects(spark: SparkSession, tables: Tables = Tables()) -> list[str]:
    """Projects whose current expression load has no gate verdict yet (the gate rows carry the
    ingest_id of the load they judge), so the gate re-checks only what changed."""
    audit.ensure_tables(spark, tables)
    rows = spark.sql(f"""
        WITH current_load AS (
            SELECT project_id, ingest_id FROM (
                SELECT project_id, ingest_id,
                       row_number() OVER (PARTITION BY project_id ORDER BY ingested_at DESC) AS rn
                FROM {tables.audit}
                WHERE status = 'loaded' AND {audit.DATASET} = 'expression' AND project_id LIKE 'TCGA-%')
            WHERE rn = 1)
        SELECT c.project_id FROM current_load c
        LEFT ANTI JOIN (SELECT DISTINCT ingest_id FROM {tables.audit} WHERE status LIKE 'gate%') g
          ON g.ingest_id = c.ingest_id
        ORDER BY c.project_id""").collect()
    return [r.project_id for r in rows]


def main() -> None:
    import argparse
    import time

    from ml.data_access import get_spark

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--project", action="append", help="repeatable; default: every load not gated yet")
    args = parser.parse_args()
    spark = get_spark("bronze-gate", principal="svc_ingest")
    if not args.project:
        args.project = pending_gate_projects(spark)
        print(f"{len(args.project)} load(s) not gated yet: {' '.join(args.project) or '-'}", flush=True)
    bad = 0
    for project in args.project:
        started = time.monotonic()
        report = run_bronze_checks(spark, project)
        print(f"{project:12} {'PASSED' if report.passed else 'FAILED'} {time.monotonic() - started:6.1f}s", flush=True)
        for failure in report.failures:
            print(f"    - {failure}", flush=True)
        bad += not report.passed
    spark.stop()
    raise SystemExit(1 if bad else 0)


if __name__ == "__main__":
    main()
