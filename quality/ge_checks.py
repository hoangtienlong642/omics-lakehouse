"""Great Expectations checks for one project's Bronze expression rows.

The loader can pass its Spark DataFrame to ``validate_expression``. Persisting
the verdict in the audit table belongs to the later Bronze integration.
"""

import os

os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")

import great_expectations as gx  # noqa: E402
import great_expectations.expectations as gxe  # noqa: E402


VALUE_MAX = 30.0  # expression is expected to be log2(FPKM-UQ + 1)
BRONZE_COLUMNS = [
    "project_id", "sample_barcode", "gene_id", "value",
    "ingest_id", "source_file", "ingested_at",
]


def expression_suite(project_id: str) -> gx.ExpectationSuite:
    """Define the checks for a single project's expression partition."""
    suite = gx.ExpectationSuite(name="bronze_expression")
    expectations = [
        gxe.ExpectTableColumnsToMatchOrderedList(column_list=BRONZE_COLUMNS),
        *(gxe.ExpectColumnValuesToNotBeNull(column=column)
          for column in ("project_id", "sample_barcode", "gene_id", "value")),
        gxe.ExpectColumnValuesToBeInSet(column="project_id", value_set=[project_id]),
        gxe.ExpectCompoundColumnsToBeUnique(column_list=["sample_barcode", "gene_id"]),
        gxe.ExpectColumnValuesToBeBetween(column="value", min_value=0.0, max_value=VALUE_MAX),
    ]
    for expectation in expectations:
        suite.add_expectation(expectation)
    return suite


def validate_expression(dataframe, project_id: str):
    """Validate a Spark DataFrame and return the GE result with per-check details."""
    context = gx.get_context(mode="ephemeral")
    asset = context.data_sources.add_spark(name="bronze").add_dataframe_asset(name="expression")
    batch = asset.add_batch_definition_whole_dataframe("project").get_batch(
        batch_parameters={"dataframe": dataframe}
    )
    return batch.validate(expression_suite(project_id))
