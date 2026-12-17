"""ML results back into Iceberg (namespace `ml`, written by svc_ml) so dbt builds Gold marts on them
and Superset shows them. Each table says which run and which Silver snapshot produced it (BQ-12)."""
from datetime import datetime, timezone

import pandas as pd

ML_TABLES = {
    "runs": "iceberg.ml.ml_runs",
    "class_metrics": "iceberg.ml.ml_class_metrics",
    "confusion": "iceberg.ml.ml_confusion",
    "selected_features": "iceberg.ml.ml_selected_features",
    "predictions": "iceberg.ml.ml_predictions",
    "feature_importance": "iceberg.ml.ml_feature_importance",
}
_SCHEMAS = {
    "runs": "run_id string, run_name string, tier string, split string, model string, selector string, k int, "
            "n_splits int, seed int, silver_snapshot_id bigint, cohort_snapshot_id bigint, code_version string, "
            "n_samples int, n_classes int, accuracy double, accuracy_std double, balanced_accuracy double, "
            "balanced_accuracy_std double, macro_f1 double, macro_f1_std double, roc_auc_ovr double, "
            "stability_jaccard double, fit_seconds double, created_at timestamp",
    "class_metrics": "run_id string, project_id string, precision double, recall double, f1 double, support int",
    "confusion": "run_id string, true_project string, predicted_project string, n int",
    "selected_features": "run_id string, fold int, seed int, method string, gene_id string",
    "predictions": "run_id string, fold int, sample_id string, true_project string, predicted_project string, "
                   "probability double",
    "feature_importance": "run_id string, project_id string, gene_id string, importance double, rank int",
}


def _arrow_type(ddl: str):
    import pyarrow as pa

    return {"string": pa.string(), "int": pa.int32(), "bigint": pa.int64(), "double": pa.float64(),
            "timestamp": pa.timestamp("us", tz="UTC")}[ddl]


def write_ml_tables(*, run: dict, class_metrics: pd.DataFrame, confusion: pd.DataFrame, selections: pd.DataFrame,
                    predictions: pd.DataFrame, importance: pd.DataFrame | None = None, tables: dict | None = None,
                    principal: str = "svc_ml") -> None:
    """One experiment run into the `ml` tables through PyIceberg (no JVM): rows of the same run_id
    are replaced (one commit per table), other runs are kept, so Gold can compare runs over time."""
    import pyarrow as pa
    from pyiceberg.expressions import EqualTo

    from ml.catalog import rest_catalog

    catalog = rest_catalog(principal)
    t = {**ML_TABLES, **(tables or {})}
    run_id = run["run_id"]
    frames = {
        "runs": pd.DataFrame([{**run, "created_at": datetime.now(timezone.utc)}]),
        "class_metrics": class_metrics.assign(run_id=run_id),
        "confusion": confusion.assign(run_id=run_id),
        "selected_features": selections.assign(run_id=run_id),
        "predictions": predictions.assign(run_id=run_id),
    }
    if importance is not None:
        frames["feature_importance"] = importance.assign(run_id=run_id)
    for key, frame in frames.items():
        fields = [c.split() for c in _SCHEMAS[key].split(", ")]
        identifier = t[key].removeprefix("iceberg.")
        if catalog.table_exists(identifier):
            table = catalog.load_table(identifier)
            schema = table.schema().as_arrow()
        else:
            schema = pa.schema([pa.field(name, _arrow_type(ddl)) for name, ddl in fields])
            table = catalog.create_table(identifier, schema=schema)
            schema = table.schema().as_arrow()
        data = pa.Table.from_pandas(frame[[name for name, _ in fields]], schema=schema, preserve_index=False)
        table.overwrite(data, overwrite_filter=EqualTo("run_id", run_id))
