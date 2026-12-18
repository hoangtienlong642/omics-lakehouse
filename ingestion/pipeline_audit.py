"""Pipeline run log (Task 16): one row per pipeline task attempt in audit.pipeline_runs, written by
the Airflow callbacks so Data Health can show when the pipeline last ran and what failed.

PyIceberg, not Spark: a callback must be light (no JVM). Runs as svc_ingest, which owns `audit`.
"""
import os
from datetime import datetime, timezone

import pyarrow as pa

TABLE = "audit.pipeline_runs"
SCHEMA = pa.schema([
    ("dag_run_id", pa.string()), ("task_id", pa.string()), ("status", pa.string()),
    ("started_at", pa.timestamp("us", tz="UTC")), ("ended_at", pa.timestamp("us", tz="UTC")),
    ("duration_s", pa.float64()), ("message", pa.string()), ("recorded_at", pa.timestamp("us", tz="UTC")),
    ("dag_id", pa.string()), ("project_id", pa.string()),      # added when the pipeline became 3 DAGs
])


def _catalog():
    from ml.catalog import rest_catalog

    return rest_catalog("svc_ingest")


def record_task(dag_run_id: str, task_id: str, status: str, started_at: datetime | None, ended_at: datetime | None,
                message: str = "", table: str = TABLE, dag_id: str | None = None, project_id: str | None = None) -> None:
    started_at = started_at or datetime.now(timezone.utc)
    ended_at = ended_at or datetime.now(timezone.utc)
    iceberg = _catalog().create_table_if_not_exists(table, schema=SCHEMA)
    missing = [f for f in SCHEMA if f.name not in {c.name for c in iceberg.schema().fields}]
    if missing:                                    # tables created before dag_id/project_id existed
        from pyiceberg.types import StringType

        with iceberg.update_schema() as update:
            for field in missing:
                update.add_column(field.name, StringType())
        iceberg = iceberg.refresh()
    row = pa.Table.from_pylist([{
        "dag_run_id": dag_run_id, "task_id": task_id, "status": status, "started_at": started_at,
        "ended_at": ended_at, "duration_s": round((ended_at - started_at).total_seconds(), 3),
        "message": (message or "")[:2000], "recorded_at": datetime.now(timezone.utc),
        "dag_id": dag_id, "project_id": project_id}], schema=iceberg.schema().as_arrow())
    iceberg.append(row)
