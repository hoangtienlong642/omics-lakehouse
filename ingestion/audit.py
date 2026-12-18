"""Ingest bookkeeping tables (namespace `audit`) next to the Bronze table they describe.

    ingest_audit  one row per load attempt: loaded / skipped / failed, with the file hash,
                  the Bronze snapshot it produced and why a load failed
    quarantine    what the loader refused to put in Bronze, and why
"""
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import SparkSession


@dataclass(frozen=True)
class Tables:
    """Fully qualified Spark table names. Tests point these at throw-away tables."""
    bronze: str = "iceberg.bronze.expression_long"
    audit: str = "iceberg.audit.ingest_audit"
    quarantine: str = "iceberg.audit.quarantine"
    annotation: str = "iceberg.bronze.ref_gene_annotation"
    clinical: str = "iceberg.bronze.clinical_long"

    def target(self, dataset: str) -> str:
        """The Bronze table a dataset ('expression' / 'clinical') is loaded into."""
        return {"expression": self.bronze, "clinical": self.clinical}[dataset]


def _create_or_migrate(spark: SparkSession, name: str, columns: str, partitioned: bool, order: str | None,
                       added: dict[str, str], properties: str = "") -> None:
    """Create the table (with its write order) or bring an older one up to date: add the columns
    in `added` it lacks (appended, like the CREATE lists them) and set the write order then."""
    if not spark.catalog.tableExists(name):
        spark.sql(f"CREATE TABLE {name} ({columns}) USING iceberg"
                  f"{' PARTITIONED BY (project_id)' if partitioned else ''}{properties}")
        if order:
            spark.sql(f"ALTER TABLE {name} WRITE LOCALLY ORDERED BY {order}")
        return
    missing = {c: t for c, t in added.items() if c not in spark.table(name).columns}
    if missing:
        spark.sql(f"ALTER TABLE {name} ADD COLUMNS ({', '.join(f'{c} {t}' for c, t in missing.items())})")
        if order:
            spark.sql(f"ALTER TABLE {name} WRITE LOCALLY ORDERED BY {order}")


def ensure_tables(spark: SparkSession, t: Tables) -> None:
    # Bronze is partitioned by project: a reload replaces exactly one partition. Rows are written
    # sorted by gene then sample inside each file ("locally": no shuffle; the default hash
    # distribution would funnel a whole project through one reducer anyway). The sort makes the
    # Parquet min/max statistics prune gene lookups and compresses similar values together.
    _create_or_migrate(
        spark, t.bronze,
        "project_id string, sample_barcode string, gene_id string, value double, "
        "ingest_id string, source_file string, ingested_at timestamp, source_release string",
        partitioned=True, order="gene_id, sample_barcode", added={"source_release": "string"},
        properties=" TBLPROPERTIES ('write.distribution-mode' = 'none')")
    _create_or_migrate(
        spark, t.audit,
        "ingest_id string, project_id string, file string, sha256 string, rows bigint, quarantined bigint, "
        "status string, snapshot_id bigint, message string, ingested_at timestamp, dataset string, "
        "source_release string",
        partitioned=False, order=None, added={"dataset": "string", "source_release": "string"})
    _create_or_migrate(
        spark, t.clinical,
        "project_id string, sample_barcode string, field string, value string, "
        "ingest_id string, source_file string, ingested_at timestamp, source_release string",
        partitioned=True, order="sample_barcode, field", added={"source_release": "string"})
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {t.quarantine} (
        ingest_id string, project_id string, raw_record string, reason string) USING iceberg""")


# Rows written before the `dataset` column existed are expression loads.
DATASET = "coalesce(dataset, 'expression')"


def last_load(spark: SparkSession, t: Tables, project_id: str, dataset: str = "expression"):
    """The newest successful load of this project's dataset (a Row), or None."""
    rows = spark.sql(
        f"SELECT ingest_id, file, sha256, rows FROM {t.audit} WHERE project_id = '{project_id}' "
        f"AND status = 'loaded' AND {DATASET} = '{dataset}' ORDER BY ingested_at DESC LIMIT 1").collect()
    return rows[0] if rows else None


def already_loaded(spark: SparkSession, t: Tables, project_id: str, sha256: str, dataset: str = "expression") -> bool:
    """True when the newest successful load of this project's dataset was this exact file AND
    Bronze still holds that many rows for it (so a deleted or damaged partition is loaded again)."""
    last = last_load(spark, t, project_id, dataset)
    if last is None or last.sha256 != sha256:
        return False
    present = spark.sql(f"SELECT count(*) FROM {t.target(dataset)} WHERE project_id = '{project_id}'").collect()[0][0]
    return present == last.rows


def record(spark: SparkSession, t: Tables, *, ingest_id: str, project_id: str, file: str, sha256: str,
           rows: int, quarantined: int, status: str, snapshot_id: int | None = None, message: str = "",
           dataset: str = "expression", source_release: str | None = None) -> None:
    row = [(ingest_id, project_id, file, sha256, rows, quarantined, status, snapshot_id, message,
            datetime.now(timezone.utc), dataset, source_release)]
    schema = ("ingest_id string, project_id string, file string, sha256 string, rows bigint, quarantined bigint, "
              "status string, snapshot_id bigint, message string, ingested_at timestamp, dataset string, "
              "source_release string")
    spark.createDataFrame(row, schema).writeTo(t.audit).append()
