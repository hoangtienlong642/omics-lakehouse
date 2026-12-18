"""Landing -> Bronze: unpivot one project's wide expression matrix into long rows.

Xena matrices have genes in rows and samples in columns (e.g. 60,660 x 1,226 for BRCA). Bronze
stores one row per (project, sample, gene) with the value exactly as the file had it, plus the
ingest lineage. What cannot be stored faithfully goes to audit.quarantine instead:

    invalid_sample_barcode     a column that is not a 16-char TCGA sample barcode (UUID, truncated...)
    duplicate_sample_column    the same barcode twice in the header (the later ones)
    missing_value / non_numeric / non_finite   a cell that is empty / not a number / NaN or infinite

Judging values (negatives, ranges) is the quality gate's job, not Bronze's.

The matrix is a single gzip stream, so one task reads it. The task streams the file over HTTP
(a presigned URL for s3://, file:// for a local path), which keeps memory flat and needs no
Hadoop S3 connector in the Spark image.
"""
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from ingestion import audit
from ingestion.audit import Tables
from ingestion.download import LandedFile
from ingestion.manifest import DatasetEntry

SAMPLE_BARCODE = re.compile(r"^TCGA-[A-Z0-9]{2}-[A-Z0-9]{4}-\d{2}[A-Z]$")
DEFAULT_MAX_QUARANTINE = 100_000
PRESIGN_SECONDS = 6 * 3600


@dataclass(frozen=True)
class IngestResult:
    ingest_id: str
    rows: int                 # rows written to Bronze by this call (0 when skipped or failed)
    quarantined: int
    status: Literal["loaded", "skipped", "failed"]
    message: str = ""


class LoadFailed(RuntimeError):
    pass


# ------------------------------------------------------------------ reading the source

def _http_url(uri: str) -> str:
    """URL an executor can fetch: presigned for s3://, file:// for a local path."""
    if not uri.startswith("s3://"):
        from pathlib import Path
        return Path(uri.removeprefix("file://")).resolve().as_uri()
    import os
    import boto3
    from botocore.config import Config

    bucket, _, key = uri.removeprefix("s3://").partition("/")
    client = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"], aws_access_key_id=os.environ["S3_ACCESS_KEY"],
                          aws_secret_access_key=os.environ["S3_SECRET_KEY"],
                          region_name=os.environ.get("S3_REGION", "us-east-1"),
                          config=Config(s3={"addressing_style": "path"}))
    return client.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=PRESIGN_SECONDS)


def _read_header(url: str) -> list[str]:
    import gzip
    import urllib.request

    with urllib.request.urlopen(url) as resp, gzip.GzipFile(fileobj=resp) as gz:
        return gz.readline().decode("utf-8").rstrip("\r\n").split("\t")


def _row_reader(url: str, n_cols: int):
    """A function for RDD.mapPartitions that streams the data rows (header skipped). Defined in a
    closure with local imports so it is pickled by value: executors do not have this package."""
    def read(_partition):
        import gzip
        import io
        import urllib.request

        with urllib.request.urlopen(url) as resp, gzip.GzipFile(fileobj=resp) as gz:
            lines = io.TextIOWrapper(gz, encoding="utf-8", newline="")
            next(lines)  # header
            for number, line in enumerate(lines, start=2):
                fields = line.rstrip("\r\n").split("\t")
                if len(fields) != n_cols:
                    raise ValueError(f"line {number} has {len(fields)} fields, the header has {n_cols}")
                yield tuple(f if f != "" else None for f in fields)
    return read


# ------------------------------------------------------------------ transformation

def unpivot_expression(df_wide: DataFrame, gene_col: str, project_id: str) -> DataFrame:
    """Wide (one column per sample) -> long (project_id, sample_barcode, gene_id, value).
    `value` stays the raw string; parsing is a separate, visible step."""
    sample_cols = [c for c in df_wide.columns if c != gene_col]
    cells = F.explode(F.array(*[
        F.struct(F.lit(c).alias("sample_barcode"), F.col(f"`{c}`").alias("value")) for c in sample_cols]))
    return (df_wide.select(F.col(f"`{gene_col}`").alias("gene_id"), cells.alias("cell"))
            .select(F.lit(project_id).alias("project_id"), F.col("cell.sample_barcode"), "gene_id", F.col("cell.value")))


def _with_reason(long_raw: DataFrame) -> DataFrame:
    number = F.expr("try_cast(value AS double)")
    reason = (F.when(F.col("value").isNull(), "missing_value")
              .when(number.isNull(), "non_numeric")
              .when(F.isnan(number) | number.isin(float("inf"), float("-inf")), "non_finite"))
    return long_raw.withColumn("number", number).withColumn("reason", reason)


def _classify_columns(header: list[str]) -> tuple[list[int], list[tuple[str, str]]]:
    """-> (indexes of sample columns to load, [(raw column name, reason)] for those refused)."""
    keep, refused, seen = [], [], set()
    for i, name in enumerate(header[1:], start=1):
        if not SAMPLE_BARCODE.match(name):
            refused.append((name, "invalid_sample_barcode"))
        elif name in seen:
            refused.append((name, "duplicate_sample_column"))
        else:
            seen.add(name)
            keep.append(i)
    return keep, refused


def _last_snapshot(spark: SparkSession, table: str) -> tuple[int, int]:
    row = spark.sql(f"SELECT snapshot_id, CAST(summary['added-records'] AS bigint) AS added FROM {table}.snapshots "
                    "ORDER BY committed_at DESC LIMIT 1").collect()[0]
    return row.snapshot_id, row.added or 0


# ------------------------------------------------------------------ the load

def load_expression(spark: SparkSession, landed: LandedFile, entry: DatasetEntry, *,
                    tables: Tables = Tables(), max_quarantine: int = DEFAULT_MAX_QUARANTINE,
                    force: bool = False) -> IngestResult:
    """Load one project's matrix into Bronze, replacing that project's partition.

    Skipped (and audited as such) when this exact file is already loaded, unless `force` (e.g. after
    a schema change that the existing rows do not have yet). A file with more than
    `max_quarantine` unusable cells is not loaded at all: that is a broken file, not dirty data.
    Never raises for a bad file; the audit row and the returned status say what happened.
    """
    project, ingest_id = entry.project_id, uuid.uuid4().hex
    audit.ensure_tables(spark, tables)
    common = dict(ingest_id=ingest_id, project_id=project, file=landed.uri, sha256=landed.sha256,
                  source_release=entry.dataset_version)

    if not force and audit.already_loaded(spark, tables, project, landed.sha256):
        audit.record(spark, tables, rows=0, quarantined=0, status="skipped", message="same file already loaded", **common)
        return IngestResult(ingest_id, 0, 0, "skipped", "same file already loaded")

    try:
        url = _http_url(landed.uri)
        header = _read_header(url)
        keep, refused_columns = _classify_columns(header)
        if not keep:
            raise LoadFailed("no valid TCGA sample barcode among the columns")

        schema = StructType([StructField(f"c{i}", StringType(), True) for i in range(len(header))])
        raw = spark.createDataFrame(spark.sparkContext.parallelize([0], 1).mapPartitions(_row_reader(url, len(header))),
                                    schema, verifySchema=False)
        wide = raw.select(F.col("c0").alias(header[0]), *[F.col(f"c{i}").alias(header[i]) for i in keep])
        parsed = _with_reason(unpivot_expression(wide, header[0], project))
        bad = parsed.where("reason IS NOT NULL")

        n_bad = bad.count()
        if n_bad > max_quarantine:
            raise LoadFailed(f"{n_bad} unusable cells exceed max_quarantine={max_quarantine}")

        loaded_at = datetime.now(timezone.utc)
        good = (parsed.where("reason IS NULL")
                .select("project_id", "sample_barcode", "gene_id", F.col("number").alias("value"),
                        F.lit(ingest_id).alias("ingest_id"), F.lit(landed.uri).alias("source_file"),
                        F.lit(loaded_at).alias("ingested_at"), F.lit(entry.dataset_version).alias("source_release")))
        good.writeTo(tables.bronze).overwritePartitions()
        snapshot_id, rows = _last_snapshot(spark, tables.bronze)

        quarantine_schema = "ingest_id string, project_id string, raw_record string, reason string"
        if refused_columns:
            spark.createDataFrame([Row(ingest_id, project, name, why) for name, why in refused_columns],
                                  quarantine_schema).writeTo(tables.quarantine).append()
        if n_bad:
            (bad.select(F.lit(ingest_id).alias("ingest_id"), "project_id",
                        F.to_json(F.struct("gene_id", "sample_barcode", "value")).alias("raw_record"), "reason")
             .writeTo(tables.quarantine).append())
        quarantined = n_bad + len(refused_columns)
        audit.record(spark, tables, rows=rows, quarantined=quarantined, status="loaded", snapshot_id=snapshot_id,
                     **common)
        return IngestResult(ingest_id, rows, quarantined, "loaded")
    except Exception as exc:  # noqa: BLE001 - the audit row is the error report
        message = f"{type(exc).__name__}: {exc}"[:1000]
        audit.record(spark, tables, rows=0, quarantined=0, status="failed", message=message, **common)
        return IngestResult(ingest_id, 0, 0, "failed", message)


def _read_clinical(url: str) -> tuple[list[str], list[list[str]]]:
    """Clinical matrices are small (at most ~1.3k rows): parsed in the driver."""
    import gzip
    import urllib.request

    with urllib.request.urlopen(url) as resp, gzip.open(resp, "rt", encoding="utf-8", newline="") as text:
        lines = [line.rstrip("\r\n") for line in text if line.strip()]
    header = lines[0].split("\t")
    rows = []
    for number, line in enumerate(lines[1:], start=2):
        fields = line.split("\t")
        if len(fields) != len(header):
            raise LoadFailed(f"clinical line {number} has {len(fields)} fields, the header has {len(header)}")
        rows.append(fields)
    return header, rows


def load_clinical(spark: SparkSession, landed: LandedFile, entry: DatasetEntry, *,
                  tables: Tables = Tables(), force: bool = False) -> IngestResult:
    """One project's clinical matrix (one row per sample, columns vary by project) -> Bronze long
    rows (project_id, sample_barcode, field, value), one per non-empty cell, values kept as text.
    Rows whose sample is not a TCGA sample barcode, or repeat an earlier sample, are quarantined.
    Same skip / replace-the-partition / audit behaviour as load_expression."""
    project, ingest_id = entry.project_id, uuid.uuid4().hex
    audit.ensure_tables(spark, tables)
    common = dict(ingest_id=ingest_id, project_id=project, file=landed.uri, sha256=landed.sha256, dataset="clinical",
                  source_release=entry.dataset_version)

    if not force and audit.already_loaded(spark, tables, project, landed.sha256, dataset="clinical"):
        audit.record(spark, tables, rows=0, quarantined=0, status="skipped", message="same file already loaded", **common)
        return IngestResult(ingest_id, 0, 0, "skipped", "same file already loaded")
    try:
        header, rows = _read_clinical(_http_url(landed.uri))
        cells, refused, seen = [], [], set()
        for fields in rows:
            sample = fields[0]
            if not SAMPLE_BARCODE.match(sample):
                refused.append(("\t".join(fields)[:2000], "invalid_sample_barcode"))
            elif sample in seen:
                refused.append(("\t".join(fields)[:2000], "duplicate_sample_row"))
            else:
                seen.add(sample)
                cells += [(project, sample, name, value) for name, value in zip(header[1:], fields[1:]) if value != ""]
        if not cells:
            raise LoadFailed("no clinical value for any valid sample")

        loaded_at = datetime.now(timezone.utc)
        (spark.createDataFrame(cells, "project_id string, sample_barcode string, field string, value string")
         .select("*", F.lit(ingest_id).alias("ingest_id"), F.lit(landed.uri).alias("source_file"),
                 F.lit(loaded_at).alias("ingested_at"), F.lit(entry.dataset_version).alias("source_release"))
         .writeTo(tables.clinical).overwritePartitions())
        snapshot_id, written = _last_snapshot(spark, tables.clinical)
        if refused:
            spark.createDataFrame([Row(ingest_id, project, raw, why) for raw, why in refused],
                                  "ingest_id string, project_id string, raw_record string, reason string"
                                  ).writeTo(tables.quarantine).append()
        audit.record(spark, tables, rows=written, quarantined=len(refused), status="loaded", snapshot_id=snapshot_id,
                     **common)
        return IngestResult(ingest_id, written, len(refused), "loaded")
    except Exception as exc:  # noqa: BLE001 - the audit row is the error report
        message = f"{type(exc).__name__}: {exc}"[:1000]
        audit.record(spark, tables, rows=0, quarantined=0, status="failed", message=message, **common)
        return IngestResult(ingest_id, 0, 0, "failed", message)


def tag_release(spark: SparkSession, table: str, release: str, move: bool = False) -> None:
    """Name the table's current snapshot after a source release (e.g. `gdc-dr40`), so it can be read
    back with `FOR VERSION AS OF 'gdc-dr40'` (Trino) / `VERSION AS OF` (Spark) and survives snapshot
    expiry. A release tag is history: an existing tag is never moved unless `move=True` (otherwise
    loading a newer file, e.g. the demo release, would silently re-point the old release's tag)."""
    verb = "CREATE OR REPLACE TAG" if move else "CREATE TAG IF NOT EXISTS"
    spark.sql(f"ALTER TABLE {table} {verb} `{release}`")


def main() -> None:
    """Load expression and clinical matrices from landing into Bronze, one project at a time.

        python -m ingestion.bronze_loader --landing s3://landing --project TCGA-CHOL
        python -m ingestion.bronze_loader --landing s3://landing --all
    """
    import argparse
    import time
    from pathlib import Path

    from ingestion.download import download
    from ingestion.manifest import load_manifest
    from ml.data_access import get_spark

    parser = argparse.ArgumentParser(description=main.__doc__.split("\n\n")[0])
    parser.add_argument("--manifest", default=str(Path(__file__).with_name("manifest.yaml")))
    parser.add_argument("--landing", required=True)
    parser.add_argument("--project", action="append", default=[], help="repeatable, e.g. TCGA-CHOL")
    parser.add_argument("--all", action="store_true", help="every project of the manifest")
    parser.add_argument("--dataset", choices=["expression", "clinical"], action="append",
                        help="repeatable; default both")
    parser.add_argument("--force", action="store_true", help="reload files even if already loaded")
    args = parser.parse_args()
    if bool(args.project) == args.all:
        raise SystemExit("give --project (one or more) or --all")

    datasets = args.dataset or ["expression", "clinical"]
    manifest = Path(args.manifest)
    entries = [e for e in load_manifest(manifest, overlay=manifest.with_name("manifest.local.yaml"))
               if e.kind in datasets]
    if args.project:
        entries = [e for e in entries if e.project_id in args.project]
        if len(entries) != len(set(args.project)) * len(datasets):
            raise SystemExit(f"--project matched {len(entries)} manifest entries, expected "
                             f"{len(set(args.project)) * len(datasets)}")
    loaders = {"expression": load_expression, "clinical": load_clinical}

    spark = get_spark("bronze-loader", principal="svc_ingest")
    failed = 0
    for entry in entries:
        landed = download(entry, args.landing)  # pinned and already landed: no network
        started = time.monotonic()
        result = loaders[entry.kind](spark, landed, entry, force=args.force)
        print(f"{entry.project_id:12} {entry.kind:10} {result.status:8} rows={result.rows:>12,} quarantined={result.quarantined:>6} "
              f"{time.monotonic() - started:7.1f}s {result.message}", flush=True)
        failed += result.status == "failed"
    if args.all and not failed:
        # a complete release is in Bronze: name the snapshot after it (one release per dataset)
        tables = Tables()
        for kind in datasets:
            releases = {e.dataset_version for e in entries if e.kind == kind}
            for release in releases:
                tag_release(spark, tables.target(kind), release)
                print(f"tagged {tables.target(kind)} as {release}", flush=True)
    spark.stop()
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
