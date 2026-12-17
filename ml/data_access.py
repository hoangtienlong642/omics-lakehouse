"""Spark access to the Iceberg lakehouse (Polaris REST catalog on RustFS).

Credentials come from the environment (POLARIS_CLIENT_ID / POLARIS_CLIENT_SECRET)
so each service can run Spark under its own Polaris principal.
"""
import os
import socket

from pyspark.sql import SparkSession

CATALOG = "iceberg"          # Spark catalog name (tables are iceberg.<ns>.<table>)
POLARIS_CATALOG = "omics"    # catalog name inside Polaris (the REST `warehouse`)


def _cluster_conf(builder: SparkSession.Builder) -> SparkSession.Builder:
    """Settings for client-mode drivers talking to the standalone cluster
    (executors must be able to connect back to this container)."""
    return (
        builder
        .config("spark.driver.host", socket.gethostbyname(socket.gethostname()))
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.executor.memory", os.environ.get("SPARK_EXECUTOR_MEMORY", "1g"))
        .config("spark.executor.cores", os.environ.get("SPARK_EXECUTOR_CORES", "2"))
        .config("spark.cores.max", os.environ.get("SPARK_CORES_MAX", "4"))
        .config("spark.pyspark.python", "python3")
    )


def _polaris_credential(principal: str | None) -> str:
    """`principal` is a service name such as "svc_ml" (credentials in POLARIS_SVC_ML_*);
    None means the admin credentials, used by tests and the bootstrap only."""
    key = "POLARIS" if principal is None else f"POLARIS_{principal.upper()}"
    return f"{os.environ[f'{key}_CLIENT_ID']}:{os.environ[f'{key}_CLIENT_SECRET']}"


def get_spark(app: str, principal: str | None = None) -> SparkSession:
    """SPARK_MASTER=spark://... uses the standalone cluster; the default local[2]
    keeps unit tests and cluster-less runs working. Pass principal="svc_ingest" /
    "svc_ml" so the job runs with that service's least-privilege Polaris identity."""
    c = CATALOG
    master = os.environ.get("SPARK_MASTER", "local[2]")
    builder = SparkSession.builder.appName(app).master(master)
    if master.startswith("spark://"):
        builder = _cluster_conf(builder)
    return (
        builder
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{c}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{c}.type", "rest")
        .config(f"spark.sql.catalog.{c}.uri", f"{os.environ['POLARIS_URI']}/api/catalog")
        .config(f"spark.sql.catalog.{c}.warehouse", POLARIS_CATALOG)
        .config(f"spark.sql.catalog.{c}.credential", _polaris_credential(principal))
        .config(f"spark.sql.catalog.{c}.scope", "PRINCIPAL_ROLE:ALL")
        .config(f"spark.sql.catalog.{c}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{c}.s3.endpoint", os.environ["S3_ENDPOINT"])
        .config(f"spark.sql.catalog.{c}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{c}.s3.access-key-id", os.environ["S3_ACCESS_KEY"])
        .config(f"spark.sql.catalog.{c}.s3.secret-access-key", os.environ["S3_SECRET_KEY"])
        .config(f"spark.sql.catalog.{c}.client.region", os.environ.get("S3_REGION", "us-east-1"))
        .getOrCreate()
    )


SILVER = f"{CATALOG}.silver"


def read_table(spark: SparkSession, table: str, snapshot_id: int | None = None):
    """Read an Iceberg table, optionally at a snapshot (time travel). Works for tables written by
    Trino too: with Iceberg < 1.12 the vectorized reader rejected Trino's DELTA_LENGTH_BYTE_ARRAY
    strings, so keep Spark's Iceberg on the version Trino bundles (tests/test_versions.py)."""
    reader = spark.read.format("iceberg")
    if snapshot_id is not None:
        reader = reader.option("snapshot-id", snapshot_id)
    return reader.load(table)


def current_snapshot_id(spark: SparkSession, table: str) -> int:
    return spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").collect()[0][0]


GOLD = f"{CATALOG}.gold"


def load_modeling_matrix(spark: SparkSession, snapshot_id: int | None, top_variance: int = 5000,
                         projects: list[str] | None = None):
    """(X, meta) for the ML cohort: gold.ml_cohort WHERE in_cohort (representative tumor samples,
    BR-01/BR-03, minus QC-flagged ones; the cohort is defined there, once).

    X: samples x the `top_variance` most variable protein-coding genes of silver.expression_long
    (variance over the cohort; ties broken by gene id), float32, index sample_id, columns gene ids sorted.
    meta: participant_id, project_id, tss, sample_type_code, vial, year_of_diagnosis, diagnosis_era,
    same index. No plate/center: Xena data has none (domain doc section 11).
    `snapshot_id` None = current expression snapshot; meta.attrs holds the snapshots actually read
    ("snapshot_id" for silver.expression_long, "cohort_snapshot_id" for gold.ml_cohort) for lineage.

    Heavy work stays in Spark: per-gene variance, then one array of values per sample (collected
    through Arrow), so the driver only ever holds the final matrix.
    """
    import numpy as np
    import pandas as pd
    from pyspark.sql import functions as F

    expression_table, cohort_table = f"{SILVER}.expression_long", f"{GOLD}.ml_cohort"
    snapshot = snapshot_id or current_snapshot_id(spark, expression_table)
    cohort_snapshot = current_snapshot_id(spark, cohort_table)
    expression = read_table(spark, expression_table, snapshot)
    cohort = (read_table(spark, cohort_table, cohort_snapshot).where("in_cohort")
              .select("sample_id", "participant_id", "project_id", "tss", "sample_type_code", "vial",
                      "year_of_diagnosis", "diagnosis_era"))
    if projects:
        cohort = cohort.where(F.col("project_id").isin(projects))
        expression = expression.where(F.col("project_id").isin(projects))
    meta_df = cohort.toPandas().set_index("sample_id").sort_index()

    selected = expression.join(F.broadcast(cohort.select("sample_id")), "sample_id")
    top = (selected.groupBy("gene_id").agg(F.var_samp("value").alias("variance"))
           .orderBy(F.desc("variance"), "gene_id").limit(top_variance))
    genes = sorted(r.gene_id for r in top.collect())
    rows = (selected.join(F.broadcast(spark.createDataFrame([(g,) for g in genes], "gene_id string")), "gene_id")
            .groupBy("sample_id")
            .agg(F.transform(F.sort_array(F.collect_list(F.struct("gene_id", "value"))), lambda x: x["value"])
                 .alias("values")))
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    collected = rows.toPandas().set_index("sample_id").sort_index()
    lengths = collected["values"].map(len)
    if (lengths != len(genes)).any():
        raise ValueError(f"{int((lengths != len(genes)).sum())} samples lack some of the {len(genes)} genes")
    if len(collected) != len(meta_df):
        raise ValueError(f"{len(meta_df) - len(collected)} cohort samples have no expression rows")
    X = pd.DataFrame(np.vstack(collected["values"].to_numpy()).astype(np.float32), index=collected.index, columns=genes)
    meta = meta_df.loc[X.index].copy()
    meta.attrs["snapshot_id"] = int(snapshot)
    meta.attrs["cohort_snapshot_id"] = int(cohort_snapshot)
    return X, meta
