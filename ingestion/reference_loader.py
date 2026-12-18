"""Reference data for Silver: GENCODE gene annotation (GTF) -> bronze.ref_gene_annotation.

The Xena probemap has no gene_type column, so the official GENCODE v36 GTF is the source for
`gene_type` (protein_coding, lncRNA, ...) and the HGNC symbol. Only `gene` features are kept
(~60k of ~3M lines). ids stay exactly as GENCODE writes them (versioned, `_PAR_Y` twins
included) so they join to the Bronze matrices byte for byte; stripping versions and choosing
between the X and Y copy of a pseudoautosomal gene is a Silver (dbt) decision.
"""
import gzip
import re
import urllib.request
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ingestion import audit
from ingestion.audit import Tables
from ingestion.bronze_loader import _http_url
from ingestion.download import LandedFile

_ATTRIBUTE = re.compile(r'(\w+) "([^"]*)"')
SCHEMA = "ensembl_id_versioned string, hgnc_symbol string, gene_type string, hgnc_id string, source_file string"


def parse_gene_lines(lines) -> list[tuple]:
    genes = []
    for raw in lines:
        if raw.startswith("#"):
            continue
        fields = raw.rstrip("\n").split("\t")
        if len(fields) != 9 or fields[2] != "gene":
            continue
        attrs = dict(_ATTRIBUTE.findall(fields[8]))
        genes.append((attrs["gene_id"], attrs.get("gene_name"), attrs.get("gene_type"), attrs.get("hgnc_id")))
    return genes


def load_gene_annotation(spark: SparkSession, landed: LandedFile, *, tables: Tables = Tables()) -> int:
    """Replace bronze.ref_gene_annotation with the gene rows of this GTF; returns the row count."""
    with urllib.request.urlopen(_http_url(landed.uri)) as resp, gzip.open(resp, "rt", encoding="utf-8") as text:
        genes = parse_gene_lines(text)
    if not genes:
        raise ValueError(f"no gene features in {landed.uri}")
    audit.ensure_tables(spark, tables)
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {tables.annotation} (ensembl_id_versioned string, hgnc_symbol string,
        gene_type string, hgnc_id string, source_file string) USING iceberg""")
    df = spark.createDataFrame([(*g, landed.uri) for g in genes], SCHEMA)
    df.writeTo(tables.annotation).overwrite(F.lit(True))  # full replace: the annotation is one versioned release
    audit.record(spark, tables, ingest_id=uuid.uuid4().hex, project_id="reference:gene_annotation", file=landed.uri,
                 sha256=landed.sha256, rows=len(genes), quarantined=0, status="loaded",
                 dataset="annotation")
    return len(genes)
