# dbt Silver and Gold

This project transforms the Bronze expression, clinical, and GENCODE annotation
tables into four Silver models (`dim_gene`, `dim_sample`, `clinical`, and
`expression_long`), then builds three core Gold models through Trino:

1. `mart_qc_sample`: expression summary and QC status per sample.
2. `ml_cohort`: representative tumor samples, with QC exclusions.
3. `mart_cohort_overview`: per-project counts and exclusion reasons.

The Bronze tables (`expression_long`, `clinical_long`, and
`ref_gene_annotation`) must exist before Silver runs. Configure
`TRINO_PASSWORD_DBT` and `TRINO_CA_CERT`
along with the optional host, port, and user variables in `profiles.yml`.

Build shared Silver tables first, then rebuild `expression_long` one project at
a time. Its `delete+insert` strategy replaces that project's partition on rerun:

```bash
dbt run -s dim_gene dim_sample clinical --project-dir dbt/omics --profiles-dir dbt/omics
dbt run -s expression_long --vars '{projects: [TCGA-CHOL]}' --project-dir dbt/omics --profiles-dir dbt/omics
```

Build Gold QC one project at a time to keep the exact median query within
Trino's memory budget. The runner discovers project IDs from Silver, builds
each QC partition, then builds the shared cohort models:

```bash
make gold
```

To rebuild named projects:

```bash
make gold PROJECTS="TCGA-CHOL TCGA-BRCA"
```

The runner expects `dbt` on `PATH`; set `DBT_BIN` to a different executable
when needed. It stops on the first failed dbt command so the shared Gold
models are built only after all requested QC partitions succeed.
