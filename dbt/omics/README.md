# dbt Gold

This project reads the existing `iceberg.silver` tables and writes three core
Gold models through Trino:

1. `mart_qc_sample`: expression summary and QC status per sample.
2. `ml_cohort`: representative tumor samples, with QC exclusions.
3. `mart_cohort_overview`: per-project counts and exclusion reasons.

The Silver tables (`dim_sample`, `expression_long`, and `clinical`) must exist
before these models run. Configure `TRINO_PASSWORD_DBT` and `TRINO_CA_CERT`
along with the optional host, port, and user variables in `profiles.yml`.

Build QC one project at a time to keep the exact median query within Trino's
memory budget. The runner discovers project IDs from Silver, builds each QC
partition, then builds the shared cohort models:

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
