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
memory budget. For each loaded project, run:

```bash
dbt run -s mart_qc_sample --vars '{projects: [TCGA-CHOL]}' --project-dir dbt/omics
```

After every project's QC partition is present, build the shared tables:

```bash
dbt run -s ml_cohort mart_cohort_overview --project-dir dbt/omics
```
