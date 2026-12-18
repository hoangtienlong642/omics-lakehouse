-- One Postgres instance, one database per service (metadata only, no omics data).
CREATE DATABASE polaris;
CREATE DATABASE superset;
CREATE DATABASE mlflow;
CREATE DATABASE airflow;  -- airflow-init also creates it if the volume predates this line

-- Polaris relational-jdbc connects with currentSchema=POLARIS_SCHEMA and does
-- not create the schema itself.
\connect polaris
CREATE SCHEMA IF NOT EXISTS polaris_schema;
