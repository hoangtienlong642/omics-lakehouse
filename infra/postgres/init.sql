-- One Postgres instance, one database per service (metadata only, no omics data).
CREATE DATABASE polaris;
CREATE DATABASE mlflow;


-- Polaris relational-jdbc connects with currentSchema=POLARIS_SCHEMA and does
-- not create the schema itself.
\connect polaris
CREATE SCHEMA IF NOT EXISTS polaris_schema;
