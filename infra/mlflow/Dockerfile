# MLflow tracking server (Task 12): runs/params/metrics in Postgres, artifacts in RustFS (bucket
# `mlflow`) proxied by the server itself, so clients never need S3 credentials.
FROM python:3.11-slim-bookworm
RUN pip install --no-cache-dir mlflow==3.18.0 psycopg2-binary==2.9.13 boto3==1.44.13 \
 && useradd --create-home --uid 1000 mlflow
USER mlflow
WORKDIR /home/mlflow
EXPOSE 5000
