# One toolbox image for everything that is not a long-running service:
# PySpark (local mode) + Iceberg jars, dbt-trino, PyIceberg, test deps.
# Host Java (27) is incompatible with Spark 3.5, so all Spark work runs here.
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps make \
 && rm -rf /var/lib/apt/lists/*

ARG ICEBERG_VERSION=1.12.0
RUN pip install --no-cache-dir \
    pyspark==3.5.9 dbt-trino==1.12.0 trino==0.340.0 pyiceberg==0.12.0 \
    boto3 requests python-dotenv pytest pandas pyarrow

# Data-quality gate (Task 6). Resolves cleanly next to the pinned pyspark 3.5.9.
RUN pip install --no-cache-dir great-expectations==1.25.0

# Machine learning (Task 10+): PCA, models, metrics.
RUN pip install --no-cache-dir scikit-learn==1.9.1

# Trino password file (Task 11): bcrypt hashes for the file password authenticator.
RUN pip install --no-cache-dir bcrypt==5.0.0

# MLflow tracking client (Task 12); the server runs in its own image (infra/mlflow).
RUN pip install --no-cache-dir mlflow-skinny==3.18.0

RUN JARS=$(python -c "import os,pyspark;print(os.path.join(os.path.dirname(pyspark.__file__),'jars'))") \
 && M=https://repo1.maven.org/maven2/org/apache/iceberg \
 && curl -fsSL -o $JARS/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
      $M/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
 && curl -fsSL -o $JARS/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
      $M/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar

ENV PYTHONPATH=/app DBT_PROFILES_DIR=/app/dbt/omics
WORKDIR /app
