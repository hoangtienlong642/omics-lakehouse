# Airflow 2.x (keeps the `webserver` service) with everything pipeline tasks need:
# JDK 17 + PySpark + Iceberg jars (ingestion/ML), Trino / PyIceberg / S3 clients,
# scikit-learn, MLflow client, Great Expectations, and dbt-trino in its own venv.
#
# Keep the library set in step with infra/tools/Dockerfile: both images run
# the same project code (ingestion/, ml/, dbt/).
ARG AIRFLOW_VERSION=2.11.2
FROM apache/airflow:${AIRFLOW_VERSION}-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
 && rm -rf /var/lib/apt/lists/*

USER airflow
ARG AIRFLOW_VERSION=2.11.2
ARG ICEBERG_VERSION=1.12.0

# dbt pins (protobuf, jinja2, ...) clash with Airflow's constraints, so dbt lives
# in its own venv; DAGs call /home/airflow/dbt-venv/bin/dbt.
RUN uv venv /home/airflow/dbt-venv \
 && uv pip install --python /home/airflow/dbt-venv/bin/python dbt-trino==1.12.0

# Everything else shares Airflow's environment, resolved against its constraints file.
# (uv ships with the base image; it resolves in seconds where pip backtracks for minutes.)
# Airflow's constraints pin pyspark 4.x (apache-spark provider); our Iceberg runtime
# jar targets Spark 3.5, so pyspark/py4j are dropped from the constraints; pyiceberg and scikit-learn too
# (pinned 0.11.1 / 1.8.0 there, unused by Airflow itself; the project code needs the tools image's versions).
RUN curl -fsSL "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt" \
      | grep -viE '^(pyspark|py4j|pyiceberg|scikit-learn)==' > /tmp/constraints.txt \
 && uv pip install --python /home/airflow/.local/bin/python "apache-airflow==${AIRFLOW_VERSION}" --constraint /tmp/constraints.txt \
      pyspark==3.5.9 trino boto3 requests python-dotenv \
      pandas pyarrow scikit-learn==1.9.1 pyiceberg==0.12.0 mlflow-skinny==3.18.0 great-expectations==1.25.0 pytest
# (same versions as infra/tools/Dockerfile, so a run from Airflow and a run from `make` give the same models)

RUN JARS=$(python -c "import os,pyspark;print(os.path.join(os.path.dirname(pyspark.__file__),'jars'))") \
 && M=https://repo1.maven.org/maven2/org/apache/iceberg \
 && curl -fsSL -o $JARS/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
      $M/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
 && curl -fsSL -o $JARS/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
      $M/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar

# Project code is bind-mounted at /opt/airflow/project (see docker-compose.yml).
ENV PYTHONPATH=/opt/airflow/project \
    DBT_PROFILES_DIR=/opt/airflow/project/dbt/omics \
    DBT_BIN=/home/airflow/dbt-venv/bin/dbt
