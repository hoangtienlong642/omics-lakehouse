# Spark standalone node. One image, two roles chosen by SPARK_WORKLOAD (master | worker).
#
# Spark comes from the PyPI `pyspark` wheel, not from a tarball on archive.apache.org:
#  - the wheel ships the same Spark build (jars, bin/spark-class, Master/Worker classes),
#  - it is the exact artifact the submitting clients (infra/tools, infra/airflow) use,
#  - PyPI/Maven Central are fast; archive.apache.org throttles to ~35 KB/s (383 MB = hours)
#    and current mirrors no longer carry 3.5.9.
# Keep versions in step with the clients: Spark 3.5.9, Python 3.11, JDK 17, Iceberg 1.12.0 (same as Trino 484 and Polaris 1.9.0).
FROM python:3.11-slim-bookworm

ARG SPARK_VERSION=3.5.9
ARG ICEBERG_VERSION=1.12.0

# JRE only (no JDK/compilers); procps because Spark's scripts call `ps`.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
 && rm -rf /var/lib/apt/lists/*

# Arch-independent JAVA_HOME (the path differs on arm64 vs amd64 hosts).
RUN ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

# Spark + the Python packages executors need (pandas/Arrow for pandas UDFs).
RUN pip install --no-cache-dir "pyspark==${SPARK_VERSION}" numpy pandas pyarrow \
 && ln -s "$(python -c 'import os,pyspark;print(os.path.dirname(pyspark.__file__))')" /opt/spark

# Executors need the Iceberg classes too (tables are read/written from executors).
RUN M=https://repo1.maven.org/maven2/org/apache/iceberg \
 && curl -fsSL -o /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
      ${M}/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
 && curl -fsSL -o /opt/spark/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
      ${M}/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar

# Run as a non-root user (uid 185 is the Spark convention). Spark itself stays read-only;
# logs and executor scratch space live in their own writable directories.
RUN useradd --uid 185 --create-home --shell /bin/bash spark \
 && mkdir -p /opt/spark-logs /opt/spark-work \
 && chown spark:spark /opt/spark-logs /opt/spark-work
USER spark

ENV SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:${PATH}" \
    PYSPARK_PYTHON=python3 \
    SPARK_LOG_DIR=/opt/spark-logs \
    SPARK_WORKER_DIR=/opt/spark-work \
    SPARK_MASTER_HOST=spark-master \
    SPARK_MASTER_PORT=7077
WORKDIR /opt/spark-work

COPY --chmod=0755 start-spark.sh /start-spark.sh
ENTRYPOINT ["/start-spark.sh"]
