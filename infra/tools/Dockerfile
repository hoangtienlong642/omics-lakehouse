# One toolbox image for everything that is not a long-running service: Pyspark, Trino dbt
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps make \
 && rm -rf /var/lib/apt/lists/*


ARG ICEBERG_VERSION=1.12.0
RUN pip install --no-cache-dir \
    pyspark==3.5.9 dbt-trino==1.12.0 trino==0.340.0 pyiceberg==0.12.0 \
    boto3 requests python-dotenv pytest pandas pyarrow great-expectations==1.25.0
