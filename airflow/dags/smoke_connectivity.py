"""Manual DAG: proves Airflow's containers can reach the lakehouse services
(RustFS S3, Polaris, Trino) with the credentials from the compose environment."""
import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

REQUIRED_BUCKETS = {"warehouse", "landing", "mlflow"}


def check_rustfs() -> None:
    import boto3
    from botocore.config import Config

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name=os.environ.get("S3_REGION", "us-east-1"),
        config=Config(s3={"addressing_style": "path"}),
    )
    buckets = {b["Name"] for b in s3.list_buckets()["Buckets"]}
    missing = REQUIRED_BUCKETS - buckets
    if missing:
        raise RuntimeError(f"RustFS is missing buckets: {sorted(missing)}")


def check_polaris() -> None:
    import requests

    resp = requests.post(
        f"{os.environ['POLARIS_URI']}/api/catalog/v1/oauth/tokens",
        data={"grant_type": "client_credentials",
              "client_id": os.environ["POLARIS_CLIENT_ID"],
              "client_secret": os.environ["POLARIS_CLIENT_SECRET"],
              "scope": "PRINCIPAL_ROLE:ALL"},
        timeout=10,
    )
    resp.raise_for_status()
    if "access_token" not in resp.json():
        raise RuntimeError("Polaris answered without an access_token")


def check_trino() -> None:
    import trino

    from trino.auth import BasicAuthentication

    # HTTPS + password (Task 11); the self-signed certificate is checked against TRINO_CA_CERT
    conn = trino.dbapi.connect(host=os.environ.get("TRINO_HOST", "trino"),
                               port=int(os.environ.get("TRINO_PORT", "8443")), http_scheme="https",
                               user="airflow", auth=BasicAuthentication("airflow", os.environ["TRINO_PASSWORD_AIRFLOW"]),
                               verify=os.environ["TRINO_CA_CERT"], catalog="iceberg")
    cur = conn.cursor()
    cur.execute("SELECT 1")
    if cur.fetchall() != [[1]]:
        raise RuntimeError("Trino SELECT 1 returned an unexpected result")


with DAG(
    dag_id="smoke_connectivity",
    description="Manual connectivity check: RustFS, Polaris, Trino",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["smoke"],
) as dag:
    for name, fn in (("check_rustfs", check_rustfs),
                     ("check_polaris", check_polaris),
                     ("check_trino", check_trino)):
        PythonOperator(task_id=name, python_callable=fn)
