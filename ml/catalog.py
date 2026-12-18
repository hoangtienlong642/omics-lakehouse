"""PyIceberg access to the Polaris catalog as a service principal, for light writers that should not
start a JVM (Airflow callbacks, ML result write-back). Static S3 keys, no credential vending."""
import os


def rest_catalog(principal: str):
    """`principal` = "svc_ingest" / "svc_ml" (credentials POLARIS_<PRINCIPAL>_CLIENT_ID/SECRET)."""
    from pyiceberg.catalog.rest import RestCatalog

    key = f"POLARIS_{principal.upper()}"
    return RestCatalog(
        "omics", uri=f"{os.environ['POLARIS_URI']}/api/catalog", warehouse="omics",
        credential=f"{os.environ[f'{key}_CLIENT_ID']}:{os.environ[f'{key}_CLIENT_SECRET']}",
        scope="PRINCIPAL_ROLE:ALL", **{"header.X-Iceberg-Access-Delegation": ""},
        **{"s3.endpoint": os.environ["S3_ENDPOINT"], "s3.access-key-id": os.environ["S3_ACCESS_KEY"],
           "s3.secret-access-key": os.environ["S3_SECRET_KEY"], "s3.path-style-access": "true",
           "s3.region": os.environ.get("S3_REGION", "us-east-1")})
