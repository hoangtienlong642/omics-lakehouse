"""Idempotently create the `omics` Iceberg catalog in Polaris and let the root
principal manage its content. Task 3 (security/polaris_bootstrap.py) builds the
per-service principals on top of this."""
import os
import sys

import requests

CATALOG = "omics"
BASE_LOCATION = "s3://warehouse/omics"

# Catalog properties the engines depend on. Trino always sends DROP TABLE with
# purgeRequested=true (dbt drops its __dbt_tmp tables that way) and Polaris answers 403
# unless this is enabled.
CATALOG_PROPERTIES = {
    "default-base-location": BASE_LOCATION,
    "polaris.config.drop-with-purge.enabled": "true",
}


def _token(uri: str, client_id: str, secret: str) -> str:
    r = requests.post(
        f"{uri}/api/catalog/v1/oauth/tokens",
        data={"grant_type": "client_credentials", "client_id": client_id,
              "client_secret": secret, "scope": "PRINCIPAL_ROLE:ALL"},
        timeout=10,
    )
    r.raise_for_status()
    return r.json()["access_token"]


def _call(method: str, url: str, token: str, json: dict | None = None) -> None:
    r = requests.request(method, url, json=json, timeout=10,
                         headers={"Authorization": f"Bearer {token}"})
    if r.status_code == 409:  # already exists
        return
    if not r.ok:
        raise RuntimeError(f"{method} {url} -> {r.status_code}: {r.text}")


def storage_config(s3_endpoint: str) -> dict:
    """Static S3 credentials: engines hold the RustFS key themselves, Polaris vends
    nothing (project decision: no credential vending). Polaris enforces table-level
    privileges at the catalog; it cannot stop an engine that reads files directly with
    the S3 key -- a known weakness, see docs/governance.md."""
    return {
        "storageType": "S3", "allowedLocations": [BASE_LOCATION],
        "endpoint": s3_endpoint, "endpointInternal": s3_endpoint,
        "pathStyleAccess": True, "stsUnavailable": True,
    }


def _sync_catalog(mgmt: str, token: str, s3_endpoint: str) -> None:
    """Create ignores an existing catalog (409), so bring properties and storage up to date."""
    r = requests.get(f"{mgmt}/catalogs/{CATALOG}", timeout=10,
                     headers={"Authorization": f"Bearer {token}"})
    r.raise_for_status()
    current = r.json()
    merged = {**current.get("properties", {}), **CATALOG_PROPERTIES}
    wanted = storage_config(s3_endpoint)
    have = current.get("storageConfigInfo", {})
    storage_stale = any(have.get(k) != v for k, v in wanted.items())
    if merged != current.get("properties", {}) or storage_stale:
        _call("PUT", f"{mgmt}/catalogs/{CATALOG}", token,
              {"currentEntityVersion": current["entityVersion"], "properties": merged,
               "storageConfigInfo": wanted})


def ensure_catalog(uri: str, client_id: str, secret: str, s3_endpoint: str) -> None:
    token = _token(uri, client_id, secret)
    mgmt = f"{uri}/api/management/v1"
    _call("POST", f"{mgmt}/catalogs", token, {"catalog": {
        "name": CATALOG, "type": "INTERNAL", "readOnly": False,
        "properties": CATALOG_PROPERTIES,
        "storageConfigInfo": storage_config(s3_endpoint),
    }})
    _sync_catalog(mgmt, token, s3_endpoint)
    _call("POST", f"{mgmt}/catalogs/{CATALOG}/catalog-roles", token,
          {"catalogRole": {"name": "catalog_admin"}})
    _call("PUT", f"{mgmt}/catalogs/{CATALOG}/catalog-roles/catalog_admin/grants", token,
          {"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}})
    _call("PUT", f"{mgmt}/principal-roles/service_admin/catalog-roles/{CATALOG}", token,
          {"catalogRole": {"name": "catalog_admin"}})


if __name__ == "__main__":
    ensure_catalog(
        os.environ["POLARIS_URI"], os.environ["POLARIS_CLIENT_ID"],
        os.environ["POLARIS_CLIENT_SECRET"],
        sys.argv[1] if len(sys.argv) > 1 else "http://rustfs:9000",
    )
    print(f"catalog '{CATALOG}' ready")
