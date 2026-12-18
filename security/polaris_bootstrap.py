"""Service principals and least-privilege roles in Polaris (design doc section 7.1).

Each service gets: a principal -> a principal role -> a catalog role holding
namespace-level privileges. Idempotent: re-running keeps existing credentials
(read back from the git-ignored .env) and revokes privileges the matrix no longer lists.
Secrets are written to .env and never printed or logged.

    docker compose run --rm tools python -m security.polaris_bootstrap
"""
import os
from pathlib import Path

import requests

CATALOG = "omics"
NAMESPACES = ("silver", "gold", "ml")

# VIEW_LIST: Trino lists views as well as tables (SHOW TABLES fails without it).
READ = ("NAMESPACE_LIST", "NAMESPACE_READ_PROPERTIES", "TABLE_LIST", "VIEW_LIST",
        "TABLE_READ_PROPERTIES", "TABLE_READ_DATA")
# Granted on the catalog itself to every service: listing the top-level namespaces
# (SHOW SCHEMAS) is a catalog-level privilege in Polaris. It exposes namespace names only.
CATALOG_LEVEL = ("NAMESPACE_LIST",)
# WRITE includes READ: committing to a table first loads it. DROP covers dbt's
# __dbt_tmp tables and rename (Polaris has no separate rename privilege).
WRITE = READ + ("TABLE_CREATE", "TABLE_DROP", "TABLE_WRITE_PROPERTIES", "TABLE_WRITE_DATA")
ACCESS = {"svc_ml": {"silver": READ, "gold": READ, "ml": WRITE}}

DEFAULT_ENV_FILE = Path(os.environ.get("ENV_FILE", Path(__file__).resolve().parents[1] / ".env"))


def env_key(principal: str, part: str) -> str:
    return f"POLARIS_{principal.upper()}_{part}"  # e.g. POLARIS_SVC_INGEST_CLIENT_ID


def _read_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if path.exists():
        for line in path.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, _, v = line.partition("=")
                values[k.strip()] = v.strip()
    return values


def _write_env(path: Path, updates: dict[str, str]) -> None:
    lines = path.read_text().splitlines() if path.exists() else []
    seen = set()
    out = []
    for line in lines:
        key = line.partition("=")[0].strip()
        if key in updates:
            out.append(f"{key}={updates[key]}")
            seen.add(key)
        else:
            out.append(line)
    out += [f"{k}={v}" for k, v in updates.items() if k not in seen]
    path.write_text("\n".join(out) + "\n")


class _Polaris:
    def __init__(self, base_url: str, client_id: str, secret: str):
        self.base = base_url.rstrip("/")
        r = requests.post(
            f"{self.base}/api/catalog/v1/oauth/tokens",
            data={"grant_type": "client_credentials", "client_id": client_id,
                  "client_secret": secret, "scope": "PRINCIPAL_ROLE:ALL"},
            timeout=10,
        )
        r.raise_for_status()
        self.headers = {"Authorization": f"Bearer {r.json()['access_token']}"}

    def call(self, method: str, path: str, body: dict | None = None,
             tolerate: tuple[int, ...] = ()) -> requests.Response:
        r = requests.request(method, f"{self.base}{path}", json=body, headers=self.headers, timeout=15)
        if not r.ok and r.status_code not in tolerate:
            # never echo the response body of credential endpoints
            detail = "" if "/rotate" in path or path.endswith("/principals") else f": {r.text[:300]}"
            raise RuntimeError(f"{method} {path} -> HTTP {r.status_code}{detail}")
        return r


def _grant(priv: str, ns: str | None) -> dict:
    if ns is None:  # catalog-level
        return {"type": "catalog", "privilege": priv}
    return {"type": "namespace", "namespace": [ns], "privilege": priv}


def _sync_grants(api: _Polaris, catalog_role: str, wanted: set[tuple[str, str | None]]) -> None:
    path = f"/api/management/v1/catalogs/{CATALOG}/catalog-roles/{catalog_role}/grants"
    current = set()
    for g in api.call("GET", path).json().get("grants", []):
        if g.get("type") == "namespace":
            current.add((g["privilege"], g["namespace"][0]))
        elif g.get("type") == "catalog":
            current.add((g["privilege"], None))
    key = lambda pair: (pair[0], pair[1] or "")  # noqa: E731 - None sorts before names
    for priv, ns in sorted(wanted - current, key=key):
        api.call("PUT", path, {"grant": _grant(priv, ns)})
    for priv, ns in sorted(current - wanted, key=key):  # drift: privilege no longer in the matrix
        api.call("POST", path, {"grant": _grant(priv, ns)})


def bootstrap_polaris(base_url: str, admin_id: str, admin_secret: str,
                      env_file: Path | None = None) -> dict[str, tuple[str, str]]:
    """Create/refresh the service principals; returns {principal: (client_id, secret)}.

    Precondition: the `omics` catalog exists (`make init-catalog`)."""
    env_path = env_file or DEFAULT_ENV_FILE
    api = _Polaris(base_url, admin_id, admin_secret)
    mgmt = "/api/management/v1"

    if api.call("GET", f"{mgmt}/catalogs/{CATALOG}", tolerate=(404,)).status_code == 404:
        raise RuntimeError(f"catalog '{CATALOG}' does not exist; run `make bootstrap-ml` to initialize it")

    for ns in NAMESPACES:
        api.call("POST", f"/api/catalog/v1/{CATALOG}/namespaces",
                 {"namespace": [ns], "properties": {}}, tolerate=(409,))

    known = _read_env(env_path)
    credentials: dict[str, tuple[str, str]] = {}
    new_env: dict[str, str] = {}

    for name, per_ns in ACCESS.items():
        created = api.call("POST", f"{mgmt}/principals", {"principal": {"name": name}}, tolerate=(409,))
        cid, secret = known.get(env_key(name, "CLIENT_ID")), known.get(env_key(name, "CLIENT_SECRET"))
        if created.status_code == 201:  # secret is only shown at creation
            creds = created.json()["credentials"]
            cid, secret = creds["clientId"], creds["clientSecret"]
        elif not (cid and secret):
            raise RuntimeError(f"{name} exists. Add its credentials to {env_path} and retry.")
        credentials[name] = (cid, secret)
        new_env[env_key(name, "CLIENT_ID")] = cid
        new_env[env_key(name, "CLIENT_SECRET")] = secret

        principal_role, catalog_role = f"pr_{name}", f"cr_{name}"
        api.call("POST", f"{mgmt}/principal-roles", {"principalRole": {"name": principal_role}}, tolerate=(409,))
        api.call("PUT", f"{mgmt}/principals/{name}/principal-roles", {"principalRole": {"name": principal_role}})
        api.call("POST", f"{mgmt}/catalogs/{CATALOG}/catalog-roles", {"catalogRole": {"name": catalog_role}}, tolerate=(409,))
        api.call("PUT", f"{mgmt}/principal-roles/{principal_role}/catalog-roles/{CATALOG}",
                 {"catalogRole": {"name": catalog_role}})
        wanted = {(p, ns) for ns, privs in per_ns.items() for p in privs}
        wanted |= {(p, None) for p in CATALOG_LEVEL}
        _sync_grants(api, catalog_role, wanted)

    if new_env != {k: known.get(k) for k in new_env}:
        _write_env(env_path, new_env)
    return credentials


if __name__ == "__main__":
    result = bootstrap_polaris(os.environ["POLARIS_URI"], os.environ["POLARIS_CLIENT_ID"],
                               os.environ["POLARIS_CLIENT_SECRET"])
    print("principals ready (credentials stored in .env):", ", ".join(sorted(result)))
