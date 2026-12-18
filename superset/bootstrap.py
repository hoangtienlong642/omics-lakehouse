"""Idempotent Superset setup (Task 17), through the REST API:

  1. import the dashboards-as-code bundle superset/export/ (Trino password supplied here, never in it)
  2. point each chart's stored query at its imported dataset (so /api/v1/chart/<id>/data works)
  3. roles mirroring the people of the access design (Analyst, Bioinformatician, GymResearcher), each
     with read access to the Gold schema, granted the three dashboards (DASHBOARD_RBAC)
  4. demo users (passwords SUPERSET_PASSWORD_<USER> in .env)
  5. a sample row-level-security rule: GymResearcher sees only TCGA-BRCA / OV / UCEC rows

Superset's own permissions sit on top of Trino's: Superset reads Gold as the Trino user `superset`,
which Trino lets read only gold/ml/audit (design doc 7.1, P0; impersonation per viewer is P1).

    python -m superset.bootstrap        # make superset-bootstrap
"""
import io
import json
import os
import zipfile
from pathlib import Path

import requests
import yaml

BUNDLE = Path(__file__).resolve().parent / "export"
GYN_CLAUSE = "project_id IN ('TCGA-BRCA', 'TCGA-OV', 'TCGA-UCEC')"
ROLES = {"Analyst": "analyst", "Bioinformatician": "bioinformatician", "GymResearcher": "gym_researcher"}   # names as renamed in the UI (2026-11-30)


class SupersetClient:
    def __init__(self, base_url: str, credentials: tuple[str, str]):
        self.base = base_url.rstrip("/")
        self.session = requests.Session()
        resp = self.session.post(f"{self.base}/api/v1/security/login", timeout=30,
                                 json={"username": credentials[0], "password": credentials[1], "provider": "db"})
        resp.raise_for_status()
        self.session.headers["Authorization"] = f"Bearer {resp.json()['access_token']}"
        csrf = self.session.get(f"{self.base}/api/v1/security/csrf_token/", timeout=30)
        csrf.raise_for_status()
        self.session.headers.update({"X-CSRFToken": csrf.json()["result"], "Referer": self.base})

    def _check(self, resp):
        if not resp.ok:
            raise RuntimeError(f"{resp.request.method} {resp.url} -> {resp.status_code}: {resp.text[:500]}")
        return resp.json() if resp.content else {}

    def get(self, path: str, q: str | None = None) -> dict:
        return self._check(self.session.get(f"{self.base}{path}", params={"q": q} if q else None, timeout=120))

    def post(self, path: str, body: dict | None = None, **kwargs) -> dict:
        return self._check(self.session.post(f"{self.base}{path}", json=body, timeout=300, **kwargs))

    def put(self, path: str, body: dict) -> dict:
        return self._check(self.session.put(f"{self.base}{path}", json=body, timeout=120))

    def chart_data(self, chart_id: int, force: bool = False) -> list[dict]:
        result = self._check(self.session.get(f"{self.base}/api/v1/chart/{chart_id}/data/",
                                               params={"force": "true"} if force else None, timeout=120))
        return result["result"][0]["data"]

    def chart_rows(self, chart_id: int) -> int:
        return len(self.chart_data(chart_id))

    def all(self, path: str, columns: str | None = None) -> list[dict]:
        """Every row of a list endpoint (the API caps page_size at 100)."""
        rows, page = [], 0
        while True:
            q = f"(page:{page},page_size:100" + (f",columns:!({columns})" if columns else "") + ")"
            result = self.get(path, q=q)
            rows += result["result"]
            if len(rows) >= result.get("count", 0) or not result["result"]:
                return rows
            page += 1


def _zip_bundle() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for path in sorted(BUNDLE.rglob("*.yaml")):
            zf.write(path, f"bundle/{path.relative_to(BUNDLE)}")
    return buf.getvalue()


def import_bundle(api: SupersetClient, trino_password: str) -> None:
    database_file = next((BUNDLE / "databases").glob("*.yaml"))
    resp = api.session.post(f"{api.base}/api/v1/dashboard/import/", timeout=300,
                            files={"formData": ("bundle.zip", _zip_bundle(), "application/zip")},
                            data={"overwrite": "true",
                                  "passwords": json.dumps({f"databases/{database_file.name}": trino_password})})
    api._check(resp)


def sync_database(api: SupersetClient) -> None:
    """The import keeps an existing database as it is (like charts and datasets), so the impersonation switch
    of the bundle would never reach a connection created by an earlier bootstrap."""
    spec = yaml.safe_load(next((BUNDLE / "databases").glob("*.yaml")).read_text())
    live = {d["database_name"]: d["id"] for d in api.all("/api/v1/database/", "id,database_name")}
    api.put(f"/api/v1/database/{live[spec['database_name']]}", {"impersonate_user": spec["impersonate_user"]})


def sync_datasets(api: SupersetClient) -> int:
    """Same problem as charts: the import keeps existing datasets, so new headers or calculated columns
    would never appear. Replace each dataset's columns with the bundle's."""
    live = {d["table_name"]: d["id"] for d in api.all("/api/v1/dataset/", "id,table_name")}
    keys = ("column_name", "verbose_name", "expression", "type", "is_dttm", "is_active", "groupby", "filterable",
            "description", "python_date_format")
    synced = 0
    for path in sorted((BUNDLE / "datasets").rglob("*.yaml")):
        spec = yaml.safe_load(path.read_text())
        api.put(f"/api/v1/dataset/{live[spec['table_name']]}?override_columns=true", {
            "description": spec["description"],
            "columns": [{k: c[k] for k in keys if c.get(k) is not None} for c in spec["columns"]]})
        synced += 1
    return synced


def sync_charts(api: SupersetClient) -> int:
    """Make every chart match the bundle. Superset's dashboard import overwrites the dashboard but keeps
    existing charts as they are, so a changed title, filter or metric would never reach the UI. Also binds
    each chart's stored query (dataset id 0 in the bundle) to the real dataset."""
    by_uuid = {c["uuid"]: c for c in api.all("/api/v1/chart/", "id,uuid,datasource_id")}
    synced = 0
    for path in sorted((BUNDLE / "charts").glob("*.yaml")):
        spec = yaml.safe_load(path.read_text())
        chart = by_uuid[spec["uuid"]]
        datasource = f"{chart['datasource_id']}__table"
        query = json.loads(spec["query_context"])
        query["datasource"]["id"] = chart["datasource_id"]
        query["form_data"]["datasource"] = datasource
        api.put(f"/api/v1/chart/{chart['id']}", {
            "slice_name": spec["slice_name"], "description": spec["description"], "viz_type": spec["viz_type"],
            "params": json.dumps({**spec["params"], "datasource": datasource}),
            "query_context": json.dumps(query), "query_context_generation": False})
        synced += 1
    return synced


def _role_ids(api: SupersetClient) -> dict[str, int]:
    return {r["name"]: r["id"] for r in api.all("/api/v1/security/roles/")}


def ensure_roles(api: SupersetClient) -> dict[str, int]:
    existing = _role_ids(api)
    for name in ROLES:
        if name not in existing:
            api.post("/api/v1/security/roles/", {"name": name})
    roles = _role_ids(api)
    # read access to every Gold dataset of the Trino database: the schema_access permission
    perms = api.all("/api/v1/security/permissions-resources/")
    schema_perm = [p["id"] for p in perms if p["permission"]["name"] == "schema_access"
                   and p["view_menu"]["name"].endswith(".[gold]")]
    if not schema_perm:
        raise RuntimeError("no schema_access permission for the gold schema (was the bundle imported?)")
    for name in ROLES:
        api.post(f"/api/v1/security/roles/{roles[name]}/permissions", {"permission_view_menu_ids": schema_perm})
    return {name: roles[name] for name in ROLES}     # only ours: never grant anything to Public/Gamma/Admin


def ensure_users(api: SupersetClient, roles: dict[str, int]) -> None:
    existing = {u["username"]: u["id"] for u in api.all("/api/v1/security/users/")}
    gamma = _role_ids(api)["Gamma"]
    for role, username in ROLES.items():
        body = {"first_name": username.replace("_", " ").title(), "last_name": "(demo)", "username": username,
                "email": f"{username}@example.invalid", "active": True, "roles": [gamma, roles[role]],
                "password": os.environ[f"SUPERSET_PASSWORD_{username.upper()}"]}
        if username in existing:
            api.put(f"/api/v1/security/users/{existing[username]}", body)
        else:
            api.post("/api/v1/security/users/", body)


def grant_dashboards(api: SupersetClient, roles: dict[str, int]) -> None:
    for dashboard in api.all("/api/v1/dashboard/", "id,slug"):
        api.put(f"/api/v1/dashboard/{dashboard['id']}", {"roles": list(roles.values()), "published": True})


def ensure_rls(api: SupersetClient, roles: dict[str, int]) -> None:
    # which datasets carry project_id: from the bundle (the list API does not return columns)
    tables = {spec["table_name"] for spec in (yaml.safe_load(p.read_text()) for p in (BUNDLE / "datasets").rglob("*.yaml"))
              if any(c["column_name"] == "project_id" for c in spec["columns"])}
    with_project = [d["id"] for d in api.all("/api/v1/dataset/", "id,table_name") if d["table_name"] in tables]
    body = {"name": "gym_research_group", "filter_type": "Regular", "tables": with_project,
            "roles": [roles["GymResearcher"]], "clause": GYN_CLAUSE, "group_key": "",
            "description": "Sample RLS rule (Task 17): a scoped research group sees three cancer types only"}
    existing = {r["name"]: r["id"] for r in api.all("/api/v1/rowlevelsecurity/")}
    if "gym_research_group" in existing:
        api.put(f"/api/v1/rowlevelsecurity/{existing['gym_research_group']}", body)
    else:
        api.post("/api/v1/rowlevelsecurity/", body)


def bootstrap_superset(base_url: str, admin: tuple[str, str]) -> None:
    api = SupersetClient(base_url, admin)
    import_bundle(api, os.environ["TRINO_PASSWORD_SUPERSET"])
    sync_database(api)
    sync_datasets(api)
    fixed = sync_charts(api)
    roles = ensure_roles(api)
    ensure_users(api, roles)
    grant_dashboards(api, roles)
    ensure_rls(api, roles)
    print(f"bundle imported, {fixed} charts synced, roles {sorted(roles)} with gold access, "
          f"users {sorted(ROLES.values())}, dashboards granted, RLS rule gym_research_group set")


if __name__ == "__main__":
    bootstrap_superset(os.environ.get("SUPERSET_URL", "http://superset:8088"),
                       ("admin", os.environ["SUPERSET_ADMIN_PASSWORD"]))
