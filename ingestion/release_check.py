"""Source release check (Task 16, report only): is the Xena hub now serving a newer version of a
dataset than the one the manifest pins? One query to the hub's data API (it rate-limits), plus the
current GDC data release for context. Nothing is downloaded; a newer version means a human decides
to update the manifest (and the pipeline then reloads exactly those projects).

    python -m ingestion.release_check        # prints the report, writes audit.source_release_check
"""
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import requests

from ingestion.manifest import DatasetEntry, load_manifest

HUB = "https://gdc.xenahubs.net"
GDC_STATUS = "https://api.gdc.cancer.gov/status"
TABLE = "iceberg.audit.source_release_check"


def hub_dataset_name(entry: DatasetEntry) -> str:
    return Path(urlparse(entry.url).path).name.removesuffix(".gz")


def _iso(us_date: str) -> str:
    month, day, year = us_date.split("-")
    return f"{year}-{month}-{day}"


def fetch_hub_versions(base_url: str, names: list[str]) -> dict[str, dict]:
    """{dataset name: {"xena_version": ISO date, "gdc_release": "40"}} for the names the hub knows."""
    query = "(query {:select [:name :text] :from [:dataset] :where [:in :name [%s]]})" % " ".join(
        json.dumps(n) for n in names)
    resp = requests.post(f"{base_url}/data/", data=query, headers={"Content-Type": "text/plain"}, timeout=60)
    resp.raise_for_status()
    out = {}
    for row in resp.json():
        text = row.get("text") or ""
        version = re.search(r'"version"\s*:\s*"(\d\d-\d\d-\d{4})"', text)
        release = re.search(r"data-release-(\d+?)0\b", text)
        out[row["name"]] = {"xena_version": _iso(version.group(1)) if version else None,
                            "gdc_release": release.group(1) if release else None}
    return out


def compare_versions(entries: list[DatasetEntry], hub: dict[str, dict]) -> list[dict]:
    rows = []
    for e in entries:
        found = hub.get(hub_dataset_name(e))
        if found is None:
            status = "missing_on_hub"
        elif not e.xena_version or not found["xena_version"]:
            status = "unknown"
        elif found["xena_version"] > e.xena_version:
            status = "newer_on_hub"
        elif found["xena_version"] < e.xena_version:
            status = "older_on_hub"
        else:
            status = "current"
        rows.append({"project_id": e.project_id, "kind": e.kind, "manifest_release": e.dataset_version,
                     "manifest_xena_version": e.xena_version or None,
                     "hub_xena_version": found["xena_version"] if found else None,
                     "hub_gdc_release": found["gdc_release"] if found else None, "status": status})
    return rows


def main() -> None:
    manifest = Path(__file__).with_name("manifest.yaml")
    entries = [e for e in load_manifest(manifest, overlay=manifest.with_name("manifest.local.yaml"))
               if e.url.startswith(HUB)]
    rows = compare_versions(entries, fetch_hub_versions(HUB, [hub_dataset_name(e) for e in entries]))
    try:
        gdc = requests.get(GDC_STATUS, timeout=30).json().get("data_release")
    except (requests.RequestException, ValueError):
        gdc = None
    checked_at = datetime.now(timezone.utc)
    counts = {}
    for r in rows:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    print(f"{len(rows)} hub datasets checked: {counts}; GDC now: {gdc}", flush=True)
    for r in rows:
        if r["status"] != "current":
            print(f"  {r['project_id']:12} {r['kind']:10} {r['status']:15} manifest {r['manifest_xena_version']} "
                  f"hub {r['hub_xena_version']} (GDC DR{r['hub_gdc_release']})", flush=True)

    import pandas as pd

    from ml.data_access import get_spark

    spark = get_spark("release-check", principal="svc_ingest")
    frame = pd.DataFrame(rows).assign(gdc_current_release=gdc, checked_at=checked_at)
    df = spark.createDataFrame(frame, "project_id string, kind string, manifest_release string, "
                               "manifest_xena_version string, hub_xena_version string, hub_gdc_release string, "
                               "status string, gdc_current_release string, checked_at timestamp")
    if spark.catalog.tableExists(TABLE):
        df.writeTo(TABLE).overwrite(__import__("pyspark.sql.functions", fromlist=["lit"]).lit(True))
    else:
        df.writeTo(TABLE).using("iceberg").create()
    spark.stop()


if __name__ == "__main__":
    main()
