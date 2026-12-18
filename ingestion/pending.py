"""Project selection for the landing pipeline (Task 16, user design): explicit `project_ids`, or by
default only the projects whose pinned manifest files differ from what Bronze last loaded.

    python -m ingestion.pending [--project P ...] [--release gdc-dr40]   # prints a JSON list
"""
import json
from pathlib import Path

from ingestion.manifest import DatasetEntry, load_manifest

KINDS = ("expression", "clinical")


def pending_landing_projects(entries: list[DatasetEntry], last_loaded: dict[tuple[str, str], str]) -> list[str]:
    """Projects with an expression/clinical entry whose sha256 is not the last loaded one."""
    return sorted({e.project_id for e in entries
                   if e.kind in KINDS and last_loaded.get((e.project_id, e.kind)) != e.sha256})


def resolve_projects(entries: list[DatasetEntry], last_loaded: dict[tuple[str, str], str],
                     requested: list[str] | None, release: str | None = None) -> list[str]:
    known = {e.project_id for e in entries if e.kind in KINDS}
    if requested:
        unknown = sorted(set(requested) - known)
        if unknown:
            raise ValueError(f"not in the manifest: {', '.join(unknown)}")
        projects = sorted(set(requested))
    else:
        projects = pending_landing_projects(entries, last_loaded)
    if release:
        wrong = sorted({f"{e.project_id}/{e.kind}={e.dataset_version}" for e in entries
                        if e.project_id in projects and e.kind == "expression" and e.dataset_version != release})
        if wrong:
            raise ValueError(f"manifest release differs from the requested {release}: {', '.join(wrong)} "
                             "(the hub serves only its latest version; update the manifest first)")
    return projects


def last_loaded_from_audit() -> dict[tuple[str, str], str]:
    """{(project_id, dataset): sha256 of the newest 'loaded' row} from audit.ingest_audit (PyIceberg)."""
    from pyiceberg.expressions import EqualTo

    from ml.catalog import rest_catalog

    catalog = rest_catalog("svc_ingest")
    if not catalog.table_exists("audit.ingest_audit"):
        return {}
    rows = (catalog.load_table("audit.ingest_audit").scan(row_filter=EqualTo("status", "loaded"),
            selected_fields=("project_id", "dataset", "sha256", "ingested_at")).to_pandas())
    rows["dataset"] = rows["dataset"].fillna("expression")
    newest = rows.sort_values("ingested_at").groupby(["project_id", "dataset"]).tail(1)
    return {(r.project_id, r.dataset): r.sha256 for r in newest.itertuples()}


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--project", action="append", default=[])
    parser.add_argument("--release", default="")
    args = parser.parse_args()
    manifest = Path(__file__).with_name("manifest.yaml")
    entries = load_manifest(manifest, overlay=manifest.with_name("manifest.local.yaml"))
    print(json.dumps(resolve_projects(entries, last_loaded_from_audit(), args.project, args.release or None)))


if __name__ == "__main__":
    main()
