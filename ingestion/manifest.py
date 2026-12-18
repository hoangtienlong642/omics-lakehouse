"""The ingestion manifest: which files to fetch, where from, and which version.

Strict on purpose: a typo in a field name or URL should fail here, loudly, instead of
surfacing hours later as a missing file or a silently ignored setting.
"""
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, get_args

import yaml

Kind = Literal["expression", "clinical", "annotation"]
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_FIELDS = {"project_id", "url", "sha256", "kind", "value_type", "dataset_version", "xena_version"}
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@dataclass(frozen=True)
class DatasetEntry:
    project_id: str
    url: str
    sha256: str | None        # None = trust on first use; the landed object path records the hash
    kind: Kind
    value_type: str           # e.g. "log2(fpkm-uq+1)"; required for expression, "" otherwise
    dataset_version: str      # the source release, e.g. "gdc-dr40" (part of the landing key)
    xena_version: str = ""    # the hub's own ETL date for this file (ISO), when known


def _entry(index: int, raw: dict) -> DatasetEntry:
    where = f"manifest entry #{index + 1} ({raw.get('project_id', '?')}/{raw.get('kind', '?')})"
    unknown = set(raw) - _FIELDS
    if unknown:
        raise ValueError(f"{where}: unknown field(s) {sorted(unknown)}")
    for key in ("project_id", "url", "kind", "dataset_version"):
        if not raw.get(key):
            raise ValueError(f"{where}: missing required field '{key}'")
    if raw["kind"] not in get_args(Kind):
        raise ValueError(f"{where}: kind must be one of {list(get_args(Kind))}, got {raw['kind']!r}")
    if not str(raw["url"]).startswith("https://"):
        raise ValueError(f"{where}: url must be https://, got {raw['url']!r}")
    sha = raw.get("sha256")
    if sha is not None and not _SHA256.match(str(sha)):
        raise ValueError(f"{where}: sha256 must be 64 lowercase hex characters (or null), got {sha!r}")
    value_type = raw.get("value_type") or ""
    if raw["kind"] == "expression" and not value_type:
        raise ValueError(f"{where}: expression entries need a value_type")
    xena_version = str(raw.get("xena_version") or "")
    if xena_version and not _ISO_DATE.match(xena_version):
        raise ValueError(f"{where}: xena_version must be an ISO date YYYY-MM-DD, got {xena_version!r}")
    return DatasetEntry(project_id=raw["project_id"], url=raw["url"], sha256=sha, kind=raw["kind"],
                        value_type=value_type, dataset_version=str(raw["dataset_version"]), xena_version=xena_version)


def load_manifest(path: Path, overlay: Path | None = None) -> list[DatasetEntry]:
    """Read `defaults:` (applied to every entry that does not set the field) and `datasets:`.

    `overlay` (optional, e.g. the git-ignored ingestion/manifest.local.yaml written by the demo's
    simulated release) replaces fields of existing entries matched on (project_id, kind); it can
    never add an entry, so it cannot smuggle a new source in."""
    raw = yaml.safe_load(Path(path).read_text()) or {}
    defaults = raw.get("defaults") or {}
    items = [{**defaults, **item} for item in raw.get("datasets") or []]
    if overlay is not None and Path(overlay).exists():
        index = {(i.get("project_id"), i.get("kind")): i for i in items}
        for change in (yaml.safe_load(Path(overlay).read_text()) or {}).get("datasets") or []:
            key = (change.get("project_id"), change.get("kind"))
            if key not in index:
                raise ValueError(f"overlay entry {key} matches no manifest entry")
            index[key].update(change)
    entries = [_entry(i, item) for i, item in enumerate(items)]
    seen: set[tuple[str, str]] = set()
    for e in entries:
        key = (e.project_id, e.kind)
        if key in seen:
            raise ValueError(f"duplicate manifest entry for project {e.project_id!r}, kind {e.kind!r}")
        seen.add(key)
    return entries


def pin_manifest(path: Path, hashes: dict[tuple[str, str], str]) -> int:
    """Write `sha256: "<hash>"` into the matching manifest lines; returns how many were added.

    Text-level on purpose, so comments and the one-line-per-entry layout survive. Pinning the
    same hash again is a no-op; a different hash for an already pinned entry raises, because
    that means the upstream file changed and a human should decide what to do.
    """
    path = Path(path)
    lines = path.read_text().split("\n")
    added = 0
    for (kind, project), digest in hashes.items():
        if not _SHA256.match(digest):
            raise ValueError(f"not a sha256: {digest!r}")
        matches = [i for i, line in enumerate(lines)
                   if line.lstrip().startswith("- {")
                   and re.search(rf"project_id:\s*{re.escape(project)}\s*[,}}]", line)
                   and re.search(rf"kind:\s*{re.escape(kind)}\s*[,}}]", line)]
        if not matches:
            raise ValueError(f"no manifest entry for kind {kind!r}, project {project!r}")
        i = matches[0]
        existing = re.search(r'sha256:\s*"?([0-9a-f]{64})"?', lines[i])
        if existing:
            if existing.group(1) != digest:
                raise ValueError(f"{kind}/{project} is already pinned to {existing.group(1)}, "
                                 f"refusing to change it to {digest}")
            continue
        lines[i] = re.sub(r"\s*}\s*$", f', sha256: "{digest}"' + "}", lines[i])
        added += 1
    if added:
        path.write_text("\n".join(lines))
    return added
