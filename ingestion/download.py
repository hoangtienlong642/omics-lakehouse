"""Download manifest files into the immutable landing area.

Behaviours that matter with the UCSC Xena GDC hub (all observed on the real server):
  * `/download/<file>` answers 302 to a pre-signed S3 URL that expires in 300 s, so every
    attempt, including a resume, starts again from the ORIGINAL url to get a fresh signature;
  * the S3 side supports `Range`, so interrupted downloads continue where they stopped;
  * the hub rate-limits (HTTP 429 + `Retry-After: 300`), so we wait exactly as told, fetch
    files one at a time with a pause, and skip the network entirely for files already landed
    under a pinned sha256.

Landing keys are content-addressed: <source>/<kind>/<project>/<dataset_version>/<sha256>/<file>.
Landed objects are written once and never overwritten.

    python -m ingestion.download --landing s3://landing --only expression:TCGA-BRCA
"""
import argparse
import hashlib
import logging
import os
import shutil
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

import requests

from ingestion.manifest import DatasetEntry, load_manifest, pin_manifest

log = logging.getLogger("ingestion.download")

HASH_CHUNK = 1 << 20
# Bytes read per network call. A broken connection loses at most the chunk being read
# (urllib3 raises before returning it), so keep it small relative to the files.
NET_CHUNK = 64 * 1024
MAX_RETRY_AFTER_S = 900


class DownloadError(RuntimeError):
    pass


class ChecksumMismatch(DownloadError):
    pass


@dataclass(frozen=True)
class LandedFile:
    uri: str
    sha256: str
    size: int
    reused: bool = False  # True: it was already in landing and was left untouched


# ------------------------------------------------------------------ landing stores

class _LocalStore:
    def __init__(self, root: str):
        self.root = Path(root)

    def uri(self, key: str) -> str:
        return str(self.root / key)

    def exists(self, key: str) -> bool:
        return (self.root / key).is_file()

    def size(self, key: str) -> int:
        return (self.root / key).stat().st_size

    def put(self, key: str, src: Path) -> None:
        dst = self.root / key
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_name(dst.name + ".tmp")
        shutil.copyfile(src, tmp)
        os.replace(tmp, dst)  # atomic: a reader never sees half a file


class _S3Store:
    def __init__(self, bucket: str, prefix: str):
        import boto3
        from botocore.config import Config

        self.bucket, self.prefix = bucket, prefix.strip("/")
        self.client = boto3.client(
            "s3", endpoint_url=os.environ["S3_ENDPOINT"], aws_access_key_id=os.environ["S3_ACCESS_KEY"],
            aws_secret_access_key=os.environ["S3_SECRET_KEY"], region_name=os.environ.get("S3_REGION", "us-east-1"),
            config=Config(s3={"addressing_style": "path"}))

    def _key(self, key: str) -> str:
        return f"{self.prefix}/{key}" if self.prefix else key

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{self._key(key)}"

    def _head(self, key: str):
        from botocore.exceptions import ClientError

        try:
            return self.client.head_object(Bucket=self.bucket, Key=self._key(key))
        except ClientError as exc:
            if exc.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                return None
            raise

    def exists(self, key: str) -> bool:
        return self._head(key) is not None

    def size(self, key: str) -> int:
        return self._head(key)["ContentLength"]

    def put(self, key: str, src: Path) -> None:
        self.client.upload_file(str(src), self.bucket, self._key(key))


def _open_store(landing_uri: str):
    if landing_uri.startswith("s3://"):
        parsed = urlparse(landing_uri)
        return _S3Store(parsed.netloc, parsed.path)
    return _LocalStore(landing_uri.removeprefix("file://"))


# ------------------------------------------------------------------ helpers

def part_path(cache_dir: Path, entry: DatasetEntry) -> Path:
    """Where the partial download of this URL lives between attempts and runs."""
    return Path(cache_dir) / f"{hashlib.sha256(entry.url.encode()).hexdigest()[:16]}.part"


def landing_key(entry: DatasetEntry, sha256: str) -> str:
    source = urlparse(entry.url).hostname or "unknown-source"
    filename = Path(urlparse(entry.url).path).name
    return f"{source}/{entry.kind}/{entry.project_id}/{entry.dataset_version}/{sha256}/{filename}"


def _sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(HASH_CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _retry_after(resp: requests.Response, attempt: int) -> float:
    header = resp.headers.get("Retry-After", "")
    if header.isdigit():
        return min(int(header), MAX_RETRY_AFTER_S)
    return min(2 ** attempt, 60)  # no usable header: exponential backoff


def _fetch_to_part(entry: DatasetEntry, part: Path, sleep: Callable[[float], None],
                   max_attempts: int, chunk_size: int) -> None:
    """Fill `part` with the whole file, resuming from whatever it already holds."""
    part.parent.mkdir(parents=True, exist_ok=True)
    last = "no attempt made"
    for attempt in range(1, max_attempts + 1):
        offset = part.stat().st_size if part.exists() else 0
        headers = {"Range": f"bytes={offset}-"} if offset else {}
        if offset:
            log.info("%s: resuming at %.1f MiB", entry.project_id, offset / 1048576)
        try:
            with requests.get(entry.url, headers=headers, stream=True, timeout=(10, 60)) as resp:
                status = resp.status_code
                if status in (429, 502, 503, 504):
                    last = f"HTTP {status}"
                    wait = _retry_after(resp, attempt)
                    log.warning("%s answered HTTP %s; waiting %.0f s (attempt %d/%d)",
                                entry.project_id, status, wait, attempt, max_attempts)
                    sleep(wait)
                    continue
                if status == 416:  # asked for bytes beyond the end: the part may already be complete
                    total = resp.headers.get("Content-Range", "").rpartition("/")[2]
                    if total.isdigit() and int(total) == offset:
                        return
                    part.unlink(missing_ok=True)  # stale part from a different file: start over
                    last = "HTTP 416 (discarded stale partial file)"
                    continue
                if status not in (200, 206):
                    raise DownloadError(f"HTTP {status} for {entry.url}")
                if status == 206:
                    start = resp.headers.get("Content-Range", "").partition(" ")[2].partition("-")[0]
                    if not start.isdigit() or int(start) != offset:
                        part.unlink(missing_ok=True)
                        last = "server answered a different byte range than asked"
                        continue
                    mode = "ab"
                else:  # 200: no Range asked, or the server ignored it: the body is the whole file
                    mode = "wb"
                with part.open(mode) as fh:
                    for chunk in resp.iter_content(chunk_size):
                        fh.write(chunk)
            return
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError) as exc:
            last = f"{type(exc).__name__}"  # keep what arrived; the next attempt resumes from it
            log.warning("%s: %s; will resume (attempt %d/%d)", entry.project_id, last, attempt, max_attempts)
            sleep(min(2 ** attempt, 60))
    raise DownloadError(f"giving up on {entry.url} after {max_attempts} attempts (last: {last})")


# ------------------------------------------------------------------ public API

def _download(entry: DatasetEntry, landing_uri: str, cache_dir: Path | None, sleep,
              max_attempts: int, chunk_size: int):
    store = _open_store(landing_uri)

    if entry.sha256:  # pinned: already landed means no need to touch the hub at all
        key = landing_key(entry, entry.sha256)
        if store.exists(key):
            return LandedFile(store.uri(key), entry.sha256, store.size(key), reused=True), False

    cache = Path(cache_dir) if cache_dir else Path(os.environ.get("DOWNLOAD_CACHE", ".cache/downloads"))
    part = part_path(cache, entry)
    _fetch_to_part(entry, part, sleep, max_attempts, chunk_size)

    actual = _sha256_of(part)
    if entry.sha256 and actual != entry.sha256:
        part.unlink(missing_ok=True)  # corrupt or the file changed upstream: never resume from it
        raise ChecksumMismatch(
            f"{entry.url}: expected sha256 {entry.sha256}, got {actual}. "
            "If the upstream file legitimately changed, bump dataset_version and re-pin.")

    key = landing_key(entry, actual)
    size = part.stat().st_size
    reused = store.exists(key)
    if not reused:
        store.put(key, part)
    part.unlink(missing_ok=True)
    return LandedFile(store.uri(key), actual, size, reused=reused), True


def download(entry: DatasetEntry, landing_uri: str, *, cache_dir: Path | None = None,
             sleep: Callable[[float], None] = time.sleep, max_attempts: int = 6,
             chunk_size: int = NET_CHUNK) -> LandedFile:
    """Fetch `entry.url` into `landing_uri` (an `s3://bucket/prefix` or a local directory)."""
    return _download(entry, landing_uri, cache_dir, sleep, max_attempts, chunk_size)[0]


def download_all(entries: list[DatasetEntry], landing_uri: str, *, pause_s: float = 5.0,
                 cache_dir: Path | None = None, sleep: Callable[[float], None] = time.sleep,
                 max_attempts: int = 6, chunk_size: int = NET_CHUNK,
                 on_each: Callable[[DatasetEntry, LandedFile], None] | None = None) -> list[LandedFile]:
    """One file at a time, pausing between files that hit the network (the hub rate-limits).
    `on_each` runs as soon as a file has landed, before the next one is requested."""
    results: list[LandedFile] = []
    used_network = False
    for entry in entries:
        if used_network:
            sleep(pause_s)
        landed, used_network = _download(entry, landing_uri, cache_dir, sleep, max_attempts, chunk_size)
        results.append(landed)
        if on_each:
            on_each(entry, landed)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--manifest", default=str(Path(__file__).with_name("manifest.yaml")))
    parser.add_argument("--landing", required=True, help="s3://bucket/prefix or a local directory")
    parser.add_argument("--only", action="append", default=[], metavar="KIND:PROJECT",
                        help="repeatable, e.g. expression:TCGA-BRCA; default is every manifest entry")
    parser.add_argument("--pause", type=float, default=5.0, help="seconds between files")
    parser.add_argument("--pin", action="store_true",
                        help="after each file, write its sha256 into the manifest (never changes an existing pin)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    manifest = Path(args.manifest)
    entries = load_manifest(manifest, overlay=manifest.with_name("manifest.local.yaml"))   # demo overlay, if any
    if args.only:
        wanted = {tuple(o.split(":", 1)) for o in args.only}
        entries = [e for e in entries if (e.kind, e.project_id) in wanted]
        if len(entries) != len(wanted):
            raise SystemExit(f"--only matched {len(entries)} of {len(wanted)} requested entries")

    done = 0

    def report(entry: DatasetEntry, landed: LandedFile) -> None:
        nonlocal done
        done += 1
        state = "already landed" if landed.reused else "landed"
        pinned = ""
        if args.pin and not entry.sha256:
            pinned = f", pinned {pin_manifest(manifest, {(entry.kind, entry.project_id): landed.sha256})}"
        print(f"[{done}/{len(entries)}] {entry.kind:10} {entry.project_id:16} {state}: "
              f"{landed.size / 1048576:.1f} MiB sha256 {landed.sha256[:12]}...{pinned}", flush=True)

    download_all(entries, args.landing, pause_s=args.pause, on_each=report)
    print(f"done: {done} file(s)", flush=True)


if __name__ == "__main__":
    main()
