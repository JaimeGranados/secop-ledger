"""Cloud storage: an S3-compatible bucket (Backblaze B2 today; AWS S3 works the same).

Run:
    uv run python -m secop_ledger.storage check                 # can we read/write the bucket?
    uv run python -m secop_ledger.storage push                  # upload new or changed files
    uv run python -m secop_ledger.storage pull                  # download what is missing locally
    uv run python -m secop_ledger.storage pull --quick          # same, comparing sizes only
    uv run python -m secop_ledger.storage pull --quick --thin --max-mb 980   # the daily cloud run
    uv run python -m secop_ledger.storage retention --bucket    # show what would be deleted
    uv run python -m secop_ledger.storage retention --bucket --local --apply   # delete it
    uv run python -m secop_ledger.storage done                  # is today complete in the bucket?

The bucket mirrors the data folder: `raw/contracts/ingest_date=.../part-00000.parquet` locally is
the same key in the bucket. ONE policy (`to_delete`) decides what is kept: `push` never uploads what
retention would delete, and `retention` deletes the same files locally and in the bucket.

What the policy keeps:
    raw Parquet ........................ the newest SECOP_CLOUD_RAW_DAYS days (default 3): enough to
                                         rebuild silver after a bug found in the next days
    silver snapshot Parquet (narrow) ... the newest SECOP_CLOUD_SNAPSHOT_DAYS days (default 7)
    everything else, forever ........... every _manifest.json (the record of each run), the
                                         attribute deltas, the change events, the quarantine
Safety: a raw day is kept until silver built it, and a snapshot until its change events exist.
Baseline + change events + attribute deltas rebuild the history, so nothing else is needed.

Settings (in .env locally, in the repo secrets on GitHub). The standard AWS names, so boto3, DuckDB
and the AWS CLI read them, and moving to AWS S3 = new endpoint + new keys:

    AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY   the key (the secret never goes in code or logs)
    AWS_ENDPOINT_URL                           e.g. https://s3.us-east-005.backblazeb2.com
    AWS_DEFAULT_REGION                         e.g. us-east-005
    SECOP_BUCKET                               the bucket name

Exit codes: 0 OK · 1 missing settings · 3 any other error · 6 pull stopped by its budget (--max-mb)
· 7 `done`: the day is not complete in the bucket
"""

from __future__ import annotations

import argparse
import hashlib
import logging
import os
import re
import sys
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from secop_ledger.config import Settings

log = logging.getLogger("secop_ledger.storage")

REQUIRED_SETTINGS = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_ENDPOINT_URL",
    "AWS_DEFAULT_REGION",
    "SECOP_BUCKET",
)
DEFAULT_RAW_DAYS = 3
DEFAULT_SNAPSHOT_DAYS = 7

# The folders of the data lake that live in the bucket. Not: logs, the DuckDB spill folder,
# the warehouse (gold is rebuilt by dbt every run).
LAKE_PREFIXES = ("raw/contracts/", "silver/")
PART_SUFFIX = ".part"  # a download in progress: never a lake file

# Exit code of `pull` when the download budget stopped it: not an error, the next run continues.
EXIT_PULL_INCOMPLETE = 6
# Exit code of `done` when the day is not complete in the bucket: the workflow runs the pipeline.
EXIT_DAY_NOT_DONE = 7

# Every file a complete daily run pushes for its day ({d} = "ingest_date=YYYY-MM-DD").
DAY_FILES = (
    "raw/contracts/{d}/_manifest.json",
    "raw/contracts/{d}/part-00000.parquet",
    "silver/contracts_snapshot/{d}/_manifest.json",
    "silver/contracts_snapshot/{d}/part-00000.parquet",
    "silver/contracts_attributes/{d}/part-00000.parquet",
    "silver/contracts_quarantine/{d}/part-00000.parquet",
    "silver/contract_changes/{d}/_manifest.json",
    "silver/contract_changes/{d}/part-00000.parquet",
)

_KEY = re.compile(r"^(?P<table>.+)/ingest_date=(?P<day>\d{4}-\d{2}-\d{2})/(?P<file>[^/]+)$")


class MissingSettingsError(Exception):
    pass


# --- Settings ------------------------------------------------------------------------------------

def missing_settings() -> list[str]:
    return [name for name in REQUIRED_SETTINGS if not os.getenv(name)]


def bucket_name() -> str:
    load_dotenv()
    missing = missing_settings()
    if missing:
        raise MissingSettingsError(f"missing settings: {', '.join(missing)} (see .env.example)")
    return os.environ["SECOP_BUCKET"]


def client() -> Any:
    """A boto3 S3 client. boto3 reads the AWS_* variables itself (endpoint included).

    Retries in "adaptive" mode: on a throttling answer (B2's `SlowDown`: "too many requests"),
    botocore waits AND slows its own request rate, instead of giving up after 2 tries (the default).
    The first cloud run (2026-11-29) died that way after 1.6 GB in 15 s.
    """
    import boto3  # imported here: the rest of the pipeline does not need it
    from botocore.config import Config

    bucket_name()  # fails early, with a clear message, if a setting is missing
    return boto3.client("s3", config=Config(retries={"mode": "adaptive", "max_attempts": 10}))


def transfer_config() -> Any:
    """How big files are split into parts on upload and download.

    boto3's default is 8 MB parts, 10 at a time: a 540 MB raw file = about 68 requests in a burst,
    which B2 throttles, and every download part counts against B2's 2,500 free requests a day
    (a full pull was about 500). 100 MB parts (B2's own recommended part size), 4 at a time: about 6
    requests per raw file, about 50 for a full pull.
    """
    from boto3.s3.transfer import TransferConfig

    mb = 1024 * 1024
    return TransferConfig(
        multipart_threshold=100 * mb, multipart_chunksize=100 * mb, max_concurrency=4
    )


@dataclass(frozen=True)
class Windows:
    raw_days: int = DEFAULT_RAW_DAYS
    snapshot_days: int = DEFAULT_SNAPSHOT_DAYS

    @classmethod
    def from_env(cls) -> Windows:
        load_dotenv()
        w = cls(
            raw_days=int(os.getenv("SECOP_CLOUD_RAW_DAYS", str(DEFAULT_RAW_DAYS))),
            snapshot_days=int(os.getenv("SECOP_CLOUD_SNAPSHOT_DAYS", str(DEFAULT_SNAPSHOT_DAYS))),
        )
        if w.raw_days < 1 or w.snapshot_days < 1:
            # The newest snapshot is what tomorrow's run compares with: never delete it.
            raise ValueError("retention windows must be at least 1 day")
        return w


# --- The policy: one place decides what is kept --------------------------------------------------

def _parse(key: str) -> tuple[str, date, str] | None:
    m = _KEY.match(key)
    if not m:
        return None
    return m["table"], date.fromisoformat(m["day"]), m["file"]


def to_delete(keys: Iterable[str], windows: Windows) -> list[str]:
    """The keys retention removes. Works on bucket keys and on local paths (same layout)."""
    keys = list(keys)
    parsed = {k: p for k in keys if (p := _parse(k))}

    def days_with(table: str, file_pred) -> set[date]:
        return {d for (t, d, f) in parsed.values() if t == table and file_pred(f)}

    is_parquet = lambda f: f.endswith(".parquet")  # noqa: E731
    is_manifest = lambda f: f == "_manifest.json"  # noqa: E731

    raw_days = sorted(days_with("raw/contracts", is_parquet))
    snap_days = sorted(days_with("silver/contracts_snapshot", is_parquet))
    silver_built = days_with("silver/contracts_snapshot", is_manifest)
    changes_built = days_with("silver/contract_changes", is_manifest)

    keep_raw = set(raw_days[-windows.raw_days:]) | {d for d in raw_days if d not in silver_built}
    keep_snap = set(snap_days[-windows.snapshot_days:]) | {
        d for d in snap_days if d not in changes_built
    }

    out = []
    for key, (table, day, file) in parsed.items():
        if not is_parquet(file):
            continue  # manifests are kept forever: they are the record of each run
        if (table == "raw/contracts" and day not in keep_raw) or (
            table == "silver/contracts_snapshot" and day not in keep_snap
        ):
            out.append(key)
    return sorted(out)


# --- Local files ---------------------------------------------------------------------------------

def local_keys(data_dir: Path) -> dict[str, Path]:
    """Every finished file of the lake, by its key. Never a `.tmp` folder (a run in progress)."""
    out = {}
    for prefix in LAKE_PREFIXES:
        root = data_dir / prefix
        if not root.exists():
            continue
        for path in root.rglob("*"):
            if (not path.is_file() or any(p.endswith(".tmp") for p in path.parts)
                    or path.name.endswith(PART_SUFFIX)):
                continue
            out[path.relative_to(data_dir).as_posix()] = path
    return dict(sorted(out.items()))


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


# --- Bucket --------------------------------------------------------------------------------------

def bucket_keys(s3: Any, bucket: str) -> dict[str, int]:
    """Every key in the lake prefixes, with its size."""
    out = {}
    paginator = s3.get_paginator("list_objects_v2")
    for prefix in LAKE_PREFIXES:
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                out[obj["Key"]] = obj["Size"]
    return dict(sorted(out.items()))


def _same(s3: Any, bucket: str, key: str, path: Path, remote_size: int | None) -> bool:
    """Same file = same size AND same sha256 (kept in the object's metadata at upload).

    Size alone is not enough: a rebuilt day can have the same size and different rows.
    """
    if remote_size is None or remote_size != path.stat().st_size:
        return False
    remote_hash = s3.head_object(Bucket=bucket, Key=key).get("Metadata", {}).get("sha256")
    return remote_hash == sha256(path)


def push(data_dir: Path, windows: Windows, s3: Any = None, bucket: str | None = None) -> dict:
    """Upload every local file the policy keeps that is missing or different in the bucket."""
    bucket = bucket or bucket_name()
    s3 = s3 or client()
    local = local_keys(data_dir)
    dropped = set(to_delete(local, windows))
    remote = bucket_keys(s3, bucket)

    uploaded, skipped, total_bytes = [], 0, 0
    for key, path in local.items():
        if key in dropped:
            continue  # retention would delete it: don't pay the upload
        if _same(s3, bucket, key, path, remote.get(key)):
            skipped += 1
            continue
        s3.upload_file(
            str(path), bucket, key, ExtraArgs={"Metadata": {"sha256": sha256(path)}},
            Config=transfer_config(),
        )  # big files go in parts (multipart) automatically
        uploaded.append(key)
        total_bytes += path.stat().st_size
        log.info("uploaded %s (%.1f MB)", key, path.stat().st_size / 1e6)
    log.info("push: %d uploaded (%.1f MB), %d already there", len(uploaded), total_bytes / 1e6,
             skipped)
    return {"uploaded": uploaded, "skipped": skipped, "bytes": total_bytes}


def needed_for_run(keys: dict[str, int]) -> dict[str, int]:
    """The part of the lake a daily run reads ("thin"), from a {key: size} listing.

    Kept: every manifest, all attribute deltas, change events and quarantine, and only the NEWEST
    snapshot (today is compared with it). Left out: raw Parquet (silver only reads today's, which
    the run downloads itself) and older snapshots (gold reads their numbers from the manifests).
    About 0.9 GB instead of about 5 GB.
    Exception, same safety rule as retention: the raw of a day silver has NOT built yet is kept
    (a "collect only" day), or that day would never get its silver.
    """
    parsed = {k: p for k in keys if (p := _parse(k))}
    snapshot_days = [d for (t, d, f) in parsed.values()
                     if t == "silver/contracts_snapshot" and f.endswith(".parquet")]
    newest = max(snapshot_days, default=None)
    silver_built = {d for (t, d, f) in parsed.values()
                    if t == "silver/contracts_snapshot" and f == "_manifest.json"}
    out = {}
    for key, size in keys.items():
        if key in parsed and parsed[key][2].endswith(".parquet"):
            table, day, _ = parsed[key]
            if (table == "raw/contracts" and day in silver_built) or (
                table == "silver/contracts_snapshot" and day != newest
            ):
                continue
        out[key] = size
    return out


def pull(
    data_dir: Path,
    s3: Any = None,
    bucket: str | None = None,
    *,
    quick: bool = False,
    thin: bool = False,
    max_bytes: int | None = None,
) -> dict:
    """Download every bucket file that is missing or different locally (a fresh machine).

    quick=True compares by size only: no metadata request per file. For the daily cloud run, where
    the GitHub Actions cache already holds the lake and only the newest files can be missing. The
    bucket grows by about 10 files a day, and B2 gives 2,500 free metadata requests a day: a full
    check would pass that after some months.

    thin=True downloads only what a daily run reads (`needed_for_run`).

    max_bytes: a download budget. B2's free download is 1 GB a DAY (with $0 caps, a passed cap
    refuses every request: the 2026-11-29 cloud runs). A file that would pass the budget is left
    for the next run ("left" in the result); smallest files go first, so a budget run never
    wastes bytes on a half file. With the cache saved after every run, a big pull finishes over
    several days.
    """
    bucket = bucket or bucket_name()
    s3 = s3 or client()
    remote = bucket_keys(s3, bucket)
    if thin:
        remote = needed_for_run(remote)
    downloaded, left, skipped, total_bytes = [], [], 0, 0
    for key, size in sorted(remote.items(), key=lambda kv: (kv[1], kv[0])):
        path = data_dir / key
        same_size = path.exists() and path.stat().st_size == size
        if (quick and same_size) or (not quick and path.exists()
                                     and _same(s3, bucket, key, path, size)):
            skipped += 1
            continue
        if max_bytes is not None and total_bytes + size > max_bytes:
            left.append(key)
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + PART_SUFFIX)
        try:
            s3.download_file(bucket, key, str(tmp), Config=transfer_config())
        except BaseException:
            tmp.unlink(missing_ok=True)  # never cache or push a half-downloaded file
            raise
        tmp.replace(path)  # never leave a half-downloaded file under the real name
        downloaded.append(key)
        total_bytes += size
        log.info("downloaded %s (%.1f MB)", key, size / 1e6)
    log.info("pull: %d downloaded (%.1f MB), %d already here, %d left for the next run",
             len(downloaded), total_bytes / 1e6, skipped, len(left))
    return {"downloaded": downloaded, "skipped": skipped, "bytes": total_bytes, "left": left}


def missing_for_day(day: date, s3: Any = None, bucket: str | None = None) -> list[str]:
    """The files of a COMPLETE day that the bucket does not have. Empty list = the day is done.

    The gate of the cloud workflow: GitHub delays or drops scheduled runs, so it is scheduled
    several times a day and only the first run that finds today incomplete does the work.
    The bucket decides, not the cache: push runs only after dbt and the checks, so a run that
    failed half-way (raw collected, nothing pushed) leaves the day NOT done and a later run
    does it again (safe: every step replaces the day, never appends).
    """
    bucket = bucket or bucket_name()
    s3 = s3 or client()
    wanted = [f.format(d=f"ingest_date={day.isoformat()}") for f in DAY_FILES]
    have: set[str] = set()
    for folder in sorted({k.rsplit("/", 1)[0] for k in wanted}):  # one list request per table
        response = s3.list_objects_v2(Bucket=bucket, Prefix=f"{folder}/")
        have |= {obj["Key"] for obj in response.get("Contents", [])}
    return [k for k in wanted if k not in have]


def retention(
    data_dir: Path,
    windows: Windows,
    *,
    local: bool,
    in_bucket: bool,
    apply: bool,
    s3: Any = None,
    bucket: str | None = None,
) -> dict[str, list[str]]:
    """Delete what the policy drops. Without apply=True it only reports (a dry run)."""
    verb = "deleted" if apply else "would delete"
    result: dict[str, list[str]] = {}
    if local:
        files = local_keys(data_dir)
        doomed = to_delete(files, windows)
        for key in doomed:
            if apply:
                files[key].unlink()
            log.info("local: %s %s", verb, key)
        result["local"] = doomed
    if in_bucket:
        bucket = bucket or bucket_name()
        s3 = s3 or client()
        doomed = to_delete(bucket_keys(s3, bucket), windows)
        for key in doomed:
            if apply:
                s3.delete_object(Bucket=bucket, Key=key)
            log.info("bucket: %s %s", verb, key)
        result["bucket"] = doomed
    log.info(
        "retention (raw %d days, snapshots %d days)%s: %s",
        windows.raw_days, windows.snapshot_days, "" if apply else " DRY RUN",
        ", ".join(f"{where} {len(keys)} files" for where, keys in result.items()) or "nothing",
    )
    return result


def check(s3: Any = None, bucket: str | None = None) -> None:
    """Round trip with a tiny file: upload → list → download → compare → delete.

    Proves the key, the endpoint, the bucket name and the permissions (read, write, list, delete).
    """
    bucket = bucket or bucket_name()
    s3 = s3 or client()
    key = f"_checks/{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}.txt"
    body = f"secop-ledger storage check {datetime.now(UTC).isoformat()}".encode()

    s3.put_object(Bucket=bucket, Key=key, Body=body)
    log.info("uploaded s3://%s/%s (%d bytes)", bucket, key, len(body))

    listed = s3.list_objects_v2(Bucket=bucket, Prefix=key).get("Contents", [])
    if [o["Key"] for o in listed] != [key]:
        raise RuntimeError(f"the uploaded file is not in the listing: {listed}")
    log.info("listed it")

    downloaded = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    if downloaded != body:
        raise RuntimeError("the downloaded file is different from the uploaded one")
    log.info("downloaded it: same bytes")

    s3.delete_object(Bucket=bucket, Key=key)
    left = s3.list_objects_v2(Bucket=bucket, Prefix=key).get("Contents", [])
    if left:
        raise RuntimeError(f"the file is still there after delete: {left}")
    log.info("deleted it: bucket %s is ready (read, write, list, delete)", bucket)


# --- CLI -----------------------------------------------------------------------------------------

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Cloud storage (S3-compatible bucket).")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("check", help="upload, list, download and delete a tiny test file")
    sub.add_parser("push", help="upload new or changed files (what retention keeps)")
    pul = sub.add_parser("pull", help="download files that are missing or different locally")
    pul.add_argument("--quick", action="store_true",
                     help="compare by size only (no request per file): for the daily cloud run")
    pul.add_argument("--thin", action="store_true",
                     help="only what a daily run reads: no raw Parquet, only the newest snapshot")
    pul.add_argument("--max-mb", type=int,
                     help="download budget; past it, exit 6 and the next run continues")
    ret = sub.add_parser("retention", help="delete old raw days and old snapshots")
    ret.add_argument("--local", action="store_true", help="in the local data folder")
    ret.add_argument("--bucket", action="store_true", help="in the bucket")
    ret.add_argument("--apply", action="store_true", help="really delete (default: dry run)")
    don = sub.add_parser("done", help="is every file of the day in the bucket? exit 0 yes, 7 no")
    don.add_argument("--date", type=date.fromisoformat, default=date.today(),
                     help="the day to check (default: today, in the TZ of the machine)")
    args = parser.parse_args(argv)
    if args.command == "retention" and not (args.local or args.bucket):
        parser.error("retention needs --local, --bucket or both")

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    # boto3 logs every credential lookup at INFO; we only want its warnings.
    logging.getLogger("botocore").setLevel(logging.WARNING)
    try:
        data_dir = Settings.from_env().data_dir
        if args.command == "check":
            check()
        elif args.command == "push":
            push(data_dir, Windows.from_env())
        elif args.command == "pull":
            max_bytes = args.max_mb * 1_000_000 if args.max_mb else None
            result = pull(data_dir, quick=args.quick, thin=args.thin, max_bytes=max_bytes)
            if result["left"]:
                log.error("pull incomplete: %d files left after the %d MB budget; the next run "
                          "continues (B2 free download: 1 GB a day)", len(result["left"]),
                          args.max_mb)
                return EXIT_PULL_INCOMPLETE
        elif args.command == "done":
            missing = missing_for_day(args.date)
            if missing:
                log.info("%s is not done: %d of %d files missing in the bucket (first: %s)",
                         args.date, len(missing), len(DAY_FILES), missing[0])
                return EXIT_DAY_NOT_DONE
            log.info("%s is done: all %d files are in the bucket", args.date, len(DAY_FILES))
        else:
            retention(data_dir, Windows.from_env(), local=args.local, in_bucket=args.bucket,
                      apply=args.apply)
    except MissingSettingsError:
        log.exception("storage is not configured")
        return 1
    except Exception as error:
        log.exception("storage %s failed", args.command)
        log.error("reason: %s", explain(error))  # the last line: what the alert shows first
        return 3
    return 0


def explain(error: Exception) -> str:
    """One line a person can act on, for common bucket errors (the traceback stays in the log)."""
    response = getattr(error, "response", None) or {}
    code = str(response.get("Error", {}).get("Code", ""))
    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    if status == 403 or code in ("403", "AccessDenied", "Forbidden"):
        return ("the bucket refused the request (403): usually a B2 daily cap is used up "
                "(B2 web -> Caps & Alerts; resets 00:00 UTC = 19:00 Bogota), else a wrong or "
                "expired key")
    if code in ("SlowDown", "503") or status == 503:
        return "the bucket asked us to slow down (SlowDown) even after the retries; run again later"
    if code in ("InvalidAccessKeyId", "SignatureDoesNotMatch") or status == 401:
        return "the key is wrong: check AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY"
    if code == "NoSuchBucket":
        return "the bucket does not exist: check SECOP_BUCKET"
    return f"{type(error).__name__}: {error}"


if __name__ == "__main__":
    sys.exit(main())
