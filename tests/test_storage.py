"""Storage tests: the retention policy, and push / pull / retention on a FAKE S3 (moto).

No test talks to the real bucket: moto answers every S3 call in memory, and the real AWS_*
settings from .env are removed first, so a mistake can never reach Backblaze.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

from secop_ledger import storage
from secop_ledger.storage import Windows, local_keys, pull, push, retention, to_delete

BUCKET = "test-bucket"
D = [date(2026, 11, 20) + timedelta(days=i) for i in range(6)]  # 6 collected days


def day_keys(day: date, *, silver: bool = True, changes: bool = True) -> list[str]:
    """The keys one fully processed day writes."""
    d = f"ingest_date={day.isoformat()}"
    keys = [f"raw/contracts/{d}/part-00000.parquet", f"raw/contracts/{d}/_manifest.json"]
    if silver:
        keys += [
            f"silver/contracts_snapshot/{d}/part-00000.parquet",
            f"silver/contracts_snapshot/{d}/_manifest.json",
            f"silver/contracts_attributes/{d}/part-00000.parquet",
            f"silver/contracts_quarantine/{d}/part-00000.parquet",
        ]
    if changes:
        keys += [
            f"silver/contract_changes/{d}/part-00000.parquet",
            f"silver/contract_changes/{d}/_manifest.json",
        ]
    return keys


# --- The policy ----------------------------------------------------------------------------------

def test_keeps_the_newest_raw_and_snapshot_days_and_everything_else():
    keys = [k for day in D for k in day_keys(day)]
    doomed = to_delete(keys, Windows(raw_days=3, snapshot_days=4))

    assert doomed == sorted(
        [f"raw/contracts/ingest_date={d.isoformat()}/part-00000.parquet" for d in D[:3]]
        + [f"silver/contracts_snapshot/ingest_date={d.isoformat()}/part-00000.parquet"
           for d in D[:2]]
    )
    assert not any(k.endswith("_manifest.json") for k in doomed)  # the record of every run
    assert not any("attributes" in k or "changes" in k or "quarantine" in k for k in doomed)


def test_never_deletes_raw_that_silver_has_not_built():
    keys = [k for day in D[1:] for k in day_keys(day)] + day_keys(D[0], silver=False)
    doomed = to_delete(keys, Windows(raw_days=1, snapshot_days=1))
    assert f"raw/contracts/ingest_date={D[0].isoformat()}/part-00000.parquet" not in doomed


def test_never_deletes_a_snapshot_whose_changes_are_not_built():
    keys = [k for day in D[1:] for k in day_keys(day)] + day_keys(D[0], changes=False)
    doomed = to_delete(keys, Windows(raw_days=1, snapshot_days=1))
    assert f"silver/contracts_snapshot/ingest_date={D[0].isoformat()}/part-00000.parquet" \
        not in doomed


def test_windows_must_keep_at_least_one_day(monkeypatch):
    monkeypatch.setenv("SECOP_CLOUD_SNAPSHOT_DAYS", "0")
    with pytest.raises(ValueError, match="at least 1"):
        Windows.from_env()


# --- Fake lake and fake S3 -----------------------------------------------------------------------

def write_lake(root, days=D):
    for day in days:
        for key in day_keys(day):
            path = root / key
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(f"{key} content".encode())


@pytest.fixture
def s3(monkeypatch):
    for name in (*storage.REQUIRED_SETTINGS, "AWS_PROFILE", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws():
        client = boto3.client(
            "s3", region_name="us-east-1", endpoint_url="https://s3.amazonaws.com"
        )
        client.create_bucket(Bucket=BUCKET)
        yield client


WINDOWS = Windows(raw_days=2, snapshot_days=3)


def test_local_files_in_a_tmp_folder_are_never_pushed(tmp_path):
    write_lake(tmp_path, D[:1])
    tmp = tmp_path / "raw/contracts/ingest_date=2026-11-30.tmp/part-00000.parquet"
    tmp.parent.mkdir(parents=True)
    tmp.write_bytes(b"half written")
    assert not any(".tmp" in k for k in local_keys(tmp_path))


def test_push_uploads_only_what_retention_keeps_and_is_idempotent(tmp_path, s3):
    write_lake(tmp_path)
    first = push(tmp_path, WINDOWS, s3=s3, bucket=BUCKET)

    in_bucket = set(storage.bucket_keys(s3, BUCKET))
    assert in_bucket == set(local_keys(tmp_path)) - set(to_delete(local_keys(tmp_path), WINDOWS))
    assert f"raw/contracts/ingest_date={D[0].isoformat()}/part-00000.parquet" not in in_bucket
    assert first["uploaded"]

    second = push(tmp_path, WINDOWS, s3=s3, bucket=BUCKET)
    assert second["uploaded"] == []  # same files: nothing to upload again


def test_push_uploads_a_rebuilt_file_with_the_same_size(tmp_path, s3):
    write_lake(tmp_path)
    push(tmp_path, WINDOWS, s3=s3, bucket=BUCKET)

    key = f"silver/contract_changes/ingest_date={D[-1].isoformat()}/part-00000.parquet"
    original = (tmp_path / key).read_bytes()
    rebuilt = bytes(reversed(original))  # same size, different content
    (tmp_path / key).write_bytes(rebuilt)

    assert push(tmp_path, WINDOWS, s3=s3, bucket=BUCKET)["uploaded"] == [key]
    assert s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == rebuilt


def test_pull_rebuilds_the_lake_on_an_empty_machine(tmp_path, s3):
    pc, runner = tmp_path / "pc", tmp_path / "runner"
    write_lake(pc)
    push(pc, WINDOWS, s3=s3, bucket=BUCKET)

    result = pull(runner, s3=s3, bucket=BUCKET)
    assert set(local_keys(runner)) == set(storage.bucket_keys(s3, BUCKET))
    assert not list(runner.rglob("*.part"))  # no half-downloaded files left
    for key in local_keys(runner):
        assert (runner / key).read_bytes() == (pc / key).read_bytes()

    assert pull(runner, s3=s3, bucket=BUCKET)["downloaded"] == []  # nothing new
    assert result["downloaded"]


class NoHeadS3:
    """Wraps the fake S3 and fails on any per-file metadata request."""

    def __init__(self, s3):
        self.s3 = s3

    def __getattr__(self, name):
        if name == "head_object":
            raise AssertionError("quick pull must not ask for metadata per file")
        return getattr(self.s3, name)


def test_quick_pull_downloads_only_missing_files_without_a_request_per_file(tmp_path, s3):
    pc, runner = tmp_path / "pc", tmp_path / "runner"
    write_lake(pc)
    push(pc, WINDOWS, s3=s3, bucket=BUCKET)
    pull(runner, s3=s3, bucket=BUCKET)  # yesterday's cache
    missing = sorted(local_keys(runner))[-1]
    (runner / missing).unlink()  # a day the cache doesn't have yet

    result = pull(runner, s3=NoHeadS3(s3), bucket=BUCKET, quick=True)

    assert result["downloaded"] == [missing]
    assert set(local_keys(runner)) == set(storage.bucket_keys(s3, BUCKET))


def test_thin_keeps_what_a_run_reads_and_drops_raw_parquet_and_old_snapshots():
    keys = {k: 1 for day in D for k in day_keys(day)}
    thin = storage.needed_for_run(keys)

    assert not [k for k in thin if k.startswith("raw/") and k.endswith(".parquet")]
    snapshots = [k for k in thin if "contracts_snapshot" in k and k.endswith(".parquet")]
    assert snapshots == [f"silver/contracts_snapshot/ingest_date={D[-1]}/part-00000.parquet"]
    for k in keys:  # every manifest, attribute delta, change event and quarantine file stays
        if k.endswith("_manifest.json") or any(
            t in k for t in ("contracts_attributes", "contract_changes", "contracts_quarantine")
        ):
            assert k in thin


def test_thin_keeps_the_raw_of_a_day_silver_has_not_built():
    # A "collect only" day (the pull was incomplete): raw in the bucket, no silver yet.
    keys = {k: 1 for day in D[:-1] for k in day_keys(day)}
    keys |= {k: 1 for k in day_keys(D[-1], silver=False, changes=False)}
    thin = storage.needed_for_run(keys)

    raw = [k for k in thin if k.startswith("raw/") and k.endswith(".parquet")]
    assert raw == [f"raw/contracts/ingest_date={D[-1]}/part-00000.parquet"]


def test_a_pull_stopped_by_its_budget_continues_on_the_next_run(tmp_path, s3):
    pc, runner = tmp_path / "pc", tmp_path / "runner"
    write_lake(pc)
    push(pc, WINDOWS, s3=s3, bucket=BUCKET)
    everything = storage.bucket_keys(s3, BUCKET)
    budget = sum(everything.values()) // 2

    first = pull(runner, s3=s3, bucket=BUCKET, quick=True, max_bytes=budget)
    assert first["left"] and first["bytes"] <= budget  # stopped BEFORE passing the budget

    second = pull(runner, s3=s3, bucket=BUCKET, quick=True)  # the next run (the cache kept day 1)
    assert sorted(second["downloaded"]) == sorted(first["left"])
    assert set(local_keys(runner)) == set(everything)


def test_a_failed_download_leaves_no_part_file(tmp_path, s3):
    write_lake(tmp_path / "pc", D[:1])
    push(tmp_path / "pc", WINDOWS, s3=s3, bucket=BUCKET)

    class Refusing(NoHeadS3):  # like B2 after the daily cap: every download refused
        def download_file(self, bucket, key, filename, **kwargs):
            Path(filename).write_bytes(b"half")  # the transfer had started
            raise RuntimeError("403 Forbidden")

    with pytest.raises(RuntimeError):
        pull(tmp_path / "runner", s3=Refusing(s3), bucket=BUCKET, quick=True)
    assert not list((tmp_path / "runner").rglob("*.part"))
    assert local_keys(tmp_path / "runner") == {}


def test_bucket_errors_are_explained_in_one_line():
    from botocore.exceptions import ClientError

    def client_error(code, status):
        return ClientError({"Error": {"Code": code},
                            "ResponseMetadata": {"HTTPStatusCode": status}}, "HeadObject")

    # The 2026-11-29 cloud run: a HEAD after the daily cap = a bare 403.
    assert "Caps & Alerts" in storage.explain(client_error("403", 403))
    assert "SlowDown" in storage.explain(client_error("SlowDown", 503))
    assert "SECOP_BUCKET" in storage.explain(client_error("NoSuchBucket", 404))
    assert storage.explain(ValueError("x")) == "ValueError: x"


def test_big_files_move_in_few_large_parts():
    # The first cloud run died on B2's SlowDown: 8 MB parts, 10 at a time, 2 tries.
    cfg = storage.transfer_config()
    assert cfg.multipart_chunksize == 100 * 1024 * 1024
    assert cfg.max_request_concurrency == 4


def test_retention_is_a_dry_run_unless_applied(tmp_path, s3):
    write_lake(tmp_path)
    for key, path in local_keys(tmp_path).items():  # put EVERYTHING in the bucket
        s3.upload_file(str(path), BUCKET, key)
    before_local = set(local_keys(tmp_path))
    before_bucket = set(storage.bucket_keys(s3, BUCKET))

    planned = retention(tmp_path, WINDOWS, local=True, in_bucket=True, apply=False,
                        s3=s3, bucket=BUCKET)
    assert planned["local"] and planned["bucket"]
    assert set(local_keys(tmp_path)) == before_local
    assert set(storage.bucket_keys(s3, BUCKET)) == before_bucket

    retention(tmp_path, WINDOWS, local=True, in_bucket=True, apply=True, s3=s3, bucket=BUCKET)
    assert set(local_keys(tmp_path)) == before_local - set(planned["local"])
    assert set(storage.bucket_keys(s3, BUCKET)) == before_bucket - set(planned["bucket"])
    assert to_delete(local_keys(tmp_path), WINDOWS) == []  # running it again deletes nothing


# --- The gate of the cloud workflow (is today already done?) -------------------------------------

def test_a_day_is_done_only_when_every_file_of_it_is_in_the_bucket(tmp_path, s3):
    write_lake(tmp_path, D[-1:])
    assert len(storage.missing_for_day(D[-1], s3=s3, bucket=BUCKET)) == len(storage.DAY_FILES)

    push(tmp_path, WINDOWS, s3=s3, bucket=BUCKET)
    assert storage.missing_for_day(D[-1], s3=s3, bucket=BUCKET) == []
    assert storage.missing_for_day(D[-2], s3=s3, bucket=BUCKET)  # another day: not done


def test_a_collect_only_or_half_pushed_day_is_not_done(tmp_path, s3):
    # "collect only" (incomplete pull): only the raw day reached the bucket
    for key in day_keys(D[0], silver=False, changes=False):
        s3.put_object(Bucket=BUCKET, Key=key, Body=b"x")
    missing = storage.missing_for_day(D[0], s3=s3, bucket=BUCKET)
    assert missing and not any(k.startswith("raw/") for k in missing)

    # a push that died before the last file: the newest snapshot is missing
    keys = [k for k in day_keys(D[1]) if not k.endswith("contracts_snapshot/ingest_date="
                                                        f"{D[1].isoformat()}/part-00000.parquet")]
    for key in keys:
        s3.put_object(Bucket=BUCKET, Key=key, Body=b"x")
    assert storage.missing_for_day(D[1], s3=s3, bucket=BUCKET) == [
        f"silver/contracts_snapshot/ingest_date={D[1].isoformat()}/part-00000.parquet"
    ]


def test_day_files_are_the_files_a_complete_day_writes():
    d = f"ingest_date={D[0].isoformat()}"
    assert sorted(f.format(d=d) for f in storage.DAY_FILES) == sorted(day_keys(D[0]))
