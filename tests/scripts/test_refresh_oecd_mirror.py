"""Tests for the R2 mirror refresher in `scripts.mirror.refresh_oecd_mirror`.

OECD and R2 are faked: the package calls the script makes are replaced on its
module, and the S3 client is an in-memory bucket.
"""

# The fake S3 client takes boto3's CamelCase keyword arguments.
# ruff: noqa: N803

import dataclasses
import hashlib
import io
import json
import logging
import os
import zipfile
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from oda_reader._cache.manager import Delivery
from oda_reader.download.download_tools import (
    BULK_DATASETS,
    BulkProbe,
    _encode_url_path,
    _finalize_resolved_url,
)
from oda_reader.download.mirror import (
    MANIFEST_KEY,
    MIRROR_ENV_VAR,
    MirrorFile,
    MirrorManifest,
    dump_manifest,
    parse_manifest,
)
from oda_reader.exceptions import BulkDownloadChallengeError
from scripts.mirror import refresh_oecd_mirror as refresher

_BUCKET = "test-bucket"
_T0 = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
# When objects the test puts in the bucket directly were written.
_LONG_AGO = _T0 - timedelta(days=30)
_LEASE = ("put", refresher.LOCK_KEY)


class _NoSuchKeyError(Exception):
    pass


class _ClientError(Exception):
    def __init__(self, code: str, status: int) -> None:
        super().__init__(f"{status} {code}")
        self.response = {
            "Error": {"Code": code},
            "ResponseMetadata": {"HTTPStatusCode": status},
        }


class FakeS3:
    """An in-memory bucket with the boto3 calls the refresher makes."""

    class exceptions:  # noqa: N801 - mirrors boto3's `client.exceptions`
        NoSuchKey = _NoSuchKeyError
        ClientError = _ClientError

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.meta: dict[str, dict] = {}
        # Write times of objects the refresher wrote; others date from _LONG_AGO.
        self.modified: dict[str, datetime] = {}
        self.ops: list[tuple[str, str]] = []
        # Uploads under this key prefix lose their last byte in storage.
        self.truncate: str | None = None
        # Run after each upload or manifest write, standing in for another
        # process mid-run.
        self.on_upload: Callable[[], None] | None = None
        self.on_manifest: Callable[[], None] | None = None
        self.on_delete: Callable[[], None] | None = None

    def etag(self, key: str) -> str:
        return f'"{hashlib.sha256(self.objects[key]).hexdigest()[:32]}"'

    def get_object(self, *, Bucket, Key):
        assert Bucket == _BUCKET
        if Key not in self.objects:
            raise _NoSuchKeyError(Key)
        body = self.objects[Key]
        return {
            "Body": type("Body", (), {"read": lambda _self: body})(),
            "ETag": self.etag(Key),
        }

    def put_object(
        self,
        *,
        Bucket,
        Key,
        Body,
        ContentType,
        CacheControl=None,
        IfMatch=None,
        IfNoneMatch=None,
    ):
        """Write *Key*, evaluating R2's write conditions against stored state."""
        assert Bucket == _BUCKET
        assert IfNoneMatch in (None, "*")
        exists = Key in self.objects
        if (IfNoneMatch == "*" and exists) or (
            IfMatch is not None and (not exists or self.etag(Key) != IfMatch)
        ):
            raise _ClientError("PreconditionFailed", 412)
        self.objects[Key] = Body
        self.meta[Key] = {"ContentType": ContentType, "CacheControl": CacheControl}
        self.modified[Key] = _T0
        self.ops.append(("put", Key))
        etag = self.etag(Key)
        if Key == MANIFEST_KEY and self.on_manifest is not None:
            hook, self.on_manifest = self.on_manifest, None
            hook()
        return {"ETag": etag}

    def upload_file(self, Filename, Bucket, Key, ExtraArgs):
        assert Bucket == _BUCKET
        body = Path(Filename).read_bytes()
        if self.truncate is not None and Key.startswith(self.truncate):
            body = body[:-1]
        self.objects[Key] = body
        self.meta[Key] = ExtraArgs
        self.modified[Key] = _T0
        self.ops.append(("upload", Key))
        if self.on_upload is not None:
            self.on_upload()

    def head_object(self, *, Bucket, Key):
        assert Bucket == _BUCKET
        if Key not in self.objects:
            raise _ClientError("404", 404)
        return {
            "ContentLength": len(self.objects[Key]),
            "ETag": self.etag(Key),
            **self.meta.get(Key, {}),
        }

    def copy_object(
        self, *, Bucket, Key, CopySource, MetadataDirective, ContentType, **extra
    ):
        """Copy an object onto itself, as R2 does to rewrite its metadata."""
        assert Bucket == _BUCKET
        assert CopySource == {"Bucket": Bucket, "Key": Key}
        assert MetadataDirective == "REPLACE"
        if Key not in self.objects:
            raise _ClientError("NoSuchKey", 404)
        self.meta[Key] = {"ContentType": ContentType, **extra}
        self.modified[Key] = _T0
        self.ops.append(("copy", Key))

    def delete_object(self, *, Bucket, Key):
        assert Bucket == _BUCKET
        del self.objects[Key]
        self.ops.append(("delete", Key))
        if self.on_delete is not None:
            self.on_delete()

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        objects, modified = self.objects, self.modified

        class Paginator:
            def paginate(self, *, Bucket, Prefix):
                keys = sorted(k for k in objects if k.startswith(Prefix))
                # Two pages, so the refresher must walk every page.
                half = len(keys) // 2
                return [
                    {"Contents": [_listing(k) for k in keys[:half]]},
                    {"Contents": [_listing(k) for k in keys[half:]]},
                ]

        def _listing(key):
            return {"Key": key, "LastModified": modified.get(key, _LONG_AGO)}

        return Paginator()

    def manifest(self) -> MirrorManifest:
        return parse_manifest(self.objects[MANIFEST_KEY])

    def write_manifest(self, files: dict[str, MirrorFile]) -> None:
        manifest = MirrorManifest(generated_at=_T0, attribution="x", files=files)
        self.objects[MANIFEST_KEY] = dump_manifest(manifest).encode()

    def lease(self) -> refresher._Lease:
        return refresher._Lease.parse(self.objects[refresher.LOCK_KEY])

    def write_lease(
        self, *, owner="other", expires_at=_T0 + timedelta(hours=6), released=False
    ) -> None:
        lease = refresher._Lease(
            owner=owner,
            host="other-mac",
            started_at=_T0,
            expires_at=expires_at,
            released=released,
        )
        self.objects[refresher.LOCK_KEY] = lease.dump()


@dataclasses.dataclass
class FakeFile:
    """What fake OECD serves for one dataset."""

    url: str
    release: str | None
    probe: str | None
    body: bytes
    served: str | None = None  # token on the download; defaults to `probe`
    validator: bool = True  # whether the download carries ETag or Last-Modified
    challenge: bool = False
    probe_refused: bool = False  # whether OECD refuses the version request
    last_modified: str | None = None  # the Last-Modified header OECD sends


@dataclasses.dataclass
class FakeOecd:
    files: dict[str, FakeFile]
    downloads: list[str]


def _url(dataset: str) -> str:
    return _finalize_resolved_url(
        f"https://webfs-dcd.oecd.org/files/{dataset} data.zip"
    )


@pytest.fixture
def oecd(monkeypatch):
    """Fake OECD for every dataset, with a log of the downloads it served."""
    files = {
        name: FakeFile(
            url=_url(name),
            release="v20261006",
            probe=f'"{name}-1"',
            body=_zip(name.encode()),
        )
        for name in BULK_DATASETS
    }
    by_url = {f.url: f for f in files.values()}
    downloads: list[str] = []

    def resolve(flow_url, label, latest_flow=None, *, bypass_annotation_cache=False):
        assert bypass_annotation_cache
        name = next(n for n, a in BULK_DATASETS.items() if a == (flow_url, label))
        return files[name].url, files[name].release

    def stream(url, headers, path, **kwargs):
        assert not kwargs, "the refresher must use the OECD validator"
        f = by_url[url]
        downloads.append(url)
        if f.challenge:
            raise BulkDownloadChallengeError(
                status_code=403, url=url, body="", cf_ray="abc"
            )
        path.write_bytes(f.body)
        if not f.validator:
            return None
        return Delivery(f.served or f.probe, "etag", f.last_modified)

    def probe(url):
        f = by_url[url]
        if f.probe_refused:
            return BulkProbe(None, refused=True)
        if f.probe is None:
            return BulkProbe(None)
        return BulkProbe((f.probe, "etag"), last_modified=f.last_modified)

    monkeypatch.setattr(refresher, "_resolve_bulk_file", resolve)
    monkeypatch.setattr(refresher, "_probe_bulk_file", probe)
    monkeypatch.setattr(refresher, "_stream_to_file", stream)
    ticks = iter(_T0 + timedelta(hours=i) for i in range(1, 1000))
    monkeypatch.setattr(refresher, "_now", lambda: next(ticks))

    return FakeOecd(files=files, downloads=downloads)


def _zip(content: bytes) -> bytes:
    """A zip holding *content*, the same bytes for the same content."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(zipfile.ZipInfo("data.csv"), content)
    return buffer.getvalue()


def _entry(dataset: str, body: bytes, *, token: str, checked_at=_T0) -> MirrorFile:
    sha = hashlib.sha256(body).hexdigest()
    return MirrorFile(
        token=token,
        token_kind="etag",
        label_release="v20260901",
        object=f"oecd/{dataset}/{sha}.zip",
        size=len(body),
        sha256=sha,
        checked_at=checked_at,
    )


def _run(s3, *datasets, dry_run=False):
    return refresher.refresh_mirror(
        s3, bucket=_BUCKET, datasets=list(datasets), dry_run=dry_run
    )


def _prune(s3, *datasets, dry_run=False):
    return refresher.prune_mirror(
        s3, bucket=_BUCKET, datasets=list(datasets), dry_run=dry_run
    )


def _published_lines(capsys) -> list[dict]:
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    return [line for line in lines if line["event"] == refresher.PUBLISHED_EVENT]


def test_new_file_is_uploaded_then_listed_under_its_oecd_url(oecd):
    oecd.files["crs"].last_modified = "Thu, 08 Oct 2026 09:15:00 GMT"
    s3 = FakeS3()

    assert _run(s3, "crs") == []

    url = oecd.files["crs"].url
    assert url == "https://webfs-dcd.oecd.org/files/crs%20data.zip"
    manifest = s3.manifest()
    assert list(manifest.files) == [_encode_url_path(url)]
    entry = manifest.files[url]
    sha = hashlib.sha256(_zip(b"crs")).hexdigest()
    assert entry == MirrorFile(
        token='"crs-1"',
        token_kind="etag",
        label_release="v20261006",
        object=f"oecd/crs/{sha}.zip",
        size=len(_zip(b"crs")),
        sha256=sha,
        # The first clock reading takes the lease, the second starts the
        # download.
        checked_at=_T0 + timedelta(hours=2),
        last_modified="Thu, 08 Oct 2026 09:15:00 GMT",
    )
    assert manifest.attribution == refresher.ATTRIBUTION
    assert s3.objects[entry.object] == _zip(b"crs")
    assert s3.meta[entry.object] == {
        "ContentType": "application/zip",
        "CacheControl": "public, max-age=31536000, immutable",
    }
    assert s3.meta[MANIFEST_KEY]["CacheControl"] == "public, max-age=300"
    assert s3.ops == [_LEASE, ("upload", entry.object), ("put", MANIFEST_KEY), _LEASE]
    assert s3.lease().released


_OCT = "Thu, 08 Oct 2026 09:15:00 GMT"
_SEP = "Tue, 01 Sep 2026 07:00:00 GMT"


@pytest.mark.parametrize(
    ("recorded", "probed", "kept", "warns"),
    [
        pytest.param(None, None, None, False, id="none-recorded-none-sent"),
        pytest.param(None, _OCT, _OCT, False, id="missing-is-filled"),
        pytest.param(_SEP, _SEP, _SEP, False, id="same-is-kept"),
        pytest.param(_SEP, _OCT, _SEP, True, id="different-is-kept-and-logged"),
        pytest.param(_SEP, None, _SEP, False, id="unsent-is-kept"),
    ],
)
def test_unchanged_token_stamps_checked_at_label_release_and_last_modified(
    oecd, caplog, recorded, probed, kept, warns
):
    oecd.files["dac1"].last_modified = probed
    s3 = FakeS3()
    url = oecd.files["dac1"].url
    old = dataclasses.replace(
        _entry("dac1", _zip(b"dac1"), token='"dac1-1"'), last_modified=recorded
    )
    s3.write_manifest({url: old})
    s3.objects[old.object] = _zip(b"dac1")

    assert _run(s3, "dac1") == []

    assert oecd.downloads == []
    assert s3.manifest().files[url] == dataclasses.replace(
        old,
        label_release="v20261006",
        checked_at=_T0 + timedelta(hours=2),
        last_modified=kept,
    )
    assert s3.ops == [_LEASE, ("put", MANIFEST_KEY), _LEASE]
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == warns


def test_downloaded_token_differing_from_probe_drops_label_release(oecd):
    oecd.files["dac2a"].served = '"dac2a-2"'
    s3 = FakeS3()

    _run(s3, "dac2a")

    entry = s3.manifest().files[oecd.files["dac2a"].url]
    assert entry.token == '"dac2a-2"'
    assert entry.label_release is None


@pytest.mark.parametrize("missing", ["probe", "download"])
def test_missing_validator_refuses_the_entry(oecd, missing):
    f = oecd.files["dac2b"]
    if missing == "probe":
        f.probe = None
    else:
        f.validator = False
    s3 = FakeS3()

    assert _run(s3, "dac2b", "dac1") == ["dac2b"]

    files = s3.manifest().files
    assert f.url not in files
    assert oecd.files["dac1"].url in files
    assert not any(k.startswith("oecd/dac2b/") for k in s3.objects)


def test_refused_probe_fails_the_dataset_naming_the_refusal(oecd, caplog):
    oecd.files["dac2b"].probe_refused = True
    s3 = FakeS3()

    assert _run(s3, "dac2b", "dac1") == ["dac2b"]

    assert oecd.files["dac2b"].url not in s3.manifest().files
    # The runbook and both alert texts tell the reader to look for this phrase.
    assert "refused the version request" in caplog.text


@pytest.mark.parametrize("fault", ["challenge", "corrupt payload"])
def test_failed_download_leaves_entry_untouched_and_processes_the_rest(oecd, fault):
    if fault == "challenge":
        oecd.files["crs"].challenge = True
    else:
        oecd.files["crs"].body = b"<html>Just a moment...</html>"
    oecd.files["crs"].probe = '"crs-2"'
    s3 = FakeS3()
    crs_url = oecd.files["crs"].url
    old = _entry("crs", _zip(b"old crs"), token='"crs-1"')
    s3.write_manifest({crs_url: old})
    s3.objects[old.object] = _zip(b"old crs")

    assert _run(s3, "crs", "multisystem") == ["crs"]

    files = s3.manifest().files
    assert files[crs_url] == old
    assert oecd.files["multisystem"].url in files
    assert [k for k in s3.objects if k.startswith("oecd/crs/")] == [old.object]
    assert s3.objects[old.object] == _zip(b"old crs")


def _seed_for_prune(s3, oecd):
    """A bucket whose crs objects span every case a prune decides on."""
    url = oecd.files["crs"].url
    named = _entry("crs", _zip(b"crs v3"), token='"crs-3"')
    old = _entry("crs", _zip(b"crs v1"), token='"crs-1"')
    # Written six days ago, inside the age a prune keeps.
    young = _entry("crs", _zip(b"crs v2"), token='"crs-2"')
    other = _entry("dac1", _zip(b"dac1 v0"), token='"dac1-0"')
    s3.write_manifest({url: named})
    for e, body in [
        (named, _zip(b"crs v3")),
        (old, _zip(b"crs v1")),
        (young, _zip(b"crs v2")),
        (other, _zip(b"dac1 v0")),
    ]:
        s3.objects[e.object] = body
    s3.modified[young.object] = _T0 - timedelta(days=6)
    return named, old, young, other


def test_prune_deletes_only_unnamed_objects_older_than_seven_days(oecd):
    s3 = FakeS3()
    named, old, young, other = _seed_for_prune(s3, oecd)

    assert _prune(s3, "crs") == [old.object]

    assert set(s3.objects) == {
        refresher.LOCK_KEY,
        MANIFEST_KEY,
        named.object,
        young.object,
        other.object,
    }
    assert s3.ops == [_LEASE, ("delete", old.object), _LEASE]
    assert s3.lease().released


def test_prune_dry_run_lists_and_writes_nothing(oecd):
    s3 = FakeS3()
    _, old, _, other = _seed_for_prune(s3, oecd)
    before = dict(s3.objects)

    assert _prune(s3, "crs", "dac1", dry_run=True) == [old.object, other.object]

    assert s3.ops == []
    assert s3.objects == before


@pytest.mark.parametrize("change", ["manifest", "lease"])
def test_prune_stops_when_the_manifest_or_lease_changes(oecd, change):
    s3 = FakeS3()
    _, old, _, other = _seed_for_prune(s3, oecd)

    def hook():
        if change == "manifest":
            # A run publishes an entry naming the dac1 object between deletes.
            s3.write_manifest({oecd.files["dac1"].url: other})
        else:
            s3.write_lease(owner="newer")

    s3.on_delete = hook

    with pytest.raises(refresher.RefreshConflictError):
        _prune(s3, "crs", "dac1")

    assert [op for op in s3.ops if op[0] == "delete"] == [("delete", old.object)]
    assert other.object in s3.objects


def test_prune_without_a_manifest_deletes_nothing(oecd):
    s3 = FakeS3()
    old = _entry("crs", _zip(b"crs v1"), token='"crs-1"')
    s3.objects[old.object] = _zip(b"crs v1")

    assert _prune(s3, "crs") == []

    assert old.object in s3.objects


def test_refresh_keeps_replaced_objects(oecd):
    oecd.files["crs"].probe = '"crs-3"'
    s3 = FakeS3()
    url = oecd.files["crs"].url
    previous = _entry("crs", _zip(b"crs v2"), token='"crs-2"')
    older = _entry("crs", _zip(b"crs v1"), token='"crs-1"')
    s3.write_manifest({url: previous})
    s3.objects[previous.object] = _zip(b"crs v2")
    s3.objects[older.object] = _zip(b"crs v1")

    _run(s3, "crs")

    current = s3.manifest().files[url]
    assert s3.ops == [_LEASE, ("upload", current.object), ("put", MANIFEST_KEY), _LEASE]
    assert {previous.object, older.object} <= set(s3.objects)


def test_overlapping_runs_after_a_lease_takeover_keep_every_published_object(oecd):
    # Run A publishes crs v2, then stalls past its lease's expiry. Run B takes
    # the lease over and finds OECD back on the bytes of crs v1, whose object
    # the bucket still holds, so B publishes an entry naming that object.
    oecd.files["crs"].probe = '"crs-2"'
    oecd.files["crs"].body = _zip(b"crs v2")
    s3 = FakeS3()
    url = oecd.files["crs"].url
    v1 = _entry("crs", _zip(b"crs v1"), token='"crs-1"')
    v0 = _entry("crs", _zip(b"crs v0"), token='"crs-0"')
    s3.write_manifest({url: v0})
    s3.objects[v0.object] = _zip(b"crs v0")
    s3.objects[v1.object] = _zip(b"crs v1")
    results = []

    def run_b():
        oecd.files["crs"].probe = '"crs-1b"'
        oecd.files["crs"].body = _zip(b"crs v1")
        results.append(_run(s3, "crs"))

    s3.on_manifest = run_b

    results.append(_run(s3, "crs"))

    assert results == [[], []]
    published = s3.manifest().files[url]
    assert published.object == v1.object
    assert published.object in s3.objects


def test_prune_that_takes_over_a_stalled_refresh_keeps_the_object_it_reuses(oecd):
    # The refresh downloads crs bytes whose object the bucket has held,
    # unnamed, for a month. It stalls past its lease's expiry, and a prune
    # takes the lease over before the refresh publishes.
    oecd.files["crs"].body = _zip(b"crs v1")
    s3 = FakeS3()
    reused = _entry("crs", _zip(b"crs v1"), token='"crs-1"')
    s3.write_manifest({})
    s3.objects[reused.object] = _zip(b"crs v1")
    s3.meta[reused.object] = {"ContentType": "application/zip", "Metadata": {"a": "b"}}

    def prune():
        s3.on_upload = None
        s3.write_lease(expires_at=_T0)
        _prune(s3, "crs")

    s3.on_upload = prune

    with pytest.raises(refresher.RefreshConflictError):
        _run(s3, "crs", "dac1")

    assert reused.object in s3.objects
    assert s3.meta[reused.object]["Metadata"] == {"a": "b"}
    assert s3.manifest().files == {}


def test_moved_url_replaces_the_old_entry_and_keeps_its_object(oecd):
    s3 = FakeS3()
    retired = _url("dac1-old")
    old = _entry("dac1", _zip(b"old dac1"), token='"dac1-0"')
    s3.write_manifest({retired: old})
    s3.objects[old.object] = _zip(b"old dac1")

    _run(s3, "dac1")

    files = s3.manifest().files
    assert list(files) == [oecd.files["dac1"].url]
    assert old.object in s3.objects


def test_dry_run_writes_and_downloads_nothing(oecd):
    s3 = FakeS3()
    url = oecd.files["dac1"].url
    s3.write_manifest({url: _entry("dac1", _zip(b"dac1"), token='"dac1-1"')})
    before = dict(s3.objects)

    assert _run(s3, "dac1", "crs", dry_run=True) == []

    assert oecd.downloads == []
    assert s3.ops == []
    assert s3.objects == before


@pytest.mark.parametrize(
    ("outcome", "published"),
    [("complete", True), ("dataset failed", False), ("dry run", False)],
)
def test_published_line_marks_only_a_complete_publish(oecd, capsys, outcome, published):
    if outcome == "dataset failed":
        oecd.files["dac2a"].challenge = True
    s3 = FakeS3()

    _run(s3, "dac1", "dac2a", dry_run=outcome == "dry run")

    lines = _published_lines(capsys)
    if not published:
        assert lines == []
        return
    assert lines == [
        {
            "severity": "INFO",
            "message": lines[0]["message"],
            "event": "oda_mirror_manifest_published",
            "generated_at": s3.manifest().generated_at.isoformat(),
            "datasets": ["dac1", "dac2a"],
            "entries": 2,
        }
    ]


def test_conflicted_publish_prints_no_published_line(oecd, capsys):
    s3 = FakeS3()
    s3.on_upload = lambda: s3.write_manifest({})

    with pytest.raises(refresher.RefreshConflictError):
        _run(s3, "dac1")

    assert _published_lines(capsys) == []


def test_main_turns_mirror_off_and_exits_non_zero_on_failure(oecd, monkeypatch):
    monkeypatch.setenv(MIRROR_ENV_VAR, "https://bulk.example.org/oecd/")
    monkeypatch.setenv("R2_BUCKET", _BUCKET)
    oecd.files["dac1"].challenge = True
    s3 = FakeS3()
    monkeypatch.setattr(refresher, "_client_from_env", lambda: s3)

    assert refresher.main(["--dataset", "dac1", "--dataset", "dac2a"]) == 1

    assert os.environ[MIRROR_ENV_VAR] == "off"
    assert list(s3.manifest().files) == [oecd.files["dac2a"].url]
    assert refresher.main(["--dataset", "dac2a"]) == 0
    stale = "oecd/dac2a/stale.zip"
    s3.objects[stale] = b"stale"
    assert refresher.main(["--prune"]) == 0
    assert stale not in s3.objects


def test_entry_waits_for_its_object_in_the_bucket(oecd):
    oecd.files["dac1"].probe = '"dac1-2"'
    oecd.files["dac1"].body = _zip(b"dac1 v2")
    s3 = FakeS3()
    url = oecd.files["dac1"].url
    old = _entry("dac1", _zip(b"dac1"), token='"dac1-1"')
    s3.write_manifest({url: old})
    s3.truncate = "oecd/dac1/"

    assert _run(s3, "dac1", "multisystem") == ["dac1"]

    files = s3.manifest().files
    assert files[url] == old
    assert oecd.files["multisystem"].url in files


@pytest.mark.parametrize(
    ("probe", "stored"),
    [
        ('"dac1-1"', None),
        ('"dac1-1"', _zip(b"dac1")[:-1]),
        # OECD serves the same bytes under a new token.
        ('"dac1-2"', None),
    ],
    ids=["unchanged token, missing", "unchanged token, short", "new token, missing"],
)
def test_object_the_bucket_lost_is_uploaded_again(oecd, probe, stored):
    oecd.files["dac1"].probe = probe
    s3 = FakeS3()
    url = oecd.files["dac1"].url
    old = _entry("dac1", _zip(b"dac1"), token='"dac1-1"')
    s3.write_manifest({url: old})
    if stored is not None:
        s3.objects[old.object] = stored

    assert _run(s3, "dac1") == []

    assert oecd.downloads == [url]
    assert s3.objects[old.object] == _zip(b"dac1")
    assert ("upload", old.object) in s3.ops
    assert s3.manifest().files[url] == dataclasses.replace(
        old,
        token=probe,
        label_release="v20261006",
        checked_at=_T0 + timedelta(hours=2),
    )


def test_live_lease_blocks_a_run_before_any_write(oecd):
    s3 = FakeS3()
    s3.write_manifest({})
    s3.write_lease()
    before = dict(s3.objects)

    with pytest.raises(refresher.RefreshConflictError):
        _run(s3, "dac1")

    assert oecd.downloads == []
    assert s3.ops == []
    assert s3.objects == before


@pytest.mark.parametrize("state", ["expired", "released"])
def test_expired_or_released_lease_is_taken_over(oecd, state):
    s3 = FakeS3()
    if state == "expired":
        s3.write_lease(expires_at=_T0)
    else:
        s3.write_lease(released=True)

    assert _run(s3, "dac1") == []

    assert s3.ops[0] == _LEASE
    assert oecd.files["dac1"].url in s3.manifest().files
    lease = s3.lease()
    assert lease.owner != "other"
    assert lease.released


@pytest.mark.parametrize("start", ["manifest", "empty bucket"])
def test_manifest_changed_during_the_run_aborts_publish(oecd, start):
    oecd.files["crs"].probe = '"crs-3"'
    s3 = FakeS3()
    url = oecd.files["crs"].url
    if start == "manifest":
        s3.write_manifest({url: _entry("crs", _zip(b"crs v2"), token='"crs-2"')})
    concurrent = {
        oecd.files["dac1"].url: _entry("dac1", _zip(b"dac1"), token='"dac1-1"')
    }
    s3.on_upload = lambda: s3.write_manifest(concurrent)

    with pytest.raises(refresher.RefreshConflictError):
        _run(s3, "crs")

    assert s3.manifest().files == concurrent
    assert ("put", MANIFEST_KEY) not in s3.ops
    assert s3.lease().released


@pytest.mark.parametrize(
    "gap",
    [timedelta(hours=2, minutes=59), timedelta(hours=1, minutes=59)],
    ids=["winter", "summer"],
)
def test_lease_left_by_a_run_killed_at_the_job_timeout_expires_before_the_laptop_run(
    oecd, monkeypatch, gap
):
    # Cloud Run starts at 05:30 UTC, takes the lease a minute or so later, and
    # kills a run after an hour without releasing it. The laptop run starts
    # at 09:30 local: 08:30 UTC in winter, 07:30 UTC in summer.
    s3 = FakeS3()
    now = [_T0]
    monkeypatch.setattr(refresher, "_now", lambda: now[0])
    refresher._acquire_lease(s3, bucket=_BUCKET)
    now[0] = _T0 + gap

    assert _run(s3, "dac1") == []

    assert s3.lease().released


def test_lost_lease_refuses_publish_and_leaves_the_newer_lease(oecd):
    s3 = FakeS3()
    s3.write_manifest({})
    # Another run takes the lease over mid-run, as if this run's had expired.
    s3.on_upload = lambda: s3.write_lease(owner="newer")

    with pytest.raises(refresher.RefreshConflictError):
        _run(s3, "dac1")

    assert s3.manifest().files == {}
    lease = s3.lease()
    assert lease.owner == "newer"
    assert not lease.released
