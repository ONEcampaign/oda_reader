"""Tests for the R2 mirror refresher in `scripts.mirror.refresh_oecd_mirror`.

OECD and R2 are faked. The SDMX API answers the package's own release lookup,
the other package calls the script makes are replaced on its module, and the S3
client is an in-memory bucket.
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
from email.utils import format_datetime
from pathlib import Path

import pytest

from oda_reader._cache.manager import Delivery
from oda_reader.download import version_discovery
from oda_reader.download.download_tools import (
    BULK_DATASETS,
    BulkProbe,
    _encode_url_path,
    _extract_dataflow_id_from_flow_url,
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
from oda_reader.download.version_discovery import sdmx_rest_host
from oda_reader.exceptions import BulkDownloadChallengeError, BulkDownloadHTTPError
from scripts.mirror import refresh_oecd_mirror as refresher

_BUCKET = "test-bucket"
_T0 = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
# When objects the test puts in the bucket directly were written.
_LONG_AGO = _T0 - timedelta(days=30)
_LEASE = ("put", refresher.LOCK_KEY)
# A run's clock reads _T0 + 1h when it takes the lease and _T0 + 2h when it
# starts the first dataset.
_RUN_AT = _T0 + timedelta(hours=2)
_WEBFS = "https://webfs-dcd.oecd.org/"
# OECD releases as their actual content constraints name them. _CURRENT is
# what fake OECD publishes unless a test says otherwise, a month
# before the run; _FRESH was published two hours before it.
_PREVIOUS = refresher._Release(
    version="1.6", valid_from="2026-06-01T09:00:00Z", obs_count=90
)
_CURRENT = refresher._Release(
    version="1.7", valid_from="2026-10-01T12:00:00Z", obs_count=100
)
_FRESH = refresher._Release(
    version="1.8", valid_from="2026-11-01T12:00:00Z", obs_count=110
)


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

    def write_manifest(
        self,
        files: dict[str, MirrorFile],
        records: dict[str, refresher._ReleaseRecord] | None = None,
    ) -> None:
        """Write a manifest, with release records only when *records* is given."""
        manifest = MirrorManifest(generated_at=_T0, attribution="x", files=files)
        text = (
            dump_manifest(manifest)
            if records is None
            else refresher._dump_manifest(manifest, records)
        )
        self.objects[MANIFEST_KEY] = text.encode()

    def records(self) -> dict[str, refresher._ReleaseRecord]:
        _manifest, records, _etag = refresher._read_manifest(self, bucket=_BUCKET)
        return records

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
    # OECD refuses this many requests for the file, probe or download, then
    # answers as the fields above say.
    refusals: int = 0
    # Seconds each refused request takes on the refresher's clock.
    refusal_seconds: float = 0
    # Whether the download ends in a 429 after `_stream_to_file`'s own retries.
    throttled: bool = False
    last_modified: str | None = None  # the Last-Modified header OECD sends
    # The token and body the file server's edge cache holds for the plain URL.
    # Any other address is answered from the fields above.
    edge_copy: tuple[str, bytes] | None = None


@dataclasses.dataclass
class FakeOecd:
    files: dict[str, FakeFile]
    downloads: list[str]
    # Every URL the refresher requested, on the SDMX API and the file server,
    # the latter without the parameter that gets past its edge cache.
    requests: list[str]
    # Every address requested from the file server, as sent.
    addresses: list[str]
    # Each dataflow's actual content constraint, by dataflow id.
    releases: dict[str, refresher._Release]
    # The release the edge cache answers `latest` with, where it is not the
    # current one, by dataflow id.
    edge_latest: dict[str, refresher._Release]
    # The status the SDMX API answers a constraint request with, by dataflow id
    # for every request or by "<dataflow id>/<version>" for one.
    constraint_status: dict[str, int]
    # Each wait before a retry of a refused request, in seconds.
    sleeps: list[float]

    def publish(self, dataset: str, release: refresher._Release) -> None:
        self.releases[_dataflow(dataset)] = release

    def webfs_requests(self) -> list[str]:
        return [url for url in self.requests if url.startswith(_WEBFS)]


def _dataflow(dataset: str) -> str:
    dataflow_id = _extract_dataflow_id_from_flow_url(BULK_DATASETS[dataset][0])
    assert dataflow_id is not None
    return dataflow_id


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
    requests: list[str] = []
    releases = {_dataflow(name): _CURRENT for name in BULK_DATASETS}
    addresses: list[str] = []
    edge_latest: dict[str, refresher._Release] = {}
    constraint_status: dict[str, int] = {}
    sleeps: list[float] = []
    clock = [0.0]

    def resolve(flow_url, label, latest_flow=None, *, bypass_annotation_cache=False):
        assert bypass_annotation_cache
        # Discovery can name an older version, so the release's is passed on.
        assert (
            latest_flow
            == releases[_extract_dataflow_id_from_flow_url(flow_url)].version
        )
        name = next(n for n, a in BULK_DATASETS.items() if a == (flow_url, label))
        return files[name].url, files[name].release

    def get_response_text(
        url, headers, *, force_refresh, newer_than=None, only_if_cached=False
    ):
        """The SDMX API's answer to a content constraint request."""
        if only_if_cached:
            return 504, "", False
        # Only the lookup's fallback, after a failed request, may read a cache.
        assert force_refresh or url in requests
        requests.append(url)
        constraint_id, version = url.split("/")[-2:]
        dataflow_id = constraint_id.removeprefix("CR_A_")
        assert url == (
            f"{sdmx_rest_host(dataflow_id)}contentconstraint/OECD.DCD.FSD/"
            f"{constraint_id}/{version}"
        )
        status = constraint_status.get(
            f"{dataflow_id}/{version}", constraint_status.get(dataflow_id, 200)
        )
        if status != 200:
            return status, "<error/>", False
        release = releases[dataflow_id]
        if version == "latest":
            release = edge_latest.get(dataflow_id, release)
        elif version != release.version:
            return 404, "", False
        urn = "urn:sdmx:org.sdmx.infomodel.datastructure.Dataflow=OECD.DCD.FSD"
        constraint = {
            "id": constraint_id,
            "version": release.version,
            "type": "Actual",
            "validFrom": release.valid_from,
            "constraintAttachment": {
                "dataflows": [f"{urn}:{dataflow_id}({release.version})"]
            },
            "annotations": [
                {"title": "A", "type": "ReleaseVersion"},
                {"id": "obs_count", "title": str(release.obs_count)},
            ],
        }
        body = {"data": {"contentConstraints": [constraint]}}
        return 200, json.dumps(body), False

    def ask_file_server(address):
        """The plain URL of *address*, its file, and the edge's copy if it has one."""
        url = address.partition("?refresh=")[0]
        requests.append(url)
        addresses.append(address)
        f = by_url[url]
        return url, f, f.edge_copy if address == url else None

    def stream(address, headers, path, **kwargs):
        assert not kwargs, "the refresher must use the OECD validator"
        url, f, edge_copy = ask_file_server(address)
        downloads.append(url)
        if f.throttled:
            raise BulkDownloadHTTPError(status_code=429, url=url, body="")
        if f.refusals or f.challenge:
            clock[0] += f.refusal_seconds
        if f.refusals:
            f.refusals -= 1
            raise BulkDownloadChallengeError(
                status_code=403, url=url, body="", cf_ray="abc"
            )
        if f.challenge:
            raise BulkDownloadChallengeError(
                status_code=403, url=url, body="", cf_ray="abc"
            )
        if edge_copy is not None:
            path.write_bytes(edge_copy[1])
            return Delivery(edge_copy[0], "etag")
        path.write_bytes(f.body)
        if not f.validator:
            return None
        return Delivery(f.served or f.probe, "etag", f.last_modified)

    def probe(address):
        _url, f, edge_copy = ask_file_server(address)
        if f.refusals or f.probe_refused:
            clock[0] += f.refusal_seconds
        if f.refusals:
            f.refusals -= 1
            return BulkProbe(None, refused=True)
        if f.probe_refused:
            return BulkProbe(None, refused=True)
        if edge_copy is not None:
            return BulkProbe((edge_copy[0], "etag"))
        if f.probe is None:
            return BulkProbe(None)
        return BulkProbe((f.probe, "etag"), last_modified=f.last_modified)

    monkeypatch.setattr(version_discovery, "get_response_text", get_response_text)
    monkeypatch.setattr(refresher, "_resolve_bulk_file", resolve)
    monkeypatch.setattr(refresher, "_probe_bulk_file", probe)
    monkeypatch.setattr(refresher, "_stream_to_file", stream)
    ticks = iter(_T0 + timedelta(hours=i) for i in range(1, 1000))
    monkeypatch.setattr(refresher, "_now", lambda: next(ticks))

    # Retries of refused requests wait through this, not a real sleep.
    def sleep(seconds):
        sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(refresher, "_sleep", sleep)
    monkeypatch.setattr(refresher, "_clock", lambda: clock[0])

    return FakeOecd(
        files=files,
        downloads=downloads,
        requests=requests,
        addresses=addresses,
        releases=releases,
        edge_latest=edge_latest,
        constraint_status=constraint_status,
        sleeps=sleeps,
    )


def _zip(content: bytes) -> bytes:
    """A zip holding *content*, the same bytes for the same content."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(zipfile.ZipInfo("data.csv"), content)
    return buffer.getvalue()


def _entry(
    dataset: str, body: bytes, *, token: str, checked_at=_T0, last_modified=None
) -> MirrorFile:
    sha = hashlib.sha256(body).hexdigest()
    return MirrorFile(
        token=token,
        token_kind="etag",
        label_release="v20260901",
        object=f"oecd/{dataset}/{sha}.zip",
        size=len(body),
        sha256=sha,
        checked_at=checked_at,
        last_modified=last_modified,
    )


def _run(s3, *datasets, dry_run=False):
    return refresher.refresh_mirror(
        s3, bucket=_BUCKET, datasets=list(datasets), dry_run=dry_run
    )


def _prune(s3, *datasets, dry_run=False):
    return refresher.prune_mirror(
        s3, bucket=_BUCKET, datasets=list(datasets), dry_run=dry_run
    )


def _lines(capsys) -> list[dict]:
    """The JSON lines a run printed to standard output."""
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def _current_lines(capsys) -> list[dict]:
    return [line for line in _lines(capsys) if line["event"] == refresher.CURRENT_EVENT]


def _record(
    release, *, first_seen=_T0, confirmed_at=_T0, downloaded=None, refused_since=None
) -> refresher._ReleaseRecord:
    return refresher._ReleaseRecord(
        release=release,
        first_seen=first_seen,
        confirmed_at=confirmed_at,
        downloaded=downloaded,
        refused_since=refused_since,
    )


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
    ("recorded", "probed", "kept", "warns", "confirmed"),
    [
        pytest.param(None, None, None, False, False, id="none-recorded-none-sent"),
        pytest.param(None, _OCT, _OCT, False, True, id="missing-is-filled"),
        pytest.param(_OCT, _OCT, _OCT, False, True, id="same-is-kept"),
        pytest.param(_SEP, _OCT, _SEP, True, True, id="different-is-kept-and-logged"),
        pytest.param(_OCT, None, _OCT, False, True, id="unsent-is-kept"),
        pytest.param(_SEP, None, _SEP, False, False, id="unsent-too-early"),
    ],
)
def test_unchanged_token_dated_for_the_release_stamps_the_entry(
    oecd, caplog, recorded, probed, kept, warns, confirmed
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
    stamped = dataclasses.replace(
        old,
        label_release="v20261006",
        checked_at=_T0 + timedelta(hours=2),
        last_modified=kept,
    )
    assert s3.manifest().files[url] == (stamped if confirmed else old)
    assert s3.records()[url].confirms(_CURRENT) == confirmed
    assert s3.ops == [_LEASE, ("put", MANIFEST_KEY), _LEASE]
    warnings = [
        r
        for r in caplog.records
        if r.levelno == logging.WARNING and "Last-Modified" in r.getMessage()
    ]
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
        # A new release, so run B asks OECD's file server again.
        oecd.publish("crs", _FRESH)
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
    ("outcome", "refused"),
    [
        ("complete", None),
        ("probe served on retry", None),
        ("download served on retry", None),
        ("dataset failed", "dac2a 1.7"),
        ("both refused", "dac1 1.7, dac2a 1.7"),
        ("retry budget spent", "dac1 1.7, dac2a 1.7"),
        ("slow refusals", "dac1 1.7"),
        ("download throttled", "dac2a 1.7"),
        ("release read failed", None),
        ("corrupt download", None),
        ("waiting", None),
        ("dry run", None),
        ("prune", None),
    ],
)
def test_current_line_marks_only_a_publish_with_every_dataset_current(
    oecd, monkeypatch, capsys, outcome, refused
):
    s3 = FakeS3()
    if outcome in ("dataset failed", "both refused", "retry budget spent", "dry run"):
        oecd.files["dac2a"].challenge = True
        oecd.files["dac2a"].probe_refused = outcome != "dataset failed"
    if outcome in ("both refused", "retry budget spent"):
        oecd.files["dac1"].probe_refused = True
    if outcome == "retry budget spent":
        # dac1's four retries spend it, so dac2a's refusal fails at once.
        monkeypatch.setattr(refresher, "REFUSAL_RETRY_BUDGET", timedelta(seconds=100))
    # Refused the first two requests for dac2a, its probe or download, then
    # served.
    if outcome == "probe served on retry":
        oecd.files["dac2a"].refusals = 2
    if outcome == "slow refusals":
        # Each refused probe takes 150 s, which the budget counts with the
        # waits, so a fourth retry would overrun it.
        oecd.files["dac1"].probe_refused = True
        oecd.files["dac1"].refusal_seconds = 150
    if outcome == "download throttled":
        oecd.files["dac2a"].throttled = True
    if outcome == "download served on retry":
        oecd.files["dac2a"].refusals = 1
        oecd.files["dac2a"].probe_refused = False
    if outcome == "release read failed":
        oecd.constraint_status[_dataflow("dac2a")] = 500
    if outcome == "corrupt download":
        oecd.files["dac2a"].body = _NOT_A_ZIP
    if outcome == "waiting":
        # OECD published dac2a two hours ago and still serves the old file.
        oecd.publish("dac2a", _FRESH)
        old = _entry("dac2a", _zip(b"dac2a"), token='"dac2a-1"')
        s3.write_manifest({oecd.files["dac2a"].url: old})
        s3.objects[old.object] = _zip(b"dac2a")

    if outcome == "prune":
        s3.write_manifest({})
        _prune(s3, "dac1", "dac2a")
    else:
        _run(s3, "dac1", "dac2a", dry_run=outcome == "dry run")

    printed = _lines(capsys)
    lines = [line for line in printed if line["event"] == refresher.CURRENT_EVENT]
    # One line per run, naming each refused dataset with OECD's release.
    assert [
        line["datasets"]
        for line in printed
        if line["event"] == "oda_mirror_manual_refresh_needed"
    ] == ([refused] if refused else [])
    # Retries wait about 20 seconds each: four per refused request, fewer
    # once the run's budget is spent.
    retries = {
        "probe served on retry": 2,
        "download served on retry": 1,
        "dataset failed": 4,
        "both refused": 8,
        "retry budget spent": 4,
        "slow refusals": 3,
        "dry run": 4,
    }.get(outcome, 0)
    assert len(oecd.sleeps) == retries
    assert all(20 <= delay <= 23 for delay in oecd.sleeps)
    if outcome not in ("complete", "probe served on retry", "download served on retry"):
        assert lines == []
        return
    assert lines == [
        {
            "severity": "INFO",
            "message": lines[0]["message"],
            "event": "oda_mirror_current",
            "generated_at": s3.manifest().generated_at.isoformat(),
            "datasets": ["dac1", "dac2a"],
            "releases": {"dac1": _CURRENT.dump(), "dac2a": _CURRENT.dump()},
        }
    ]


def test_conflicted_publish_prints_no_json_line(oecd, capsys):
    oecd.files["dac2a"].probe_refused = True
    s3 = FakeS3()
    s3.on_upload = lambda: s3.write_manifest({})

    with pytest.raises(refresher.RefreshConflictError):
        _run(s3, "dac1", "dac2a")

    assert _lines(capsys) == []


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
    ("probe", "stored", "confirmed"),
    [
        ('"dac1-1"', None, False),
        ('"dac1-1"', _zip(b"dac1")[:-1], False),
        # OECD serves the same bytes under a new token.
        ('"dac1-2"', None, False),
        # The entry is confirmed for OECD's current release.
        ('"dac1-1"', None, True),
    ],
    ids=[
        "unchanged token, missing",
        "unchanged token, short",
        "new token, missing",
        "confirmed, missing",
    ],
)
def test_object_the_bucket_lost_is_uploaded_again(oecd, probe, stored, confirmed):
    oecd.files["dac1"].probe = probe
    # An entry already confirmed for the release stays so, whatever its date.
    last_modified = _SEP if confirmed else _OCT
    oecd.files["dac1"].last_modified = last_modified
    s3 = FakeS3()
    url = oecd.files["dac1"].url
    old = _entry("dac1", _zip(b"dac1"), token='"dac1-1"', last_modified=last_modified)
    s3.write_manifest({url: old}, {url: _record(_CURRENT)} if confirmed else None)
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
    assert s3.records()[url].confirms(_CURRENT)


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
    ids=["2h59m", "1h59m"],
)
def test_lease_left_by_a_run_killed_at_the_job_timeout_expires_within_two_hours(
    oecd, monkeypatch, gap
):
    # Cloud Run kills a run after an hour without releasing its lease. A
    # manual refresh started under two hours after the run took the lease
    # takes it over.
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


# ---------------------------------------------------------------------------
# Releases
# ---------------------------------------------------------------------------


def _seed_confirmed(
    s3, oecd, dataset, release, *, last_modified=_SEP
) -> tuple[str, MirrorFile]:
    """Add to *s3* a *dataset* entry confirmed for *release*."""
    url = oecd.files[dataset].url
    body = _zip(dataset.encode())
    entry = _entry(dataset, body, token=f'"{dataset}-1"', last_modified=last_modified)
    files, records = {}, {}
    if MANIFEST_KEY in s3.objects:
        files, records = dict(s3.manifest().files), s3.records()
    files[url] = entry
    records[url] = _record(release, downloaded=release)
    s3.write_manifest(files, records)
    s3.objects[entry.object] = body
    return url, entry


@pytest.mark.parametrize("last_modified", [_SEP, None], ids=["dated", "undated"])
def test_confirmed_release_is_current_without_asking_the_file_server(
    oecd, capsys, last_modified
):
    # oda_reader sets a cached copy against checked_at when the entry has no
    # Last-Modified, so an undated entry is probed before checked_at moves,
    # and keeps its confirmation.
    s3 = FakeS3()
    url, entry = _seed_confirmed(s3, oecd, "crs", _CURRENT, last_modified=last_modified)
    record = s3.records()[url]
    oecd.files["crs"].last_modified = _OCT

    assert _run(s3, "crs") == []

    assert oecd.webfs_requests() == ([] if last_modified else [url])
    assert oecd.downloads == []
    assert s3.manifest().files[url] == dataclasses.replace(
        entry, checked_at=_RUN_AT, last_modified=last_modified or _OCT
    )
    assert s3.records() == {url: record}
    lines = _current_lines(capsys)
    assert [line["releases"] for line in lines] == [{"crs": _CURRENT.dump()}]


def test_new_release_with_a_new_file_is_downloaded_and_confirmed(oecd, capsys):
    s3 = FakeS3()
    url, _old = _seed_confirmed(s3, oecd, "dac1", _PREVIOUS)
    oecd.files["dac1"].probe = '"dac1-2"'
    oecd.files["dac1"].body = _zip(b"dac1 v2")

    assert _run(s3, "dac1") == []

    assert oecd.downloads == [url]
    entry = s3.manifest().files[url]
    assert (entry.token, entry.checked_at) == ('"dac1-2"', _RUN_AT)
    assert s3.records() == {
        url: _record(
            _CURRENT, first_seen=_RUN_AT, confirmed_at=_RUN_AT, downloaded=_CURRENT
        )
    }
    assert len(_current_lines(capsys)) == 1


@pytest.mark.parametrize(
    ("refused", "waited"),
    [
        ("version request", None),
        ("download", None),
        ("version request", refresher.MANUAL_REFRESH_AFTER - timedelta(seconds=1)),
        ("download", refresher.MANUAL_REFRESH_AFTER),
    ],
    ids=[
        "probe, first read",
        "download, first read",
        "probe, threshold - 1s",
        "download, threshold",
    ],
)
def test_new_release_the_file_server_refuses_fails_naming_the_release(
    oecd, gcloud, monkeypatch, capsys, caplog, refused, waited
):
    monkeypatch.setenv(MIRROR_ENV_VAR, "https://bulk.example.org/oecd/")
    monkeypatch.setenv("R2_BUCKET", _BUCKET)
    s3 = FakeS3()
    monkeypatch.setattr(refresher, "_client_from_env", lambda: s3)
    url, old = _seed_confirmed(s3, oecd, "crs", _PREVIOUS)
    # *waited* before this run, an earlier run read the release and was
    # refused too; None means this run reads it first.
    first_seen = _RUN_AT if waited is None else _RUN_AT - waited
    waiting = _record(
        _CURRENT,
        first_seen=first_seen,
        confirmed_at=None,
        downloaded=_PREVIOUS,
        refused_since=first_seen,
    )
    if waited is not None:
        s3.write_manifest(s3.manifest().files, {url: waiting})
    if refused == "version request":
        oecd.files["crs"].probe_refused = True
    else:
        oecd.files["crs"].probe = '"crs-2"'
        oecd.files["crs"].challenge = True

    assert refresher.main(["--dataset", "crs", "--dataset", "dac1"]) == 1

    # The entry is unchanged, and its record holds the release's first reading.
    assert s3.manifest().files[url] == old
    assert s3.records()[url] == waiting
    assert oecd.files["dac1"].url in s3.manifest().files
    # The message names the release and the manual refresh.
    for fact in (_CURRENT.valid_from, f"refused the {refused}", "manual-refresh.sh"):
        assert fact in caplog.text
    # The job asks colleagues only once it has been refused for MANUAL_REFRESH_AFTER.
    lines = _lines(capsys)
    if waited is None or waited < refresher.MANUAL_REFRESH_AFTER:
        assert lines == []
        assert "will retry on the next run" in caplog.text
    else:
        [line] = lines
        assert line == {
            "severity": "ERROR",
            "message": line["message"],
            "event": "oda_mirror_manual_refresh_needed",
            "datasets": "crs 1.7",
            "releases": {"crs": _CURRENT.dump()},
        }
        assert "crs 1.7" in line["message"]
        assert "mirror/manual-refresh.sh" in line["message"]

    # A manual refresh that finds the old file keeps the job's first reading.
    crs = oecd.files["crs"]
    crs.probe, crs.probe_refused, crs.challenge = '"crs-1"', False, False
    _serve_manifest(monkeypatch, s3)
    at = _RUN_AT + timedelta(hours=1)
    monkeypatch.setattr(refresher, "_now", lambda: at)
    assert _stage("crs") == ([], ["crs"], [])
    assert _ingest(s3, gcloud.staging, "crs") == []

    assert s3.records()[url] == dataclasses.replace(waiting, refused_since=None)


@pytest.mark.parametrize(
    ("hours", "lines"),
    [
        # What each hourly run from 20:00 meets, and the lines it prints.
        (["old file", "refused", "refused"], [0, 0, 1]),
        (["old file", "refused", "old file", "refused"], [0, 0, 0, 0]),
        (["old file", "refused", "early file", "refused"], [0, 0, 0, 0]),
        (["old file", "refused", "confirmation", "refused"], [0, 0, 0, 0]),
        (["old file", "refused", "staged file", "refused"], [0, 0, 0, 0]),
        (["refused", "refused"], [0, 1]),
        (["old file", "download refused", "download refused"], [0, 0, 1]),
        (["refused", "download refused", "refused"], [0, 1, 1]),
    ],
    ids=lambda value: ", ".join(value) if isinstance(value[0], str) else "",
)
def test_second_refused_run_in_a_row_asks_for_a_manual_refresh(
    oecd, gcloud, monkeypatch, capsys, hours, lines
):
    monkeypatch.setenv(MIRROR_ENV_VAR, "https://bulk.example.org/oecd/")
    monkeypatch.setenv("R2_BUCKET", _BUCKET)
    s3 = FakeS3()
    monkeypatch.setattr(refresher, "_client_from_env", lambda: s3)
    url, _old = _seed_confirmed(s3, oecd, "dac1", _CURRENT, last_modified=_OCT)
    oecd.publish("dac1", _FRESH)
    _serve_manifest(monkeypatch, s3)
    dac1 = oecd.files["dac1"]
    dac1.last_modified = _OCT
    start = datetime(2026, 11, 2, 20, tzinfo=UTC)
    refused_since = None
    printed = []

    for hour, meets in enumerate(hours):
        now = start + timedelta(hours=hour)
        monkeypatch.setattr(refresher, "_now", lambda now=now: now)
        dac1.probe_refused = meets == "refused"
        dac1.challenge = meets == "download refused"
        new = meets in ("early file", "staged file", "download refused")
        token = '"dac1-2"' if new else s3.manifest().files[url].token
        dac1.probe, dac1.body = token, _zip(token.encode())
        if meets in ("confirmation", "staged file"):
            assert _stage("dac1") == ([], ["dac1"], [])
            assert _ingest(s3, gcloud.staging, "dac1") == []
        else:
            failed = "refused" in meets
            assert refresher.main(["--dataset", "dac1"]) == int(failed)
        refused_since = (refused_since or now) if "refused" in meets else None
        record = s3.records()[url]
        assert (record.first_seen, record.refused_since) == (start, refused_since)
        printed.append(len(_lines(capsys)))

    assert printed == lines


@pytest.mark.parametrize("probed_for", ["no Last-Modified", "object lost"])
def test_refusal_of_a_confirmed_release_counts_and_keeps_the_confirmation(
    oecd, monkeypatch, capsys, probed_for
):
    monkeypatch.setenv(MIRROR_ENV_VAR, "https://bulk.example.org/oecd/")
    monkeypatch.setenv("R2_BUCKET", _BUCKET)
    s3 = FakeS3()
    monkeypatch.setattr(refresher, "_client_from_env", lambda: s3)
    last_modified = None if probed_for == "no Last-Modified" else _OCT
    url, old = _seed_confirmed(s3, oecd, "dac1", _CURRENT, last_modified=last_modified)
    if probed_for == "object lost":
        del s3.objects[old.object]
    record = s3.records()[url]
    dac1 = oecd.files["dac1"]

    for hour, refused in enumerate((True, True, False)):
        now = _RUN_AT + timedelta(hours=hour)
        monkeypatch.setattr(refresher, "_now", lambda now=now: now)
        dac1.probe_refused = refused
        assert refresher.main(["--dataset", "dac1"]) == int(refused)
        events = [line["event"] for line in _lines(capsys)]
        after = s3.records()[url]
        assert after.confirms(_CURRENT)
        if refused:
            assert after == dataclasses.replace(record, refused_since=_RUN_AT)
            assert events == ([refresher.MANUAL_REFRESH_EVENT] if hour else [])
        else:
            assert after.refused_since is None
            assert events == [refresher.CURRENT_EVENT]


def test_unchanged_file_dated_before_the_release_is_probed_on_every_run(
    oecd, monkeypatch, capsys, caplog
):
    caplog.set_level(logging.INFO)
    s3 = FakeS3()
    url, old = _seed_confirmed(s3, oecd, "multisystem", _CURRENT, last_modified=_OCT)
    oecd.files["multisystem"].last_modified = _OCT
    oecd.publish("multisystem", _FRESH)
    waiting = _record(
        _FRESH, first_seen=_RUN_AT, confirmed_at=None, downloaded=_CURRENT
    )

    for run, days in enumerate((0, 4, 60), start=1):
        caplog.clear()
        at = _RUN_AT + timedelta(days=days)
        monkeypatch.setattr(refresher, "_now", lambda at=at: at)
        assert _run(s3, "multisystem") == []

        assert oecd.webfs_requests() == [url] * run
        assert s3.manifest().files[url] == old
        assert s3.records() == {url: waiting}
        assert "Not current yet" in caplog.text
    assert oecd.downloads == []
    assert _current_lines(capsys) == []


_FRESH_FROM = datetime.fromisoformat(_FRESH.valid_from)


@pytest.mark.parametrize(
    ("last_modified", "confirmed"),
    [
        (format_datetime(_FRESH_FROM - timedelta(hours=6), usegmt=True), True),
        (format_datetime(_FRESH_FROM - refresher.FILE_LEAD, usegmt=True), True),
        (
            format_datetime(
                _FRESH_FROM - refresher.FILE_LEAD - timedelta(seconds=1), usegmt=True
            ),
            False,
        ),
        (None, True),
        ("yesterday", True),
    ],
    ids=["hours before", "at the limit", "past the limit", "undated", "unreadable"],
)
def test_new_file_is_published_and_confirmed_if_its_date_fits_the_release(
    oecd, monkeypatch, capsys, caplog, last_modified, confirmed
):
    caplog.set_level(logging.INFO)
    s3 = FakeS3()
    url, _old = _seed_confirmed(s3, oecd, "dac1", _CURRENT)
    oecd.publish("dac1", _FRESH)
    dac1 = oecd.files["dac1"]
    dac1.probe, dac1.body, dac1.last_modified = (
        '"dac1-2"',
        _zip(b"dac1 v2"),
        last_modified,
    )

    assert _run(s3, "dac1") == []

    entry = s3.manifest().files[url]
    assert (entry.token, entry.checked_at) == ('"dac1-2"', _RUN_AT)
    assert s3.objects[entry.object] == _zip(b"dac1 v2")
    assert s3.records()[url] == _record(
        _FRESH,
        first_seen=_RUN_AT,
        confirmed_at=_RUN_AT if confirmed else None,
        downloaded=_FRESH,
    )
    assert len(_current_lines(capsys)) == int(confirmed)
    assert ("Not current yet" in caplog.text) == (not confirmed)
    if confirmed:
        return

    # A later run still probes, and confirms the release's file.
    later = _RUN_AT + timedelta(days=30)
    monkeypatch.setattr(refresher, "_now", lambda: later)
    dac1.probe, dac1.body = '"dac1-3"', _zip(b"dac1 v3")
    dac1.last_modified = format_datetime(later, usegmt=True)
    assert _run(s3, "dac1") == []

    assert s3.manifest().files[url].token == '"dac1-3"'
    assert s3.records()[url] == _record(
        _FRESH, first_seen=_RUN_AT, confirmed_at=later, downloaded=_FRESH
    )
    assert len(_current_lines(capsys)) == 1


@pytest.mark.parametrize("by", ["run", "manual refresh"])
def test_file_confirmed_for_a_release_waits_for_the_next_one_the_same_day(
    oecd, gcloud, monkeypatch, by
):
    s3 = FakeS3()
    _serve_manifest(monkeypatch, s3)
    url = oecd.files["dac1"].url
    dac1 = oecd.files["dac1"]
    day = datetime(2026, 11, 2, tzinfo=UTC)

    def refresh(hour):
        now = day + timedelta(hours=hour)
        monkeypatch.setattr(refresher, "_now", lambda: now)
        if by == "run":
            assert _run(s3, "dac1") == []
            return None
        outcome = _stage("dac1")
        assert _ingest(s3, gcloud.staging, "dac1") == []
        return outcome

    def publish(version, hour):
        valid_from = f"2026-11-02T{hour:02}:00:00Z"
        release = refresher._Release(
            version=version, valid_from=valid_from, obs_count=100
        )
        oecd.publish("dac1", release)
        return release

    s3.write_manifest({})
    first = publish("1.8", 8)
    dac1.last_modified = format_datetime(day + timedelta(hours=8), usegmt=True)
    refresh(9)
    assert s3.records()[url].confirms(first)

    second = publish("1.9", 12)
    for hour in (14, 15):
        probes = len(oecd.webfs_requests())
        assert refresh(hour) == (None if by == "run" else ([], ["dac1"], []))
        assert len(oecd.webfs_requests()) == probes + 1
        record = s3.records()[url]
        assert (record.release, record.confirmed_at) == (second, None)

    dac1.probe, dac1.body = '"dac1-2"', _zip(b"dac1 v2")
    dac1.last_modified = format_datetime(day + timedelta(hours=15), usegmt=True)
    assert refresh(16) == (None if by == "run" else (["dac1"], [], []))
    assert s3.manifest().files[url].token == '"dac1-2"'
    assert s3.records()[url].confirms(second)


@pytest.mark.parametrize(("seconds", "confirmed"), [(0, True), (-1, False)])
def test_unchanged_file_dated_from_valid_from_on_is_confirmed(oecd, seconds, confirmed):
    s3 = FakeS3()
    url, _old = _seed_confirmed(s3, oecd, "dac1", _CURRENT)
    oecd.publish("dac1", _FRESH)
    oecd.files["dac1"].last_modified = format_datetime(
        _FRESH_FROM + timedelta(seconds=seconds), usegmt=True
    )

    assert _run(s3, "dac1") == []

    assert oecd.downloads == []
    assert s3.records()[url].confirms(_FRESH) == confirmed


@pytest.mark.parametrize("token", ['"dac1-1"', '"dac1-2"'], ids=["unchanged", "new"])
def test_accept_file_confirms_a_file_dated_before_the_release(
    oecd, monkeypatch, capsys, caplog, token
):
    monkeypatch.setenv(MIRROR_ENV_VAR, "https://bulk.example.org/oecd/")
    monkeypatch.setenv("R2_BUCKET", _BUCKET)
    s3 = FakeS3()
    monkeypatch.setattr(refresher, "_client_from_env", lambda: s3)
    url, _old = _seed_confirmed(s3, oecd, "dac1", _CURRENT, last_modified=_OCT)
    oecd.publish("dac1", _FRESH)
    oecd.files["dac1"].probe = token
    oecd.files["dac1"].last_modified = _OCT
    before = s3.objects[MANIFEST_KEY]

    args = ["--dataset", "dac1", "--accept-file"]
    assert refresher.main([*args, "--dry-run"]) == 0
    assert s3.objects[MANIFEST_KEY] == before
    caplog.clear()
    assert refresher.main(args) == 0

    assert s3.manifest().files[url].token == token
    assert s3.records()[url].confirms(_FRESH)
    assert len(_current_lines(capsys)) == 1
    assert [r.levelno for r in caplog.records if "--accept-file" in r.getMessage()] == [
        logging.WARNING
    ]


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["--dataset", "dac1", "--stage"],
        ["--dataset", "dac1", "--ingest-staged"],
        ["--dataset", "dac1", "--status"],
        ["--prune"],
    ],
    ids=["no dataset", "stage", "ingest", "status", "prune"],
)
def test_accept_file_is_refused_outside_a_refresh_of_named_datasets(
    monkeypatch, capsys, args
):
    for name in (
        "_client_from_env",
        "refresh_mirror",
        "stage_mirror",
        "print_status",
    ):
        monkeypatch.setattr(refresher, name, pytest.fail)

    with pytest.raises(SystemExit) as error:
        refresher.main([*args, "--accept-file"])

    assert error.value.code == 2
    assert "--accept-file" in capsys.readouterr().err.splitlines()[-1]


def test_release_is_found_behind_an_old_latest_with_one_read_per_dataflow(oecd, capsys):
    s3 = FakeS3()
    oecd.edge_latest[_dataflow("crs")] = _PREVIOUS

    # Both datasets are files of the CRS dataflow.
    assert _run(s3, "crs", "crs-reduced") == []

    [line] = _current_lines(capsys)
    assert line["releases"] == {
        "crs": _CURRENT.dump(),
        "crs-reduced": _CURRENT.dump(),
    }
    reads = [url for url in oecd.requests if "/contentconstraint/" in url]
    assert len(reads) == len(set(reads))


@pytest.mark.parametrize(
    ("fault", "problem"),
    [
        ("server error", "HTTP 500"),
        ("search cut short", "HTTP 429"),
        ("no validFrom", "validFrom None"),
    ],
)
def test_failed_release_read_fails_the_dataset_before_the_file_server(
    oecd, capsys, caplog, fault, problem
):
    s3 = FakeS3()
    url, old = _seed_confirmed(s3, oecd, "crs", _CURRENT)
    dataflow_id = _dataflow("crs")
    if fault == "server error":
        oecd.constraint_status[dataflow_id] = 500
    elif fault == "search cut short":
        # `latest` names the confirmed release, and OECD does not say whether
        # 1.8 exists.
        oecd.constraint_status[f"{dataflow_id}/1.8"] = 429
    else:
        oecd.publish("crs", dataclasses.replace(_CURRENT, valid_from=None))

    assert _run(s3, "crs") == ["crs"]

    assert problem in caplog.text
    assert s3.manifest().files[url] == old
    assert oecd.webfs_requests() == []
    assert _current_lines(capsys) == []


def test_new_file_behind_the_edge_copy_is_stored_under_the_plain_url(oecd):
    # The edge's copy of the old file would leave the mirror waiting. OECD
    # refuses the first probe, so a retry must get past the edge too.
    s3 = FakeS3()
    url, old = _seed_confirmed(s3, oecd, "crs", _PREVIOUS)
    s3.write_manifest({url: old}, {url: _record(_CURRENT, confirmed_at=None)})
    crs = oecd.files["crs"]
    crs.edge_copy = (old.token, _zip(b"crs"))
    crs.probe, crs.body, crs.refusals = '"crs-2"', _zip(b"crs v2"), 1

    assert _run(s3, "crs") == []

    assert oecd.addresses == [f"{url}?refresh={int(_RUN_AT.timestamp())}"] * 3
    files = s3.manifest().files
    assert list(files) == [url]
    assert files[url].token == '"crs-2"'
    assert s3.objects[files[url].object] == _zip(b"crs v2")


def test_address_past_the_edge_keeps_an_existing_query():
    address = refresher._address_past_edge(f"{_WEBFS}file.zip?a=b", at=_T0)

    assert address == f"{_WEBFS}file.zip?a=b&refresh={int(_T0.timestamp())}"


@pytest.mark.parametrize(
    ("release", "confirmed"),
    [(_CURRENT, True), (_FRESH, False)],
    ids=["dated for the release", "dated before it"],
)
def test_entry_without_a_release_record_asks_the_file_server_and_records_it(
    oecd, capsys, release, confirmed
):
    s3 = FakeS3()
    url = oecd.files["dac1"].url
    old = _entry("dac1", _zip(b"dac1"), token='"dac1-1"')
    s3.write_manifest({url: old})
    s3.objects[old.object] = _zip(b"dac1")
    oecd.publish("dac1", release)
    oecd.files["dac1"].last_modified = _OCT

    assert _run(s3, "dac1") == []

    assert oecd.webfs_requests() == [url]
    assert oecd.downloads == []
    assert s3.records() == {
        url: _record(
            release,
            first_seen=datetime.fromisoformat(release.valid_from),
            confirmed_at=_RUN_AT if confirmed else None,
        )
    }
    assert s3.manifest().files[url].checked_at == (
        _RUN_AT if confirmed else old.checked_at
    )
    assert len(_current_lines(capsys)) == int(confirmed)


def test_manifest_with_release_records_parses_with_the_shipped_reader(oecd):
    s3 = FakeS3()

    _run(s3, "crs", "dac1")

    text = s3.objects[MANIFEST_KEY]
    raw = json.loads(text)["files"]
    assert len(raw) == 2
    assert all({"release", "downloaded_release"} <= set(e) for e in raw.values())
    manifest = parse_manifest(text)
    assert parse_manifest(dump_manifest(manifest)) == manifest

    # A record written without refused_since still parses.
    data = json.loads(text)
    for entry in data["files"].values():
        del entry["release"]["refused_since"]
    _manifest, records = refresher._parse_manifest_with_records(
        json.dumps(data).encode()
    )
    assert records == s3.records()


# ---------------------------------------------------------------------------
# Manual refresh
# ---------------------------------------------------------------------------

_STAGING = "staging-bucket"


class FakeStaging:
    """An in-memory staging bucket with the calls an ingest makes."""

    name = _STAGING

    def __init__(self) -> None:
        # Body, custom metadata, creation time and generation, by object name.
        self.objects: dict[str, tuple[bytes, dict[str, str], datetime, int]] = {}
        # Deletes are appended here. A test points it at `FakeS3.ops` to check
        # their order against the R2 writes.
        self.log: list[tuple[str, str]] = []
        self.generations = 0

    def put(self, name: str, body: bytes, metadata: dict, *, created=_T0) -> None:
        self.generations += 1
        self.objects[name] = (body, dict(metadata), created, self.generations)

    def list(self, prefix):
        return [
            refresher._StagedObject(
                name=name,
                size=len(body),
                metadata=dict(metadata),
                created=created,
                generation=generation,
            )
            for name, (body, metadata, created, generation) in sorted(
                self.objects.items()
            )
            if name.startswith(prefix)
        ]

    def download(self, obj, path):
        body, _metadata, _created, generation = self.objects[obj.name]
        assert generation == obj.generation
        path.write_bytes(body)

    def delete(self, obj):
        assert self.objects[obj.name][3] == obj.generation
        del self.objects[obj.name]
        self.log.append(("staging delete", obj.name))


def _parse_metadata_flag(flag: str) -> dict[str, str]:
    """The dict gcloud's `^DELIM^` list syntax gives `--custom-metadata=...`."""
    value = flag.removeprefix("--custom-metadata=")
    assert (value[0], value[2]) == ("^", "^")
    delimiter, items = value[1], value[3:]
    return dict(item.split("=", 1) for item in items.split(delimiter))


class FakeGcloud:
    """`refresher._gcloud`: runs `storage cp --no-clobber` into a FakeStaging."""

    def __init__(self) -> None:
        self.staging = FakeStaging()
        self.calls: list[list[str]] = []
        self.status = 0  # a non-zero status fails every call

    def __call__(self, args: list[str]) -> int:
        self.calls.append(args)
        if self.status:
            return self.status
        assert args[:3] == ["storage", "cp", "--no-clobber"]
        flag, source, destination = args[3:]
        name = destination.removeprefix(f"gs://{_STAGING}/")
        if name not in self.staging.objects:
            metadata = _parse_metadata_flag(flag)
            # The upload lands a minute after the stage asked OECD.
            created = datetime.fromisoformat(metadata["staged-at"])
            self.staging.put(
                name,
                Path(source).read_bytes(),
                metadata,
                created=created + timedelta(minutes=1),
            )
        return 0


@pytest.fixture
def gcloud(monkeypatch):
    fake = FakeGcloud()
    monkeypatch.setattr(refresher, "_gcloud", fake)
    return fake


def _serve_manifest(monkeypatch, s3) -> None:
    """Serve *s3*'s manifest at the Worker's URL, as the stage reads it."""

    def get_manifest_bytes(url):
        assert url == "https://bulk.developmentfinance.org/oecd/manifest.json"
        return s3.objects[MANIFEST_KEY]

    monkeypatch.setattr(refresher, "_get_manifest_bytes", get_manifest_bytes)


def _stage(*datasets):
    return refresher.stage_mirror(datasets=list(datasets), staging_bucket=_STAGING)


def _ingest(s3, staging, *datasets):
    return refresher.ingest_staged(
        s3, bucket=_BUCKET, staging=staging, datasets=list(datasets)
    )


def _staged(oecd, dataset, body, **changes) -> refresher._StagedFile:
    """What a stage records for *body* as *dataset*'s new file."""
    staged = refresher._StagedFile(
        url=oecd.files[dataset].url,
        token=f'"{dataset}-2"',
        token_kind="etag",
        last_modified=None,
        release=_CURRENT,
        probe_token=f'"{dataset}-2"',
        sha256=hashlib.sha256(body).hexdigest(),
        size=len(body),
    )
    return dataclasses.replace(staged, **changes)


def test_stage_stages_new_files_and_confirmations_and_skips_current_datasets(
    oecd, gcloud, monkeypatch
):
    s3 = FakeS3()
    _seed_confirmed(s3, oecd, "dac1", _CURRENT)
    crs_url, dac2a_url = oecd.files["crs"].url, oecd.files["dac2a"].url
    # Entries written before the refresher recorded releases: crs's file
    # changed since, dac2a's did not.
    s3.write_manifest(
        {
            **s3.manifest().files,
            crs_url: _entry("crs", _zip(b"old crs"), token='"crs-0"'),
            dac2a_url: _entry("dac2a", _zip(b"dac2a"), token='"dac2a-1"'),
        },
        s3.records(),
    )
    oecd.files["crs"].last_modified = _OCT
    oecd.files["dac2a"].last_modified = _OCT
    _serve_manifest(monkeypatch, s3)

    assert _stage("dac1", "crs", "dac2a") == (["crs", "dac2a"], [], [])

    assert oecd.webfs_requests() == [crs_url, crs_url, dac2a_url]
    assert oecd.downloads == [crs_url]
    assert all(call[:3] == ["storage", "cp", "--no-clobber"] for call in gcloud.calls)
    release = {
        "release-version": "1.7",
        "release-valid-from": "2026-10-01T12:00:00Z",
        "release-obs-count": "100",
    }
    staged = gcloud.staging.objects
    sha = hashlib.sha256(_zip(b"crs")).hexdigest()
    body, metadata, _created, _generation = staged[f"oecd/crs/{sha}.zip"]
    assert body == _zip(b"crs")
    assert metadata == {
        "oecd-url": crs_url,
        "token": '"crs-1"',
        "token-kind": "etag",
        "last-modified": _OCT,
        **release,
        "probe-token": '"crs-1"',
        "sha256": sha,
        "size": str(len(_zip(b"crs"))),
        # The stage's clock before each probe: _T0 + 1h, then _T0 + 2h.
        "staged-at": "2026-11-01T13:00:00Z",
    }
    [confirmation] = [name for name in staged if name.startswith("oecd/dac2a/")]
    body, metadata, _created, _generation = staged[confirmation]
    assert confirmation == f"oecd/dac2a/confirm-{hashlib.sha256(body).hexdigest()}.json"
    assert (
        json.loads(body)
        == metadata
        == {
            "oecd-url": dac2a_url,
            "token": '"dac2a-1"',
            "token-kind": "etag",
            "last-modified": _OCT,
            **release,
            "staged-at": "2026-11-01T14:00:00Z",
        }
    )
    assert len(staged) == 2


@pytest.mark.parametrize(
    ("case", "code"),
    [
        ("every dataset current", refresher.EXIT_NOTHING_TO_STAGE),
        ("confirmed without Last-Modified", 0),
        ("staged", 0),
        ("waiting", refresher.EXIT_WAITING),
        ("new file dated too early", refresher.EXIT_WAITING),
        ("staged and waiting", 0),
        ("waiting and refused", refresher.EXIT_PARTLY_STAGED),
        ("one refused", refresher.EXIT_PARTLY_STAGED),
        ("all refused", 1),
        ("upload refused", 1),
    ],
)
def test_stage_exit_code_says_what_was_staged(
    oecd, gcloud, monkeypatch, caplog, case, code
):
    s3 = FakeS3()
    if case == "every dataset current":
        for dataset in ("dac1", "dac2a"):
            _seed_confirmed(s3, oecd, dataset, _CURRENT)
    elif case == "confirmed without Last-Modified":
        _seed_confirmed(s3, oecd, "dac1", _CURRENT)
        _seed_confirmed(s3, oecd, "dac2a", _CURRENT, last_modified=None)
    elif case in ("waiting", "staged and waiting", "waiting and refused"):
        # OECD published dac1 two hours ago and still serves the mirror's file.
        _seed_confirmed(s3, oecd, "dac1", _CURRENT)
        oecd.publish("dac1", _FRESH)
        if case == "waiting":
            _seed_confirmed(s3, oecd, "dac2a", _CURRENT)
    elif case == "new file dated too early":
        _seed_confirmed(s3, oecd, "dac1", _CURRENT)
        _seed_confirmed(s3, oecd, "dac2a", _CURRENT)
        oecd.publish("dac1", _FRESH)
        oecd.files["dac1"].probe = '"dac1-2"'
        oecd.files["dac1"].last_modified = _OCT
    else:
        s3.write_manifest({})
    if case in ("one refused", "all refused"):
        oecd.files["dac1"].probe_refused = True
    if case == "waiting and refused":
        oecd.files["dac2a"].probe_refused = True
    if case == "all refused":
        oecd.files["dac2a"].challenge = True
    if case == "upload refused":
        gcloud.status = 1
    _serve_manifest(monkeypatch, s3)
    # A stage reads no R2 credentials.
    monkeypatch.setattr(refresher, "_client_from_env", pytest.fail)

    assert (
        refresher.main(["--stage", "--dataset", "dac1", "--dataset", "dac2a"]) == code
    )

    if case == "every dataset current":
        assert oecd.webfs_requests() == []
        assert gcloud.calls == []
    if case == "confirmed without Last-Modified":
        assert oecd.webfs_requests() == [oecd.files["dac2a"].url]
        [name] = gcloud.staging.objects
        assert "/oecd/dac2a/confirm-" in name
    if "refused" in case and case != "upload refused":
        assert "from this machine too" in caplog.text
    if case == "upload refused":
        assert "manual refresh group" in caplog.text
    if "waiting" in case:
        # dac1 stages a confirmation, so an ingest records the release, and
        # the log says to try again later.
        [dac1] = [n for n in gcloud.staging.objects if "/oecd/dac1/" in n]
        assert "/oecd/dac1/confirm-" in dac1
        assert "dac1: OECD has published release 1.8" in caplog.text
        assert "try again in a few hours" in caplog.text.lower()
    if case == "new file dated too early":
        [name] = gcloud.staging.objects
        assert "/oecd/dac1/" in name and name.endswith(".zip")
        assert "try again in a few hours" in caplog.text
    if case == "staged and waiting":
        assert sorted(n.split("/")[-2] for n in gcloud.staging.objects) == [
            "dac1",
            "dac2a",
        ]


def test_staged_file_is_published_and_then_deleted(oecd, gcloud, monkeypatch, capsys):
    s3 = FakeS3()
    url, old = _seed_confirmed(s3, oecd, "crs", _PREVIOUS)
    oecd.files["crs"].edge_copy = (old.token, _zip(b"crs"))
    oecd.files["crs"].probe = '"crs-2"'
    oecd.files["crs"].body = _zip(b"crs v2")
    oecd.files["crs"].last_modified = _OCT
    _serve_manifest(monkeypatch, s3)
    assert _stage("crs") == (["crs"], [], [])
    [name] = gcloud.staging.objects
    assert gcloud.staging.objects[name][1]["oecd-url"] == url
    staged_requests = len(oecd.requests)
    gcloud.staging.log = s3.ops

    assert _ingest(s3, gcloud.staging, "crs") == []

    # The job reads only content constraints, never OECD's file server.
    assert oecd.webfs_requests() == [url, url]
    ingest_requests = oecd.requests[staged_requests:]
    assert ingest_requests
    assert all("/contentconstraint/" in request for request in ingest_requests)
    sha = hashlib.sha256(_zip(b"crs v2")).hexdigest()
    key = f"oecd/crs/{sha}.zip"
    assert name == key
    assert s3.objects[key] == _zip(b"crs v2")
    # The stage read the clock once, at _T0 + 1h, so the ingest's dataset
    # reads it at _T0 + 3h. checked_at is when the stage asked OECD.
    ingested_at = _RUN_AT + timedelta(hours=1)
    assert s3.manifest().files[url] == MirrorFile(
        token='"crs-2"',
        token_kind="etag",
        label_release="v20261006",
        object=key,
        size=len(_zip(b"crs v2")),
        sha256=sha,
        checked_at=_T0 + timedelta(hours=1),
        last_modified=_OCT,
    )
    assert s3.records() == {
        url: _record(
            _CURRENT,
            first_seen=ingested_at,
            confirmed_at=ingested_at,
            downloaded=_CURRENT,
        )
    }
    assert s3.ops == [
        _LEASE,
        ("upload", key),
        ("put", MANIFEST_KEY),
        ("staging delete", key),
        _LEASE,
    ]
    assert gcloud.staging.objects == {}
    assert [line["releases"] for line in _current_lines(capsys)] == [
        {"crs": _CURRENT.dump()}
    ]


@pytest.mark.parametrize(
    ("release", "confirmed"),
    [(_CURRENT, True), (_FRESH, False)],
    ids=["dated for the release", "dated before it"],
)
def test_staged_confirmation_confirms_the_unchanged_file(
    oecd, gcloud, monkeypatch, capsys, release, confirmed
):
    # The manifest has no release records yet, as before the first manual
    # refresh.
    s3 = FakeS3()
    url = oecd.files["dac1"].url
    old = _entry("dac1", _zip(b"dac1"), token='"dac1-1"')
    s3.write_manifest({url: old})
    s3.objects[old.object] = _zip(b"dac1")
    oecd.publish("dac1", release)
    oecd.files["dac1"].last_modified = _OCT
    _serve_manifest(monkeypatch, s3)
    # The confirmation counts from when the stage asked OECD.
    staged_at = _T0 + timedelta(hours=1)
    # The stage also stages a confirmation of a file dated too early, and the
    # ingest records the release without confirming it.
    assert _stage("dac1") == ((["dac1"], [], []) if confirmed else ([], ["dac1"], []))
    [name] = gcloud.staging.objects
    assert name.startswith("oecd/dac1/confirm-")
    assert oecd.downloads == []

    assert _ingest(s3, gcloud.staging, "dac1") == []

    assert [op for op in s3.ops if op[0] == "upload"] == []
    assert s3.records() == {
        url: _record(
            release,
            first_seen=datetime.fromisoformat(release.valid_from),
            confirmed_at=staged_at if confirmed else None,
        )
    }
    assert s3.manifest().files[url].checked_at == (
        staged_at if confirmed else old.checked_at
    )
    assert gcloud.staging.objects == {}
    assert len(_current_lines(capsys)) == int(confirmed)


def test_manual_refreshes_alone_wait_for_a_file_dated_for_the_release(
    oecd, gcloud, monkeypatch
):
    # No run of the hourly job reads OECD's new release, so only manual
    # refreshes record when it was first seen.
    s3 = FakeS3()
    url, old = _seed_confirmed(s3, oecd, "dac1", _CURRENT, last_modified=_OCT)
    oecd.publish("dac1", _FRESH)
    _serve_manifest(monkeypatch, s3)
    dac1 = oecd.files["dac1"]
    first_stage = _T0 + timedelta(hours=1)
    waiting = _record(
        _FRESH, first_seen=first_stage, confirmed_at=None, downloaded=_CURRENT
    )

    def refresh(at, token, last_modified):
        monkeypatch.setattr(refresher, "_now", lambda: at)
        dac1.probe, dac1.last_modified = token, last_modified
        dac1.body = _zip(token.encode())
        outcome = _stage("dac1")
        assert _ingest(s3, gcloud.staging, "dac1") == []
        assert gcloud.staging.objects == {}
        return outcome

    for days in (0, 20):
        at = first_stage + timedelta(days=days)
        assert refresh(at, '"dac1-1"', _OCT) == ([], ["dac1"], [])
        assert s3.manifest().files[url] == old
        assert s3.records()[url] == waiting

    # A new file dated before the release is published and still waits.
    at = first_stage + timedelta(days=21)
    assert refresh(at, '"dac1-2"', _OCT) == ([], ["dac1"], [])
    assert s3.manifest().files[url].token == '"dac1-2"'
    assert s3.records()[url] == dataclasses.replace(waiting, downloaded=_FRESH)

    at = first_stage + timedelta(days=22)
    modified = format_datetime(_FRESH_FROM - timedelta(hours=6), usegmt=True)
    assert refresh(at, '"dac1-3"', modified) == (["dac1"], [], [])
    assert s3.manifest().files[url].token == '"dac1-3"'
    assert s3.records()[url] == dataclasses.replace(
        waiting, downloaded=_FRESH, confirmed_at=at
    )


_NOT_A_ZIP = b"<html>Just a moment...</html>"


@pytest.mark.parametrize(
    "fault",
    [
        "hash mismatch",
        "size mismatch",
        "bad format",
        "stale release",
        "another url",
        "confirmation of another token",
        "unknown name",
    ],
)
def test_rejected_staged_object_publishes_nothing_for_its_dataset(
    oecd, monkeypatch, capsys, caplog, fault
):
    s3 = FakeS3()
    staging = FakeStaging()
    url, old = _seed_confirmed(s3, oecd, "crs", _PREVIOUS)
    record = s3.records()[url]
    body = _zip(b"crs v2")
    staged = _staged(oecd, "crs", body)
    name = f"oecd/crs/{staged.sha256}.zip"
    if fault == "hash mismatch":
        body = _zip(b"crs v3")
    elif fault == "size mismatch":
        staged = dataclasses.replace(staged, size=len(body) + 1)
    elif fault == "bad format":
        body = _NOT_A_ZIP
        staged = _staged(oecd, "crs", body)
        name = f"oecd/crs/{staged.sha256}.zip"
    elif fault == "stale release":
        staged = dataclasses.replace(staged, release=_PREVIOUS)
    elif fault == "another url":
        staged = dataclasses.replace(staged, url=_url("crs-old"))
    elif fault == "confirmation of another token":
        staged = dataclasses.replace(
            staged, token='"crs-9"', probe_token=None, sha256=None, size=None
        )
        body = json.dumps(staged.dump()).encode()
        name = f"oecd/crs/confirm-{hashlib.sha256(body).hexdigest()}.json"
    else:
        name = "oecd/crs/notes.txt"
    staging.put(name, body, staged.dump())
    dac1 = _zip(b"dac1 v2")
    dac1_key = f"oecd/dac1/{hashlib.sha256(dac1).hexdigest()}.zip"
    staging.put(dac1_key, dac1, _staged(oecd, "dac1", dac1).dump())
    monkeypatch.setattr(refresher, "_client_from_env", lambda: s3)
    monkeypatch.setattr(refresher, "_staging_from_env", lambda: staging)
    monkeypatch.setenv("R2_BUCKET", _BUCKET)

    assert (
        refresher.main(["--ingest-staged", "--dataset", "crs", "--dataset", "dac1"])
        == 1
    )

    assert s3.manifest().files[url] == old
    assert s3.records()[url] == record
    assert [k for k in s3.objects if k.startswith("oecd/crs/")] == [old.object]
    assert s3.manifest().files[oecd.files["dac1"].url].object == dac1_key
    assert f"rejected gs://{_STAGING}/{name}" in caplog.text
    # The rejected object is deleted with the one applied.
    assert staging.objects == {}
    assert _current_lines(capsys) == []


def test_staged_crs_file_is_published_without_one_for_crs_reduced(oecd, capsys):
    # crs and crs-reduced share the CRS dataflow's release, and each has its
    # own file and entry.
    s3 = FakeS3()
    staging = FakeStaging()
    crs_url, _ = _seed_confirmed(s3, oecd, "crs", _PREVIOUS)
    reduced_url = oecd.files["crs-reduced"].url
    reduced = _entry("crs-reduced", _zip(b"crs-reduced"), token='"crs-reduced-1"')
    s3.write_manifest(
        {**s3.manifest().files, reduced_url: reduced},
        {**s3.records(), reduced_url: _record(_PREVIOUS)},
    )
    s3.objects[reduced.object] = _zip(b"crs-reduced")
    body = _zip(b"crs v2")
    staging.put(
        f"oecd/crs/{hashlib.sha256(body).hexdigest()}.zip",
        body,
        _staged(oecd, "crs", body).dump(),
    )

    assert _ingest(s3, staging, "crs", "crs-reduced") == []

    files = s3.manifest().files
    assert files[crs_url].sha256 == hashlib.sha256(body).hexdigest()
    assert files[reduced_url] == reduced
    assert s3.records()[reduced_url] == _record(_PREVIOUS)
    assert _current_lines(capsys) == []


@pytest.mark.parametrize(
    "newest", ["file", "early file", "early file, probed last", "waiting confirmations"]
)
def test_newest_staged_file_that_fits_wins_and_the_others_are_deleted(oecd, newest):
    s3 = FakeS3()
    staging = FakeStaging()
    url, entry = _seed_confirmed(s3, oecd, "dac1", _PREVIOUS)
    older, newer = _zip(b"dac1 v2"), _zip(b"dac1 v3")
    confirmations = newest == "waiting confirmations"
    # The early file is uploaded last. When it asked OECD first, at _T0, the
    # older upload is later news and wins. When it asked last, it outdates it.
    early = newest.startswith("early file")
    probed = _T0 + timedelta(seconds=90 if newest.endswith("probed last") else 0)
    for minutes, body in [(1, newer)] if confirmations else [(1, older), (2, newer)]:
        changes = {"last_modified": _OCT}
        if early and body == newer:
            changes = {
                "token": '"dac1-3"',
                "probe_token": '"dac1-3"',
                "last_modified": _SEP,
                "staged_at": probed,
            }
        staging.put(
            f"oecd/dac1/{hashlib.sha256(body).hexdigest()}.zip",
            body,
            _staged(oecd, "dac1", body, **changes).dump(),
            created=_T0 + timedelta(minutes=minutes),
        )
    if confirmations:
        # Staged after the download, and dated before the release, so each
        # leaves the entry unconfirmed. The file wins.
        for minutes in (2, 3):
            staged_at = _T0 + timedelta(minutes=minutes)
            staged = refresher._StagedFile(
                url=url,
                token=entry.token,
                token_kind="etag",
                last_modified=_SEP,
                release=_CURRENT,
                staged_at=staged_at,
            )
            body = json.dumps(staged.dump()).encode()
            staging.put(
                f"oecd/dac1/confirm-{hashlib.sha256(body).hexdigest()}.json",
                body,
                staged.dump(),
                created=staged_at,
            )

    assert _ingest(s3, staging, "dac1") == []

    winner, stored = (older, 1) if newest == "early file" else (newer, 0)
    assert s3.manifest().files[url].sha256 == hashlib.sha256(winner).hexdigest()
    assert s3.records()[url].confirms(_CURRENT) == (newest != "early file, probed last")
    older_name = f"{hashlib.sha256(older).hexdigest()}.zip"
    assert sum(k.endswith(older_name) for k in s3.objects) == stored
    assert staging.objects == {}


def test_early_file_staged_before_a_waiting_confirmation_is_skipped(oecd):
    # OECD went back to the mirror's file after the stage that downloaded the
    # other, so storing it would roll the entry back.
    s3 = FakeS3()
    staging = FakeStaging()
    url, entry = _seed_confirmed(s3, oecd, "dac1", _PREVIOUS)
    body = _zip(b"dac1 v0")
    staged = _staged(oecd, "dac1", body, last_modified=_SEP)
    staging.put(
        f"oecd/dac1/{staged.sha256}.zip",
        body,
        staged.dump(),
        created=_T0 + timedelta(minutes=1),
    )
    confirmation = refresher._StagedFile(
        url=url,
        token=entry.token,
        token_kind="etag",
        last_modified=_SEP,
        release=_CURRENT,
    )
    body = json.dumps(confirmation.dump()).encode()
    staging.put(
        f"oecd/dac1/confirm-{hashlib.sha256(body).hexdigest()}.json",
        body,
        confirmation.dump(),
        created=_T0 + timedelta(minutes=2),
    )

    assert _ingest(s3, staging, "dac1") == []

    assert s3.manifest().files[url] == entry
    assert s3.records()[url].confirmed_at is None
    assert staging.objects == {}


@pytest.mark.parametrize("kind", ["file", "confirmation"])
def test_object_staged_before_the_entry_was_confirmed_is_skipped(oecd, capsys, kind):
    # A run confirmed the entry for the current release after the object was
    # staged, so applying the object could roll the entry back.
    s3 = FakeS3()
    staging = FakeStaging()
    url, entry = _seed_confirmed(s3, oecd, "dac1", _CURRENT)
    confirmed = dataclasses.replace(entry, checked_at=_T0 + timedelta(minutes=30))
    s3.write_manifest({url: confirmed}, s3.records())
    staged_at = _T0 + timedelta(minutes=10)
    if kind == "file":
        body = _zip(b"dac1 v0")
        staged = _staged(oecd, "dac1", body, staged_at=staged_at)
        name = f"oecd/dac1/{staged.sha256}.zip"
    else:
        staged = refresher._StagedFile(
            url=url,
            token=entry.token,
            token_kind="etag",
            last_modified=_SEP,
            release=_CURRENT,
            staged_at=staged_at,
        )
        body = json.dumps(staged.dump()).encode()
        name = f"oecd/dac1/confirm-{hashlib.sha256(body).hexdigest()}.json"
    staging.put(name, body, staged.dump(), created=staged_at)

    assert _ingest(s3, staging, "dac1") == []

    assert s3.manifest().files[url] == dataclasses.replace(entry, checked_at=_RUN_AT)
    assert [op for op in s3.ops if op[0] == "upload"] == []
    assert staging.objects == {}
    assert len(_current_lines(capsys)) == 1


@pytest.mark.parametrize(
    ("staged_at", "checked_at"),
    [
        (_T0 + timedelta(minutes=5), _T0 + timedelta(minutes=5)),
        (_T0 + timedelta(hours=5), _T0 + timedelta(minutes=10)),
        (None, _T0 + timedelta(minutes=10)),
    ],
    ids=["recorded", "recorded after the upload", "not recorded"],
)
def test_staged_file_sets_checked_at_to_its_stage_time(oecd, staged_at, checked_at):
    s3 = FakeS3()
    staging = FakeStaging()
    url, _ = _seed_confirmed(s3, oecd, "dac1", _PREVIOUS)
    body = _zip(b"dac1 v2")
    staged = _staged(oecd, "dac1", body, staged_at=staged_at)
    staging.put(
        f"oecd/dac1/{staged.sha256}.zip",
        body,
        staged.dump(),
        created=_T0 + timedelta(minutes=10),
    )

    assert _ingest(s3, staging, "dac1") == []

    assert s3.manifest().files[url].checked_at == checked_at


def test_ingest_that_loses_the_lease_publishes_nothing_and_keeps_staged_objects(
    oecd,
):
    s3 = FakeS3()
    staging = FakeStaging()
    s3.write_manifest({})
    body = _zip(b"dac1 v2")
    staging.put(
        f"oecd/dac1/{hashlib.sha256(body).hexdigest()}.zip",
        body,
        _staged(oecd, "dac1", body).dump(),
    )
    before = dict(staging.objects)
    s3.on_upload = lambda: s3.write_lease(owner="newer")

    with pytest.raises(refresher.RefreshConflictError):
        _ingest(s3, staging, "dac1")

    assert s3.manifest().files == {}
    assert staging.objects == before


def test_status_prints_each_entry_of_the_live_manifest(oecd, monkeypatch, capsys):
    s3 = FakeS3()
    _seed_confirmed(s3, oecd, "dac1", _CURRENT, last_modified=None)
    url = oecd.files["dac2a"].url
    waiting = dataclasses.replace(
        _entry("dac2a", _zip(b"dac2a"), token='"dac2a-1"'), last_modified=_SEP
    )
    s3.write_manifest(
        {**s3.manifest().files, url: waiting},
        {**s3.records(), url: _record(_FRESH, confirmed_at=None)},
    )
    _serve_manifest(monkeypatch, s3)

    assert (
        refresher.main(
            ["--status", "--dataset", "dac1", "--dataset", "dac2a", "--dataset", "crs"]
        )
        == 0
    )

    assert capsys.readouterr().out.splitlines() == [
        "dac1: checked_at 2026-11-01T12:00:00Z, last_modified unknown, confirmed "
        "for release 1.7 (validFrom 2026-10-01T12:00:00Z) at 2026-11-01T12:00:00Z",
        f"dac2a: checked_at 2026-11-01T12:00:00Z, last_modified {_SEP}, waiting "
        "for OECD's file for release 1.8 (validFrom 2026-11-01T12:00:00Z), first "
        "read at 2026-11-01T12:00:00Z",
        "crs: not in the mirror",
    ]
