"""Tests for the bulk-file mirror standing in for a challenged OECD download.

A fake network stands behind the one requests session every bulk request
uses, so each test sees exactly which URLs were requested.
"""

import hashlib
import io
import json
import logging
import os
from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest
import requests

from oda_reader import bulk_download_crs, register_bulk_file, release
from oda_reader._cache.manager import ISO_FORMAT, CacheManager, bulk_cache_manager
from oda_reader.crs import CRS_BULK_LABEL
from oda_reader.download import download_tools
from oda_reader.download.download_tools import (
    CRS_FLOW_URL,
    BulkProbe,
    _ensure_cached_bulk_file,
    bulk_download_parquet,
)
from oda_reader.download.mirror import MIRROR_ENV_VAR
from oda_reader.exceptions import BulkDownloadChallengeError, BulkDownloadHTTPError

_OECD_URL = "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS.parquet"
_BASE = "https://mirror.example.org/oecd/"
_MIRROR_TOKEN = '"oecd-2"'


def _parquet(rows: int) -> bytes:
    buffer = io.BytesIO()
    pd.DataFrame({"donor_code": range(rows)}).to_parquet(buffer)
    return buffer.getvalue()


_OLD = _parquet(2)
_NEW = _parquet(3)


class _Response:
    def __init__(self, status_code, body=b"", headers=None):
        self.status_code = status_code
        self.headers = headers or {}
        self.encoding = None
        self._body = body

    def iter_content(self, chunk_size=8192):
        return iter([self._body] if self._body else [])

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False


class FakeNet:
    """OECD's file host and the mirror, behind the shared bulk session.

    OECD refuses every request with `refusal`, a Cloudflare challenge by
    default, unless `oecd_token` is set, in which case it serves `oecd_body`
    under that token, with `oecd_last_modified` as its Last-Modified header
    when set. `probe_failure`, when set, is the HTTP status or exception OECD
    answers the ranged version probe with instead. The mirror serves
    `manifest` and the bodies in `objects`, keyed by URL, and answers anything
    else with a 404. `requested` holds each URL without the stamp that gets
    past OECD's edge cache.
    """

    def __init__(self, mocker) -> None:
        self.requested: list[str] = []
        self.oecd_token: str | None = None
        self.refusal: tuple[int, dict] = (
            403,
            {"cf-mitigated": "challenge", "cf-ray": "ray-1"},
        )
        self.probe_failure: int | Exception | None = None
        self.oecd_body = _OLD
        self.oecd_last_modified: str | None = None
        self.manifest: dict | None = None
        self.objects: dict[str, bytes] = {}
        session = mocker.Mock()
        session.get.side_effect = self._get
        for module in ("download_tools", "mirror"):
            mocker.patch(
                f"oda_reader.download.{module}._get_bulk_stream_session",
                return_value=session,
            )
        self.wait = mocker.patch(
            "oda_reader.download.download_tools.API_RATE_LIMITER.wait"
        )

    def mirror_requests(self) -> list[str]:
        return [url for url in self.requested if url.startswith(_BASE)]

    def object_requests(self) -> list[str]:
        return [url for url in self.mirror_requests() if url in self.objects]

    def publish(
        self,
        body: bytes = _NEW,
        *,
        token: str = _MIRROR_TOKEN,
        checked_at: datetime | None = None,
        served: bytes | None = None,
        last_modified: str | None = None,
    ) -> str:
        """List *body* in the manifest; serve *served* (default *body*) for it."""
        sha = hashlib.sha256(body).hexdigest()
        checked_at = checked_at or datetime.now(UTC) - timedelta(days=1)
        self.manifest = {
            "schema": 1,
            "generated_at": "2026-11-02T15:00:00Z",
            "attribution": "OECD",
            "files": {
                _OECD_URL: {
                    "token": token,
                    "token_kind": "etag",
                    "label_release": "v20261006",
                    "object": f"oecd/crs/{sha}.parquet",
                    "size": len(body),
                    "sha256": sha,
                    "checked_at": checked_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "last_modified": last_modified,
                }
            },
        }
        url = f"{_BASE}crs/{sha}.parquet"
        self.objects[url] = body if served is None else served
        return url

    def _get(self, address, headers=None, **_kwargs):
        url = address.partition("?refresh=")[0]
        self.requested.append(url)
        if url == _OECD_URL and "Range" in (headers or {}):
            if isinstance(self.probe_failure, Exception):
                raise self.probe_failure
            if self.probe_failure is not None:
                return _Response(self.probe_failure, b"Service unavailable")
        if url == _OECD_URL:
            if self.oecd_token is None:
                status, headers = self.refusal
                return _Response(status, b"<html>", headers)
            headers = {"ETag": self.oecd_token}
            if self.oecd_last_modified is not None:
                headers["Last-Modified"] = self.oecd_last_modified
            return _Response(200, self.oecd_body, headers)
        if url == f"{_BASE}manifest.json" and self.manifest is not None:
            return _Response(200, json.dumps(self.manifest).encode())
        if url in self.objects:
            # R2's own ETag, which must never be recorded as the version.
            return _Response(200, self.objects[url], {"ETag": '"r2-etag"'})
        return _Response(404, b"Not found")


@pytest.fixture
def net(mocker, monkeypatch):
    monkeypatch.setenv(MIRROR_ENV_VAR, _BASE)
    return FakeNet(mocker)


def _ensure(
    version: str | None,
    *,
    refused: bool = False,
    release: str | None = "v20261007",
    refresh: bool = False,
    last_modified: str | None = None,
):
    """Serve the CRS file as `scan` does, with the annotation's label *release*."""
    return _ensure_cached_bulk_file(
        _OECD_URL,
        BulkProbe(
            None if version is None else (version, "etag"),
            refused=refused,
            last_modified=last_modified,
        ),
        flow_url=CRS_FLOW_URL,
        label=CRS_BULK_LABEL,
        manager=bulk_cache_manager(),
        release=release,
        refresh=refresh,
    )


def _rewrite_records(*, days_ago: float, **fields) -> None:
    """Date every cached record *days_ago* back and set *fields* on it."""
    manager = bulk_cache_manager()
    manifest = json.loads(manager.manifest_path.read_text())
    for record in manifest.values():
        downloaded = datetime.now(UTC) - timedelta(days=days_ago)
        record.update({"downloaded_at": downloaded.strftime(ISO_FORMAT), **fields})
    manager.manifest_path.write_text(json.dumps(manifest))


def _cache_from_oecd(net: FakeNet, token: str, *, days_ago: float = 0) -> None:
    """Download *token* from OECD, then move its record *days_ago* into the past."""
    net.oecd_token = token
    _ensure(token)
    net.oecd_token = None
    _rewrite_records(days_ago=days_ago)
    net.requested.clear()


def _cached_files() -> list[str]:
    return sorted(
        path.name
        for path in bulk_cache_manager().base_dir.iterdir()
        if path.name not in ("manifest.json", ".cache.lock")
    )


@pytest.mark.unit
class TestChallengedDownload:
    @pytest.mark.parametrize(
        ("announced", "refused", "label_release"),
        [
            # The manifest's label names the mirror's copy.
            (None, True, "v20261006"),
            # OECD announced the mirror's token, so the annotation's label
            # names it.
            (_MIRROR_TOKEN, False, "v20261007"),
        ],
    )
    def test_mirror_serves_under_oecds_token(
        self, net, caplog, announced, refused, label_release
    ):
        net.publish(checked_at=datetime(2026, 11, 1, 9, 30, tzinfo=UTC))

        with caplog.at_level(logging.WARNING):
            path, record = _ensure(announced, refused=refused)

        assert path.read_bytes() == _NEW
        assert record["version"] == _MIRROR_TOKEN
        assert record["version_kind"] == "etag"
        assert record["release"] == label_release
        assert record["source"] == "mirror"
        assert record["content_hash"] == f"sha256:{hashlib.sha256(_NEW).hexdigest()}"
        assert _BASE in caplog.text
        assert "2026-11-01 09:30" in caplog.text
        # Only OECD's request waits on OECD's rate limiter.
        assert net.wait.call_count == net.requested.count(_OECD_URL) == 1

    def test_dataset_without_a_label_release_gets_none_from_the_mirror(self, net):
        net.publish()

        _path, record = _ensure(None, refused=True, release=None)

        assert record["version"] == _MIRROR_TOKEN
        assert record["release"] is None

    @pytest.mark.parametrize(
        "refusal",
        [(403, {}), (429, {}), (429, {"Retry-After": "3600"})],
        ids=["403", "429", "429-long-wait"],
    )
    def test_mirror_serves_after_a_plain_refusal(self, net, refusal):
        net.refusal = refusal
        net.publish()

        path, record = _ensure('"oecd-2"')

        assert path.read_bytes() == _NEW
        assert (record["version"], record["source"]) == (_MIRROR_TOKEN, "mirror")

    def test_other_http_errors_leave_the_mirror_alone(self, net):
        net.refusal = (500, {})
        net.publish()

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            _ensure('"oecd-2"')

        assert exc_info.value.status_code == 500
        assert net.mirror_requests() == []

    def test_mirror_failure_raises_oecds_refusal_with_a_note(self, net):
        net.refusal = (429, {})
        net.publish(served=_OLD)

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            _ensure('"oecd-2"')

        assert not isinstance(exc_info.value, BulkDownloadChallengeError)
        assert exc_info.value.status_code == 429
        assert "manifest says" in "\n".join(exc_info.value.__notes__)
        assert bulk_cache_manager().list_records() == []

    @pytest.mark.parametrize(
        "served",
        [_OLD, _NEW[:-1] + bytes([_NEW[-1] ^ 1])],
        ids=["size-mismatch", "hash-mismatch"],
    )
    def test_corrupt_mirror_copy_raises_the_challenge(self, net, served):
        net.publish(served=served)

        with pytest.raises(BulkDownloadChallengeError) as exc_info:
            _ensure(None)

        assert "manifest says" in "\n".join(exc_info.value.__notes__)
        assert bulk_cache_manager().list_records() == []
        assert _cached_files() == []

    def test_mirror_404_raises_the_challenge_not_a_404(self, net, mocker):
        url = net.publish()
        del net.objects[url]
        resolve = mocker.patch.object(download_tools, "_resolve_and_probe_bulk_file")

        with pytest.raises(BulkDownloadChallengeError) as exc_info:
            bulk_download_parquet(
                url=_OECD_URL, flow_url=CRS_FLOW_URL, label=CRS_BULK_LABEL
            )

        assert exc_info.value.status_code == 403
        assert "HTTP 404" in "\n".join(exc_info.value.__notes__)
        assert url in net.requested
        resolve.assert_not_called()
        assert bulk_cache_manager().list_records() == []

    def test_mirror_off_raises_the_challenge_without_asking_it(self, net, monkeypatch):
        monkeypatch.setenv(MIRROR_ENV_VAR, "off")
        net.publish()

        with pytest.raises(BulkDownloadChallengeError) as exc_info:
            _ensure(None)

        assert not hasattr(exc_info.value, "__notes__")
        assert net.mirror_requests() == []

    @pytest.mark.parametrize(
        "call",
        [lambda: _ensure('"oecd-1"'), lambda: release("crs")],
        ids=["ensure", "release"],
    )
    def test_invalid_mirror_setting_raises_before_any_request(
        self, net, monkeypatch, mocker, call
    ):
        monkeypatch.setenv(MIRROR_ENV_VAR, "http://mirror.example.org/oecd/")
        resolve = mocker.patch(
            "oda_reader._tables._resolve_bulk_file", return_value=(_OECD_URL, None)
        )

        with pytest.raises(ValueError, match=MIRROR_ENV_VAR):
            call()

        resolve.assert_not_called()
        assert net.requested == []

    def test_unchallenged_download_makes_no_mirror_request(self, net):
        net.publish()
        net.oecd_token = '"oecd-1"'

        _path, record = _ensure('"oecd-1"')

        assert record["source"] == "download"
        assert net.requested == [_OECD_URL]


@pytest.mark.unit
class TestChallengedProbe:
    """The version probe failed, so the mirror's token stands in for OECD's."""

    def test_cache_older_than_the_mirror_check_is_refetched(self, net):
        _cache_from_oecd(net, '"oecd-1"', days_ago=2)
        net.publish(checked_at=datetime.now(UTC) - timedelta(days=1))

        path, record = _ensure(None, refused=True)

        assert path.read_bytes() == _NEW
        assert (record["version"], record["source"]) == (_MIRROR_TOKEN, "mirror")
        assert record["release"] == "v20261006"

    def test_lagging_mirror_warns_on_every_read_not_only_the_download(
        self, net, caplog
    ):
        net.publish()  # label release v20261006
        _ensure(None, refused=True, release="v20261007")
        net.requested.clear()
        caplog.clear()

        with caplog.at_level(logging.WARNING, logger="oda_reader.download.mirror"):
            _path, record = _ensure(None, refused=True, release="v20261007")

        assert net.object_requests() == []
        assert record["release"] == "v20261006"
        lag_warnings = [
            r for r in caplog.records if r.name == "oda_reader.download.mirror"
        ]
        assert len(lag_warnings) == 1

    def test_oecd_bytes_after_a_refused_probe_draw_no_mirror_warning(self, net, caplog):
        """OECD refused the probe but served the download, so the bytes are OECD's."""
        _cache_from_oecd(net, '"oecd-1"', days_ago=2)
        net.publish(checked_at=datetime.now(UTC) - timedelta(days=1))
        net.oecd_token = '"oecd-3"'
        caplog.clear()

        with caplog.at_level(logging.WARNING):
            _path, record = _ensure(None, refused=True, release="v20261007")

        assert (record["version"], record["source"]) == ('"oecd-3"', "download")
        # No probe confirmed that the annotation's release names these bytes.
        assert record["release"] is None
        assert net.object_requests() == []
        assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []

    def test_oecd_bytes_under_the_mirrors_token_take_no_mirror_label(self, net, caplog):
        """OECD refused the probe but served the file the mirror holds."""
        net.publish()  # label release v20261006
        net.oecd_token = _MIRROR_TOKEN
        net.oecd_body = _NEW

        with caplog.at_level(logging.WARNING, logger="oda_reader.download.mirror"):
            _path, record = _ensure(None, refused=True, release="v20261007")
            _path, record = _ensure(None, refused=True, release="v20261007")

        assert (record["version"], record["source"]) == (_MIRROR_TOKEN, "download")
        # No probe confirmed the annotation for these bytes.
        assert record["release"] is None
        assert net.object_requests() == []
        assert [
            r for r in caplog.records if r.name == "oda_reader.download.mirror"
        ] == []

    def test_registered_copy_older_than_the_mirror_check_is_kept(self, net, tmp_path):
        """A registered file is replaced only by the version OECD announces."""
        path = tmp_path / "CRS.parquet"
        path.write_bytes(_OLD)
        register_bulk_file(path, url=_OECD_URL, version='"registered"')
        _rewrite_records(days_ago=2)
        net.requested.clear()
        net.publish(checked_at=datetime.now(UTC) - timedelta(days=1))

        path, record = _ensure(None, refused=True)

        assert path.read_bytes() == _OLD
        assert (record["version"], record["source"]) == ('"registered"', "registered")
        assert net.object_requests() == []

    def test_cache_newer_than_the_mirror_check_is_kept(self, net):
        _cache_from_oecd(net, '"oecd-3"', days_ago=0)
        net.publish(checked_at=datetime.now(UTC) - timedelta(days=1))

        path, record = _ensure(None, refused=True)

        assert path.read_bytes() == _OLD
        assert (record["version"], record["source"]) == ('"oecd-3"', "download")
        assert net.object_requests() == []

    def test_cache_holding_the_mirror_copy_by_hash_is_kept(self, net):
        _cache_from_oecd(net, '"oecd-1"', days_ago=2)
        net.publish(_OLD, checked_at=datetime.now(UTC) - timedelta(days=1))
        manager = bulk_cache_manager()
        key, _path, record = manager.find_record(
            key=download_tools._bulk_cache_key(_OECD_URL)
        )
        digest = hashlib.sha256(_OLD).hexdigest()
        manager.set_content_hash(
            key, f"sha256:{digest}", payload_id=record["payload_id"]
        )

        _path, record = _ensure(None, refused=True)

        assert record["version"] == '"oecd-1"'
        assert net.object_requests() == []

    @pytest.mark.parametrize("source", ["download", "registered"])
    def test_cache_holding_the_mirror_bytes_unhashed_is_kept(
        self, net, tmp_path, source
    ):
        """A copy of the mirror's bytes under another token or none is hashed once."""
        if source == "download":
            net.oecd_body = _NEW
            _cache_from_oecd(net, '"oecd-1"', days_ago=2)
        else:
            path = tmp_path / "CRS.parquet"
            path.write_bytes(_NEW)
            register_bulk_file(path, url=_OECD_URL, version=None)
            _rewrite_records(days_ago=2)
            net.requested.clear()
        net.publish(_NEW, checked_at=datetime.now(UTC) - timedelta(days=1))

        path, record = _ensure(None, refused=True)

        assert path.read_bytes() == _NEW
        assert record["source"] == source
        assert record["version"] != _MIRROR_TOKEN
        assert net.object_requests() == []
        [listed] = bulk_cache_manager().list_records()
        assert listed["content_hash"] == f"sha256:{hashlib.sha256(_NEW).hexdigest()}"

    def test_expired_copy_of_the_mirror_bytes_is_kept_without_a_download(
        self, net, caplog
    ):
        net.oecd_body = _NEW
        _cache_from_oecd(net, '"oecd-1"', days_ago=100)
        _key, _path, before = bulk_cache_manager().find_record(
            key=download_tools._bulk_cache_key(_OECD_URL)
        )
        net.publish(_NEW, checked_at=datetime.now(UTC) - timedelta(days=1))

        with caplog.at_level(logging.WARNING):
            path, record = _ensure(None, refused=True, release=None)

        assert path.read_bytes() == _NEW
        assert (record["version"], record["source"]) == ('"oecd-1"', "download")
        # Using the mirror's copy warns, as a mirror download does.
        assert [r.name for r in caplog.records if r.levelno == logging.WARNING] == [
            "oda_reader.download.download_tools"
        ]
        assert record["payload_id"] == before["payload_id"]
        downloaded = datetime.strptime(record["downloaded_at"], ISO_FORMAT)
        assert datetime.now(UTC) - downloaded < timedelta(hours=1)
        assert net.requested.count(_OECD_URL) == 1
        assert net.object_requests() == []

    @pytest.mark.parametrize("cached", [False, True])
    def test_legacy_reader_reads_the_mirror_copy(self, net, mocker, cached):
        """A challenged probe reaches the cache through the public URL resolver."""
        mocker.patch.object(
            download_tools, "_resolve_bulk_file", return_value=(_OECD_URL, None)
        )
        if cached:
            _cache_from_oecd(net, '"oecd-1"', days_ago=2)
        net.publish()

        result = bulk_download_crs()

        pd.testing.assert_frame_equal(result, pd.read_parquet(io.BytesIO(_NEW)))
        [record] = bulk_cache_manager().list_records()
        assert (record["version"], record["source"]) == (_MIRROR_TOKEN, "mirror")


@pytest.mark.unit
def test_mirror_older_than_the_cache_is_not_used(net):
    """OECD announces a new file. The cache was downloaded after the mirror's check."""
    _cache_from_oecd(net, '"oecd-3"', days_ago=0)
    net.publish(checked_at=datetime.now(UTC) - timedelta(days=1))

    with pytest.raises(BulkDownloadChallengeError) as exc_info:
        _ensure('"oecd-4"')

    assert "may be older" in "\n".join(exc_info.value.__notes__)
    assert net.object_requests() == []
    [record] = bulk_cache_manager().list_records()
    assert record["version"] == '"oecd-3"'


@pytest.mark.unit
@pytest.mark.parametrize("cached_by", ["oecd", "mirror"])
def test_lagging_mirror_holding_the_cached_copy_serves_it(net, caplog, cached_by):
    """OECD announces a newer file than the mirror's, which is already cached.

    Every read serves the cached copy with a warning, whether the first read
    found the cache empty and took the mirror's copy or found OECD's copy of
    the same version.
    """
    net.publish(_OLD)
    if cached_by == "oecd":
        _cache_from_oecd(net, _MIRROR_TOKEN, days_ago=2)
    else:
        _ensure('"oecd-3"')  # the cache is empty, so the mirror's copy is downloaded
        net.requested.clear()
    caplog.clear()

    with caplog.at_level(logging.WARNING):
        path, record = _ensure('"oecd-3"')

    assert path.read_bytes() == _OLD
    assert record["version"] == _MIRROR_TOKEN
    # The mirror's bytes carry the manifest's label. OECD's carry the label
    # its probe confirmed when they were downloaded.
    assert record["release"] == ("v20261006" if cached_by == "mirror" else "v20261007")
    assert net.object_requests() == []
    [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert '"oecd-3"' in warning.getMessage()


@pytest.mark.unit
@pytest.mark.parametrize("cached_by", ["oecd", "mirror", "other token"])
def test_kept_mirror_copy_is_hashed_once_until_the_file_changes(net, mocker, cached_by):
    """OECD announces a newer file and refuses it. The cache holds the mirror's bytes.

    Each read keeps the cached copy. Only the first read, and the first after
    the file's modification time changes, hashes it.
    """
    net.publish(_OLD)
    if cached_by == "oecd":
        _cache_from_oecd(net, _MIRROR_TOKEN, days_ago=2)
    elif cached_by == "mirror":
        _ensure('"oecd-3"')  # the cache is empty, so the mirror's copy is downloaded
        net.requested.clear()
    else:
        _cache_from_oecd(net, '"oecd-1"', days_ago=2)
    hashed = mocker.patch.object(
        download_tools, "file_sha256", wraps=download_tools.file_sha256
    )

    def hashes_per_read() -> int:
        hashed.reset_mock()
        path, _record = _ensure('"oecd-3"')
        assert path.read_bytes() == _OLD
        return hashed.call_count

    assert [hashes_per_read(), hashes_per_read()] == [1, 0]

    [record] = bulk_cache_manager().list_records()
    cached = bulk_cache_manager().base_dir / record["filename"]
    stat = cached.stat()
    os.utime(cached, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))

    assert [hashes_per_read(), hashes_per_read()] == [1, 0]
    assert net.object_requests() == []


@pytest.mark.unit
@pytest.mark.parametrize("use_raw_cache", [True, False], ids=["cached", "uncached"])
@pytest.mark.parametrize(
    ("annotation", "warns"), [("v20261007", True), ("v20261006", False)]
)
def test_bulk_reader_warns_when_the_mirror_lags_the_annotation(
    net, mocker, caplog, use_raw_cache, annotation, warns
):
    mocker.patch.object(
        download_tools, "_resolve_bulk_file", return_value=(_OECD_URL, annotation)
    )
    net.probe_failure = 403
    net.publish()  # label release v20261006

    with caplog.at_level(logging.WARNING, logger="oda_reader.download.mirror"):
        result = bulk_download_crs(use_raw_cache=use_raw_cache)

    pd.testing.assert_frame_equal(result, pd.read_parquet(io.BytesIO(_NEW)))
    lag_warnings = [r for r in caplog.records if r.name == "oda_reader.download.mirror"]
    assert len(lag_warnings) == warns


@pytest.mark.unit
class TestUpstreamDates:
    """OECD's Last-Modified dates decide between a cached copy and the mirror's."""

    def test_older_copy_downloaded_after_the_check_gives_way(self, net):
        net.oecd_last_modified = "Mon, 05 Oct 2026 08:00:00 GMT"
        _cache_from_oecd(net, '"oecd-1"', days_ago=0)
        net.publish(
            checked_at=datetime.now(UTC) - timedelta(days=1),
            last_modified="Thu, 08 Oct 2026 09:15:00 GMT",
        )

        path, record = _ensure('"oecd-4"', refresh=True)

        assert path.read_bytes() == _NEW
        assert (record["version"], record["source"]) == (_MIRROR_TOKEN, "mirror")

    def test_newer_copy_downloaded_before_the_check_stays(self, net):
        net.oecd_last_modified = "Fri, 09 Oct 2026 08:00:00 GMT"
        _cache_from_oecd(net, '"oecd-3"', days_ago=2)
        net.publish(
            checked_at=datetime.now(UTC) - timedelta(days=1),
            last_modified="Thu, 08 Oct 2026 09:15:00 GMT",
        )

        with pytest.raises(BulkDownloadChallengeError) as exc_info:
            _ensure('"oecd-4"', refresh=True)

        assert "may be older" in "\n".join(exc_info.value.__notes__)
        assert net.object_requests() == []


_OCT = "Thu, 08 Oct 2026 09:15:00 GMT"
_DEC = "Fri, 18 Dec 2026 17:44:00 GMT"


@pytest.mark.unit
class TestOecdEdgeLagsTheCache:
    """The mirror delivered a new file and OECD's edge cache serves the old one."""

    @pytest.fixture(autouse=True)
    def _cached_from_the_mirror(self, net):
        net.publish(last_modified=_DEC)
        _ensure(None, refused=True)
        net.oecd_token, net.oecd_body = '"oecd-1"', _OLD
        net.oecd_last_modified = _OCT
        net.requested.clear()

    @pytest.mark.parametrize("days_ago", [0, 0.9])
    def test_reader_keeps_the_newer_copy_without_a_download(
        self, net, mocker, days_ago
    ):
        _rewrite_records(days_ago=days_ago)
        mocker.patch.object(
            download_tools, "_resolve_bulk_file", return_value=(_OECD_URL, "v20261007")
        )

        assert len(bulk_download_crs()) == 3

        assert net.requested == [_OECD_URL]  # the probe
        [record] = bulk_cache_manager().list_records()
        assert (record["version"], record["release"]) == (_MIRROR_TOKEN, "v20261006")

    @pytest.mark.parametrize("last_modified", [_OCT, None], ids=["dated", "undated"])
    @pytest.mark.parametrize(
        "record",
        [{"days_ago": 1.1}, {"days_ago": 0, "downloaded_at": "not a date"}],
        ids=["over-a-day", "unreadable-download-date"],
    )
    def test_older_file_replaces_the_copy_once_the_edge_must_have_expired(
        self, net, record, last_modified
    ):
        """OECD withdrew the newer file and put the earlier one back."""
        _rewrite_records(**record)

        path, record = _ensure('"oecd-1"', last_modified=last_modified)

        assert path.read_bytes() == _OLD
        assert (record["version"], record["source"]) == ('"oecd-1"', "download")

    def test_older_download_is_discarded_once_per_token(self, net):
        """The public resolver hands the reader a token and no date."""
        _rewrite_records(days_ago=0.8)
        [before] = bulk_cache_manager().list_records()

        for _ in range(2):
            assert len(bulk_download_parquet(_OECD_URL, version='"oecd-1"')) == 3

        assert net.requested == [_OECD_URL]  # one download
        [record] = bulk_cache_manager().list_records()
        assert (record["version"], record["release"]) == (_MIRROR_TOKEN, "v20261006")
        # Discarding the download does not restart the day.
        assert record["downloaded_at"] == before["downloaded_at"]

        net.oecd_token, net.oecd_body = '"oecd-3"', _parquet(4)
        net.oecd_last_modified = "Sat, 19 Dec 2026 09:00:00 GMT"
        assert len(bulk_download_parquet(_OECD_URL, version='"oecd-3"')) == 4

    def test_older_download_replaces_a_damaged_copy(self, net):
        path, _record = _ensure('"oecd-1"', last_modified=_OCT)
        path.write_bytes(b"damaged")

        path, record = _ensure('"oecd-1"')

        assert path.read_bytes() == _OLD
        assert record["version"] == '"oecd-1"'

    @pytest.mark.parametrize(
        ("announced", "refresh"),
        [(_OCT, True), (None, False), ("not a date", False)],
        ids=["refresh", "no-date", "unreadable-date"],
    )
    def test_refresh_or_a_missing_date_takes_oecds_file(self, net, announced, refresh):
        net.oecd_last_modified = announced

        path, record = _ensure('"oecd-1"', last_modified=announced, refresh=refresh)

        assert path.read_bytes() == _OLD
        assert (record["version"], record["source"]) == ('"oecd-1"', "download")


@pytest.mark.unit
class TestKeptCopy:
    """A forced refresh OECD refuses keeps a cached copy only for the mirror's bytes."""

    @pytest.mark.parametrize("source", ["mirror", "registered"])
    def test_damaged_copy_is_replaced_by_the_mirrors(self, net, tmp_path, source):
        net.publish()
        if source == "mirror":
            _ensure(None, refused=True)
        else:
            path = tmp_path / "CRS.parquet"
            path.write_bytes(_NEW)
            register_bulk_file(path, url=_OECD_URL, version=_MIRROR_TOKEN)
        [record] = bulk_cache_manager().list_records()
        cached = bulk_cache_manager().base_dir / record["filename"]
        # A flipped byte in the first data page passes the payload check.
        damaged = bytearray(_NEW)
        damaged[8] ^= 1
        cached.write_bytes(damaged)
        net.requested.clear()

        for _ in range(2):
            path, record = _ensure(None, refused=True, refresh=True)
            assert path.read_bytes() == _NEW

        assert (record["version"], record["source"]) == (_MIRROR_TOKEN, "mirror")
        assert len(net.object_requests()) == 1

    @pytest.mark.parametrize("announced", [None, _MIRROR_TOKEN])
    def test_registered_copy_of_the_mirror_bytes_stays_registered(
        self, net, tmp_path, announced
    ):
        path = tmp_path / "CRS.parquet"
        path.write_bytes(_NEW)
        register_bulk_file(path, url=_OECD_URL, version=None)
        net.publish(checked_at=datetime.now(UTC) - timedelta(days=1))
        net.requested.clear()

        path, record = _ensure(announced, refused=announced is None, refresh=True)

        assert path.read_bytes() == _NEW
        assert (record["source"], record["ttl_days"]) == ("registered", None)
        # OECD announced the mirror's token, which the kept copy carries, so
        # the annotation's release names it.
        assert record["version"] == announced
        assert record.get("release") == (None if announced is None else "v20261007")
        assert net.object_requests() == []


@pytest.mark.unit
class TestUncachedRead:
    @pytest.mark.parametrize(
        ("announced", "warns", "refusal"),
        [
            (_MIRROR_TOKEN, False, None),
            ('"oecd-3"', True, None),
            (_MIRROR_TOKEN, False, (403, {})),
        ],
        ids=["current", "lagging", "plain-403"],
    )
    def test_any_mirror_copy_serves(self, net, caplog, announced, warns, refusal):
        if refusal is not None:
            net.refusal = refusal
        net.publish()

        with caplog.at_level(logging.WARNING):
            result = bulk_download_parquet(
                url=_OECD_URL, version=announced, use_raw_cache=False
            )

        pd.testing.assert_frame_equal(result, pd.read_parquet(io.BytesIO(_NEW)))
        assert ("not the" in caplog.text) is warns
        assert bulk_cache_manager().list_records() == []


@pytest.mark.unit
def test_re_resolve_after_a_404_passes_its_refused_probe_on(net, mocker):
    """Re-resolving a retired URL probes the new URL and passes on its refusal."""
    mocker.patch.object(
        download_tools, "_resolve_bulk_file", return_value=(_OECD_URL, None)
    )
    _cache_from_oecd(net, '"oecd-1"', days_ago=2)
    net.publish()
    retired = "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS-old.parquet"

    result = bulk_download_parquet(
        url=retired, flow_url=CRS_FLOW_URL, label=CRS_BULK_LABEL, version='"oecd-1"'
    )

    pd.testing.assert_frame_equal(result, pd.read_parquet(io.BytesIO(_NEW)))
    record = bulk_cache_manager().find_record(
        key=download_tools._bulk_cache_key(_OECD_URL)
    )[2]
    assert (record["version"], record["source"]) == (_MIRROR_TOKEN, "mirror")


@pytest.mark.unit
@pytest.mark.parametrize(
    ("status", "refused"), [(403, True), (429, True), (503, False)]
)
def test_probe_refused_with_403_or_429_counts_as_refused(net, status, refused):
    net.probe_failure = status

    probe = download_tools._probe_bulk_file(_OECD_URL)

    assert (probe.token, probe.refused) == (None, refused)


@pytest.mark.unit
def test_legacy_reader_reads_the_mirror_copy_after_plain_403s(net, mocker):
    mocker.patch.object(
        download_tools, "_resolve_bulk_file", return_value=(_OECD_URL, None)
    )
    _cache_from_oecd(net, '"oecd-1"', days_ago=2)
    net.publish()
    net.probe_failure = 403
    net.refusal = (403, {})

    result = bulk_download_crs()

    pd.testing.assert_frame_equal(result, pd.read_parquet(io.BytesIO(_NEW)))
    [record] = bulk_cache_manager().list_records()
    assert (record["version"], record["source"]) == (_MIRROR_TOKEN, "mirror")


@pytest.mark.unit
class TestUnchallengedProbe:
    """Users OECD does not challenge never ask the mirror."""

    @pytest.mark.parametrize(
        "failure", [503, requests.Timeout("probe timed out")], ids=["503", "timeout"]
    )
    def test_failed_probe_leaves_the_mirror_alone(self, net, mocker, failure):
        mocker.patch.object(
            download_tools, "_resolve_bulk_file", return_value=(_OECD_URL, None)
        )
        _cache_from_oecd(net, '"oecd-1"', days_ago=2)
        net.publish(checked_at=datetime.now(UTC) - timedelta(days=1))
        net.probe_failure = failure

        result = bulk_download_crs()

        pd.testing.assert_frame_equal(result, pd.read_parquet(io.BytesIO(_OLD)))
        assert net.mirror_requests() == []

    def test_direct_read_without_a_version_leaves_the_mirror_alone(self, net):
        net.publish()
        net.oecd_token = '"oecd-1"'

        bulk_download_parquet(url=_OECD_URL)

        [record] = bulk_cache_manager().list_records()
        assert record["source"] == "download"
        assert net.requested == [_OECD_URL]


@pytest.mark.unit
def test_mirror_decides_on_the_record_present_under_the_lock(net, mocker):
    """A newer OECD copy recorded after the caller first looked is kept."""
    _cache_from_oecd(net, '"oecd-1"', days_ago=2)
    net.publish(checked_at=datetime.now(UTC) - timedelta(days=1))
    ensure_record = CacheManager.ensure_record

    def newer_copy_lands_first(self, entry, **kwargs):
        _rewrite_records(days_ago=0, version='"oecd-3"')
        return ensure_record(self, entry, **kwargs)

    mocker.patch.object(
        CacheManager, "ensure_record", autospec=True, side_effect=newer_copy_lands_first
    )

    with pytest.raises(BulkDownloadChallengeError) as exc_info:
        _ensure('"oecd-4"')

    assert "may be older" in "\n".join(exc_info.value.__notes__)
    assert net.object_requests() == []
    [record] = bulk_cache_manager().list_records()
    assert record["version"] == '"oecd-3"'
