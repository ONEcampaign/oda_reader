"""Bulk reads past the edge cache in front of OECD's file host."""

import io
import logging
from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest
import requests
from urllib3.response import HTTPResponse

import oda_reader
from oda_reader import _http_primitives
from oda_reader._cache.manager import bulk_cache_manager
from oda_reader.download import download_tools
from oda_reader.download.download_tools import (
    _get_with_validated_redirects,
    _probe_bulk_file,
    _stream_to_file,
    bulk_download_parquet,
)
from oda_reader.download.version_discovery import DataflowListing
from oda_reader.exceptions import BulkDownloadChallengeError

CRS_URL = "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS.parquet"
CHALLENGE = {"cf-mitigated": "challenge", "cf-ray": "ray-1"}


class FakeFileHost(requests.adapters.BaseAdapter):
    """OECD's file host behind an edge cache that repeats its answer to an address.

    Attributes:
        release: The release served. Its number is the file's row count, its
            ETag, and its Last-Modified day in December 2026.
        edge: The release the edge cache holds for each address.
        requests: The address of each request, in order.
        now: The time the stamps are made from.
        seconds_per_request: How far each request moves that time.
        refuse_downloads: Whether a request for the whole file is challenged.
        redirects: The target each redirected address answers with.
        unreachable: Whether every request fails to connect.
    """

    def __init__(self) -> None:
        super().__init__()
        self.release = 1
        self.edge: dict[str, int] = {}
        self.requests: list[str] = []
        self.now = datetime(2026, 12, 18, 12, tzinfo=UTC)
        self.seconds_per_request = 0
        self.refuse_downloads = False
        self.redirects: dict[str, str] = {}
        self.unreachable = False

    def send(self, request, **_kwargs):
        self.requests.append(request.url)
        self.now += timedelta(seconds=self.seconds_per_request)
        if self.unreachable:
            path = request.url.removeprefix("https://webfs-dcd.oecd.org")
            raise requests.ConnectionError(f"Max retries exceeded with url: {path} (x)")
        status, body = 200, b""
        if request.url in self.redirects:
            status, headers = 302, {"Location": self.redirects[request.url]}
        elif self.refuse_downloads and "Range" not in request.headers:
            status, headers = 403, CHALLENGE
        else:
            release = self.edge.setdefault(request.url, self.release)
            buffer = io.BytesIO()
            pd.DataFrame({"donor_code": range(release)}).to_parquet(buffer)
            body = buffer.getvalue()
            headers = {
                "ETag": f"etag-{release}",
                "Last-Modified": f"Tue, {release:02} Dec 2026 09:00:00 GMT",
            }
        raw = HTTPResponse(
            body=io.BytesIO(body), headers=headers, status=status, preload_content=False
        )
        return requests.adapters.HTTPAdapter().build_response(request, raw)

    def close(self) -> None:
        pass


@pytest.fixture
def host(mocker, monkeypatch):
    """The fake file host, and a CRS listing that names its file."""
    fake = FakeFileHost()
    session = requests.Session()
    session.mount("https://", fake)
    mocker.patch.object(
        download_tools, "_get_bulk_stream_session", return_value=session
    )
    mocker.patch.object(download_tools.API_RATE_LIMITER, "wait")
    monkeypatch.setattr(_http_primitives, "_utc_now", lambda: fake.now)
    annotation = (
        f'<AnnotationText xml:lang="en">CRS-Parquet-v20261006|{CRS_URL}'
        "</AnnotationText>"
    )
    mocker.patch.object(
        download_tools,
        "read_latest_listing",
        return_value=DataflowListing("DSD_CRS@DF_CRS", "1.8", (), text=annotation),
    )
    return fake


def _scan(**kwargs) -> int:
    return len(pd.read_parquet(oda_reader.scan("crs", **kwargs).path))


@pytest.mark.unit
@pytest.mark.parametrize(
    "read",
    [
        _scan,
        lambda: len(oda_reader.bulk_download_crs()),
        lambda: len(oda_reader.bulk_download_crs(use_raw_cache=False)),
        lambda: len(bulk_download_parquet(CRS_URL, use_raw_cache=False)),
    ],
    ids=["scan", "reader", "reader-uncached", "by-url"],
)
def test_replaced_file_is_read_in_the_next_hour(host, read):
    assert read() == 1
    host.release = 2
    host.now += timedelta(minutes=59)
    assert read() == 1

    host.now += timedelta(minutes=1)

    assert read() == 2
    assert set(host.requests) == {
        f"{CRS_URL}?refresh=2026121812",
        f"{CRS_URL}?refresh=2026121813",
    }


@pytest.mark.unit
def test_refresh_reaches_oecds_file_within_the_hour(host):
    assert _scan() == 1
    host.release = 2
    host.now += timedelta(seconds=5)
    host.requests.clear()

    assert oda_reader.release("crs", refresh=True) == "etag-2"
    host.now += timedelta(seconds=5)
    assert _scan(refresh=True) == 2
    # The edge still holds the old file for the hour. The new copy stays.
    assert _scan() == 2

    assert host.requests == [
        f"{CRS_URL}?refresh=20261218120005",
        f"{CRS_URL}?refresh=20261218120010",
        f"{CRS_URL}?refresh=20261218120010",
        f"{CRS_URL}?refresh=2026121812",
    ]


@pytest.mark.unit
@pytest.mark.parametrize("refresh", [False, True])
@pytest.mark.parametrize("use_raw_cache", [False, True])
def test_download_asks_for_the_address_the_probe_did(host, refresh, use_raw_cache):
    """The hour, or the second, can change between the two."""
    host.seconds_per_request = 3600
    url, probe = download_tools._resolve_and_probe_bulk_file(
        download_tools.CRS_FLOW_URL, "CRS-Parquet", bypass_annotation_cache=refresh
    )

    download_tools._bulk_download_parquet(url, use_raw_cache=use_raw_cache, probe=probe)

    probed, downloaded = host.requests
    assert probed == downloaded
    stamp = "20261218120000" if refresh else "2026121812"
    assert probed == f"{CRS_URL}?refresh={stamp}"


@pytest.mark.unit
def test_records_errors_and_logs_name_the_plain_address(host, caplog):
    caplog.set_level(logging.DEBUG, logger="oda_reader")
    host.refuse_downloads = True
    with pytest.raises(BulkDownloadChallengeError) as refused:
        oda_reader.bulk_download_crs()
    host.refuse_downloads = False
    oda_reader.bulk_download_crs()
    host.unreachable = True
    assert _probe_bulk_file(CRS_URL).token is None
    with pytest.raises(requests.ConnectionError) as unreachable:
        _get_with_validated_redirects(
            download_tools._get_bulk_stream_session(),
            CRS_URL,
            {},
            timeout=(1, 1),
            stamp="2026121812",
        )

    assert all("?refresh=" in address for address in host.requests)
    assert refused.value.url == CRS_URL
    [record] = bulk_cache_manager().list_records()
    assert record["url"] == CRS_URL
    assert record["key"] == download_tools._bulk_cache_key(CRS_URL)
    assert "CRS.parquet (x)" in str(unreachable.value)
    assert CRS_URL in download_tools._WARNED_REVALIDATION_URLS
    for text in (caplog.text, str(unreachable.value)):
        assert "?refresh=" not in text


@pytest.mark.unit
@pytest.mark.parametrize("refresh", [False, True])
@pytest.mark.parametrize("pass_version", [False, True])
def test_challenge_links_to_the_file_its_token_names(
    host, tmp_path, refresh, pass_version
):
    """The edge still holds the old file at the plain address.

    Registered from the address the browser opened, the file is the one kept.
    """
    host.edge[CRS_URL] = 1
    host.release = 2
    host.refuse_downloads = True
    with pytest.raises(BulkDownloadChallengeError) as refused:
        _scan(refresh=refresh)
    error = refused.value
    assert f"Open {error.browser_url} in a browser" in str(error)
    assert f"url='{CRS_URL}', version='etag-2'" in str(error)

    host.refuse_downloads = False
    browser_file = tmp_path / "CRS.parquet"
    _stream_to_file(error.browser_url, {}, browser_file, stamp="")
    assert len(pd.read_parquet(browser_file)) == 2

    oda_reader.register_bulk_file(
        browser_file,
        dataset="crs",
        url=error.browser_url,
        version=error.version if pass_version else None,
    )
    [record] = bulk_cache_manager().list_records()
    assert (record["url"], record["version"]) == (CRS_URL, "etag-2")
    assert record["key"] == download_tools._bulk_cache_key(CRS_URL)
    host.requests.clear()
    assert _scan() == 2
    assert len(host.requests) == 1, "the probe alone"


@pytest.mark.unit
@pytest.mark.parametrize("use_raw_cache", [False, True])
@pytest.mark.parametrize(
    ("version", "link"),
    [(None, CRS_URL), ("etag-1", f"{CRS_URL}?refresh=2026121812")],
)
def test_challenge_links_past_the_edge_only_with_a_token(
    host, use_raw_cache, version, link
):
    """Without one, `register_bulk_file` reads the token of the plain address."""
    host.refuse_downloads = True

    with pytest.raises(BulkDownloadChallengeError) as refused:
        bulk_download_parquet(CRS_URL, version=version, use_raw_cache=use_raw_cache)

    assert f"Open {link} in a browser" in str(refused.value)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("url", "address"),
    [
        (f"{CRS_URL}?a=b", f"{CRS_URL}?a=b&refresh=2026121812"),
        (
            "https://webfs-dcd.oecd.org/CRS%202024.zip",
            "https://webfs-dcd.oecd.org/CRS%202024.zip?refresh=2026121812",
        ),
        ("https://webfs.oecd.org/climate/a.xlsx", None),
        ("https://mirror.example.org/oecd/crs/a.parquet", None),
    ],
    ids=["query", "encoded-path", "other-oecd-host", "mirror"],
)
def test_only_the_bulk_file_host_gets_the_parameter(host, tmp_path, url, address):
    _stream_to_file(url, {}, tmp_path / "file", validate=lambda _url: None)

    assert host.requests == [address or url]


@pytest.mark.unit
def test_redirect_target_is_stamped_once_and_validated(host, tmp_path):
    moved = "https://webfs-dcd.oecd.org/moved.parquet"
    stamp = "?refresh=2026121812"
    host.redirects = {
        CRS_URL + stamp: moved + stamp,  # a server may carry the query over
        moved + stamp: "https://evil.example.com/payload" + stamp,
    }

    with pytest.raises(ValueError, match="untrusted host"):
        _stream_to_file(CRS_URL, {}, tmp_path / "file")

    assert host.requests == [CRS_URL + stamp, moved + stamp]


@pytest.mark.unit
def test_registered_file_takes_the_token_of_the_address_a_browser_reads(host, tmp_path):
    """The edge gave the browser the old file, so the next read gets the new one."""
    host.edge[CRS_URL] = 1
    host.release = 2
    path = tmp_path / "CRS.parquet"
    _stream_to_file(CRS_URL, {}, path, stamp="")

    oda_reader.register_bulk_file(path, dataset="crs")

    assert oda_reader.release("crs", offline=True) == "etag-1"
    assert _scan() == 2
