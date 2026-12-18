"""Reads made before and after the OECD publishes a version or loads its data.

The OECD is a fake behind the HTTP session, so the version lookup, both caches
and the query run as they do online.
"""

import io
import json
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import requests
from urllib3 import HTTPResponse

from oda_reader import _http_primitives
from oda_reader._cache.dataframe import DataFrameCache
from oda_reader.download import download_tools, version_discovery
from oda_reader.download.version_discovery import (
    find_newest_constraint,
    resolve_dataflow,
)

DAC1 = "DSD_DAC1@DF_DAC1"
CRS = "DSD_CRS@DF_CRS"
BULK_LABEL = "DAC1 full dataset (dotStat format)"
FILES = "https://webfs-dcd.oecd.org/files/dotStat/DSD_DAC1/"

_FIXTURES_DIR = Path(__file__).parents[2] / "fixtures" / "dataflow"


class FakeOecd(requests.adapters.BaseAdapter):
    """The OECD's answers for DAC1 and CRS, which share the state below.

    CRS is on the ``dcd-public`` host, behind an edge cache that repeats its
    first 200 answer to a URL. It stores no other status.

    Attributes:
        published: The versions with metadata, oldest first.
        loaded: The versions with data, oldest first.
        loaded_at: When that data was loaded.
        value: The one value a data query returns.
        constraint_error: The status of the constraint lookup, if it fails.
        constraint_error_at: The version whose lookup fails, or ``None`` for all.
        edge: The body the edge cache holds for each URL.
        requests: The URL of each request received, by the edge or the OECD.
        received: The number of those requests, which tests do not reset.
        slots: The number of rate limiter slots taken.
    """

    def __init__(self) -> None:
        super().__init__()
        self.published = ["1.7"]
        self.loaded = ["1.7"]
        self.loaded_at = datetime.now(UTC) - timedelta(days=30)
        self.value = 1
        self.constraint_error: int | None = None
        self.constraint_error_at: str | None = None
        self.edge: dict[str, str] = {}
        self.requests: list[str] = []
        self.received = 0
        self.slots = 0

    def take_slot(self) -> None:
        self.slots += 1

    @property
    def data_requests(self) -> int:
        return sum("/data/" in url for url in self.requests)

    @property
    def constraints_asked(self) -> list[str]:
        """The version each content constraint request asked for."""
        return [
            url.rpartition("/")[2]
            for url in self.requests
            if "contentconstraint" in url
        ]

    def send(self, request, **_kwargs):
        self.requests.append(request.url)
        self.received += 1
        behind_edge = "/dcd-public/" in request.url
        if behind_edge and request.url in self.edge:
            status, body = 200, self.edge[request.url]
        else:
            status, body = self._answer(request.url)
            if behind_edge and status == 200:
                self.edge[request.url] = body
        raw = HTTPResponse(
            body=io.BytesIO(body.encode()),
            headers={"Vary": "Accept-Encoding"},
            status=status,
            preload_content=False,
        )
        return requests.adapters.HTTPAdapter().build_response(request, raw)

    def close(self) -> None:
        pass

    def _answer(self, url: str) -> tuple[int, str]:
        if "/data/" in url:
            return 200, f"DONOR,OBS_VALUE\nUSA,{self.value}\n"
        dataflow_id = CRS if CRS in url else DAC1
        version = url.rpartition("/")[2].partition("?")[0]
        if "/contentconstraint/" in url:
            return self._answer_constraint(dataflow_id, version)
        version = self.published[-1] if version == "latest" else version
        if version not in self.published:
            return 404, "Could not find Dataflow"
        if url.endswith("references=datastructure"):
            name, its_version = (
                ("structure_crs_latest.xml", "1.7")
                if dataflow_id == CRS
                else ("structure_dac1_latest.xml", "1.8")
            )
            attributes = f'id="{dataflow_id}" agencyID="OECD.DCD.FSD" version='
            return 200, (_FIXTURES_DIR / name).read_text().replace(
                f'{attributes}"{its_version}"', f'{attributes}"{version}"'
            )
        return 200, (
            '<root xmlns:common="c"><common:Annotation><common:AnnotationText '
            f'xml:lang="en">{BULK_LABEL}|{FILES}{version}.zip'
            "</common:AnnotationText></common:Annotation></root>"
        )

    def _answer_constraint(self, dataflow_id: str, version: str) -> tuple[int, str]:
        if self.constraint_error and self.constraint_error_at in (None, version):
            return self.constraint_error, "No Results Found"
        version = self.loaded[-1] if version == "latest" else version
        if version not in self.loaded:
            return 404, "No Results Found"
        constraint = (_FIXTURES_DIR / "constraint_dac1.json").read_text()
        payload = json.loads(
            constraint.replace("(1.8)", f"({version})").replace(DAC1, dataflow_id)
        )
        payload["data"]["contentConstraints"][0] |= {
            "version": version,
            "validFrom": self.loaded_at.isoformat(),
        }
        return 200, json.dumps(payload)


@pytest.fixture()
def oecd(temp_cache_dir, monkeypatch):
    monkeypatch.setattr(version_discovery, "_structure_cache", {})
    monkeypatch.setattr(version_discovery, "_bypass_http_cache_until_resolved", False)
    monkeypatch.setattr(_http_primitives, "_CACHE_ENABLED", True)
    adapter = FakeOecd()
    monkeypatch.setattr(_http_primitives.API_RATE_LIMITER, "wait", adapter.take_slot)
    _http_primitives._get_http_session().mount("https://", adapter)
    cache = DataFrameCache(temp_cache_dir / "dataframes")
    monkeypatch.setattr(download_tools, "dataframe_cache", lambda: cache)
    yield adapter
    assert adapter.slots == adapter.received, "a request takes a slot, a hit none"


def _disable_http_cache(oecd: FakeOecd, monkeypatch: pytest.MonkeyPatch) -> None:
    session = requests.Session()
    session.mount("https://", oecd)
    monkeypatch.setattr(requests, "get", session.get)
    monkeypatch.setattr(_http_primitives, "_CACHE_ENABLED", False)


def _read(dataflow_version: str | None = None) -> int:
    """The one value of a DAC1 query."""
    df = download_tools.download(
        version="dac1",
        dataflow_id=DAC1,
        dataflow_version=dataflow_version,
        pre_process=False,
        dotstat_codes=False,
    )
    return df["OBS_VALUE"].item()


def _a_day_later() -> None:
    """Age the lookups of the version with data by a day, in both caches."""
    version_discovery._structure_cache.clear()
    cache = _http_primitives._get_http_session().cache
    for key, response in list(cache.responses.items()):
        if "contentconstraint" in response.url:
            response.created_at -= timedelta(days=1)
            response.expires = datetime.now(UTC)
            cache.responses[key] = response


@pytest.mark.unit
@pytest.mark.parametrize("pinned", [None, "1.7"])
def test_data_replaced_under_the_same_version_is_read(oecd, pinned):
    """Data the OECD replaces under one version is read again after a day."""
    assert _read(dataflow_version=pinned) == 1

    oecd.value, oecd.loaded_at = 2, datetime.now(UTC)
    assert _read(dataflow_version=pinned) == 1, "the load is looked up once a day"

    _a_day_later()
    assert _read(dataflow_version=pinned) == 2


@pytest.mark.unit
@pytest.mark.parametrize("cleared", [False, True])
def test_failed_lookup_keeps_the_last_answer_for_five_minutes(
    oecd, mocker, caplog, cleared
):
    """The last known version stands for five minutes, not a day."""
    clock = mocker.patch.object(version_discovery, "monotonic", return_value=0.0)
    _read()
    oecd.published = ["1.7", "1.8"]
    oecd.value, oecd.loaded_at = 2, datetime.now(UTC)
    if cleared:
        version_discovery.clear_version_cache()
    else:
        _a_day_later()

    oecd.constraint_error = 500
    oecd.requests.clear()
    assert _read() == 1
    assert oecd.constraints_asked == ["latest"], "a failure is not asked again at once"
    assert "version 1.7, the last one known to have data" in caplog.text

    oecd.constraint_error = None
    clock.return_value = 301.0
    assert _read() == 2


@pytest.mark.unit
def test_missing_constraint_is_not_cached(oecd):
    oecd.constraint_error = 404
    resolve_dataflow(DAC1)
    version_discovery._structure_cache.clear()
    oecd.constraint_error = None

    assert resolve_dataflow(DAC1).data_loaded is not None


@pytest.mark.unit
def test_data_that_has_not_changed_is_read_from_the_cache(oecd):
    _read()
    _a_day_later()
    _read()

    assert oecd.data_requests == 1


@pytest.mark.unit
def test_dataframe_older_than_seven_days_is_read_again_and_deleted(oecd):
    """A version the OECD does not date, such as a superseded one, ages out."""
    cache = download_tools.dataframe_cache()
    oecd.published, oecd.loaded = ["1.7", "1.8"], ["1.7", "1.8"]
    _read(dataflow_version="1.7")
    (entry,) = cache.cache_dir.glob("*.parquet")
    other = entry.with_name("other.parquet")
    other.write_bytes(entry.read_bytes())
    week_ago = time.time() - 604801
    for path in (entry, other):
        os.utime(path, (week_ago, week_ago))
    _http_primitives._get_http_session().cache.clear()
    oecd.value = 2

    assert _read(dataflow_version="1.7") == 2
    assert list(cache.cache_dir.glob("*.parquet")) == [entry]


@pytest.mark.unit
def test_version_asked_for_before_it_was_published(oecd):
    """The 404 the HTTP cache holds does not outlast the publication."""
    with pytest.raises(ConnectionError, match=r"no version 1\.8"):
        resolve_dataflow(DAC1, "1.8")

    oecd.published, oecd.loaded = ["1.7", "1.8"], ["1.7", "1.8"]
    _a_day_later()

    assert resolve_dataflow(DAC1).version == "1.8"


@pytest.mark.unit
def test_published_version_without_data_lists_the_bulk_files(oecd):
    """A query reads the version with data, a bulk file the version published."""
    oecd.published = ["1.7", "1.8"]

    assert resolve_dataflow(DAC1).version == "1.7"
    url, _release = download_tools._resolve_bulk_file(
        download_tools.DAC1_FLOW_URL, BULK_LABEL
    )
    assert url == f"{FILES}1.8.zip"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("published", "loaded"),
    [
        pytest.param(["1.7", "1.8"], ["1.7", "1.8"], id="next-minor"),
        pytest.param(["1.7", "1.8", "1.9"], ["1.7", "1.9"], id="one-skipped"),
        pytest.param(["1.7", "2.0"], ["1.7", "2.0"], id="next-major"),
        pytest.param(
            ["1.7", "1.8", "1.9", "1.10"], ["1.7", "1.8", "1.9", "1.10"], id="1.10"
        ),
        pytest.param(["1.7", "1.8", "1.9"], ["1.7", "1.8"], id="last-without-data"),
    ],
)
def test_version_loaded_behind_the_edge_cache_is_found(oecd, published, loaded):
    """The edge still answers `latest` with the version it first served."""
    assert resolve_dataflow(CRS).version == "1.7"
    oecd.published, oecd.loaded = published, loaded

    assert resolve_dataflow(CRS, refresh=True).version == loaded[-1]
    assert "(1.7)" in oecd.edge[next(u for u in oecd.edge if "CR_A_" in u)]


@pytest.mark.unit
def test_search_is_repeated_once_a_day_across_processes(oecd, caplog):
    """Within the day a new process needs no answer from the OECD."""
    resolve_dataflow(CRS)
    oecd.published = oecd.loaded = ["1.7", "1.8"]
    version_discovery._structure_cache.clear()
    oecd.requests.clear()
    oecd.constraint_error = 500

    assert resolve_dataflow(CRS).version == "1.7"
    assert oecd.requests == []
    assert "Could not read" not in caplog.text

    _a_day_later()
    oecd.constraint_error = None
    assert resolve_dataflow(CRS).version == "1.8"


@pytest.mark.unit
@pytest.mark.parametrize("http_cache", [True, False])
@pytest.mark.parametrize("status", [429, 504])
def test_search_cut_short_is_repeated_after_five_minutes(
    oecd, mocker, monkeypatch, caplog, status, http_cache
):
    """The newest version found stands, unconfirmed, with or without a cache."""
    clock = mocker.patch.object(version_discovery, "monotonic", return_value=0.0)
    if not http_cache:
        _disable_http_cache(oecd, monkeypatch)
    resolve_dataflow(CRS)

    oecd.published = oecd.loaded = ["1.7", "1.8", "1.9"]
    oecd.constraint_error, oecd.constraint_error_at = status, "1.9"
    assert resolve_dataflow(CRS, refresh=True).version == "1.8"
    assert f"HTTP {status}" in caplog.text

    oecd.constraint_error = None
    clock.return_value = 299.0
    assert resolve_dataflow(CRS).version == "1.8"
    clock.return_value = 301.0
    assert resolve_dataflow(CRS).version == "1.9"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("dataflow_id", "error", "error_at"), [(CRS, 429, "1.8"), (DAC1, 404, "latest")]
)
def test_failed_lookup_keeps_the_version_this_process_holds(
    oecd, mocker, monkeypatch, caplog, dataflow_id, error, error_at
):
    """Without an HTTP cache, only the process knows that 1.8 has data.

    For CRS the edge still says 1.7. For DAC1 the newest version published is
    1.9, which has no data.
    """
    clock = mocker.patch.object(version_discovery, "monotonic", return_value=0.0)
    _disable_http_cache(oecd, monkeypatch)
    resolve_dataflow(CRS)
    oecd.published, oecd.loaded = ["1.7", "1.8", "1.9"], ["1.7", "1.8"]
    held = resolve_dataflow(dataflow_id, refresh=True)
    assert held.version == "1.8"

    clock.return_value = 86400.0
    oecd.constraint_error, oecd.constraint_error_at = error, error_at
    oecd.edge = {u: body for u, body in oecd.edge.items() if u.endswith("/latest")}
    assert resolve_dataflow(dataflow_id) == held
    assert "version 1.8, the last one known to have data" in caplog.text

    oecd.constraint_error, oecd.loaded = None, ["1.7", "1.8", "1.9"]
    clock.return_value = 86701.0
    assert resolve_dataflow(dataflow_id).version == "1.9"


@pytest.mark.unit
@pytest.mark.parametrize("expired", [True, False])
def test_forced_lookup_does_not_trust_cached_404s(oecd, expired):
    """A step that fails leaves the search unconfirmed, whatever the cache says."""
    resolve_dataflow(CRS)
    if expired:
        _a_day_later()
    oecd.constraint_error, oecd.constraint_error_at = 500, "1.8"

    lookup = find_newest_constraint(CRS, force_refresh=True)

    assert not lookup.confirmed
    assert lookup.constraint["version"] == "1.7"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("version", "steps"),
    [("2", ["2.1", "2.2", "3.0"]), ("1.8.1", ["1.9", "1.10", "2.0"])],
)
def test_version_without_exactly_two_parts_is_searched_from(oecd, version, steps):
    oecd.loaded = [version]

    assert find_newest_constraint(CRS).confirmed
    assert oecd.constraints_asked == ["latest", *steps]


@pytest.mark.unit
def test_cached_answer_for_other_headers_or_expired_is_requested(oecd):
    """Each request takes a slot, as the `oecd` fixture checks."""
    url = "https://sdmx.oecd.org/public/rest/data/x"
    gzip, plain = {"Accept-Encoding": "gzip"}, {"Accept-Encoding": "identity"}
    get = _http_primitives.get_response_text
    get(url, gzip)
    assert get(url, plain, only_if_cached=True)[0] == 504
    assert len(oecd.requests) == 1

    get(url, plain)
    assert len(oecd.requests) == 2
    cache = _http_primitives._get_http_session().cache
    for key, response in list(cache.responses.items()):
        response.expires = datetime.now(UTC)
        cache.responses[key] = response
    get(url, gzip)
    assert len(oecd.requests) == 3


@pytest.mark.unit
@pytest.mark.parametrize("edge_holds_latest", [True, False])
def test_outage_keeps_the_newest_version_known(oecd, caplog, edge_holds_latest):
    """1.9 was found by the search alone. `latest` says 1.7, or nothing."""
    resolve_dataflow(CRS)
    oecd.published = oecd.loaded = ["1.7", "1.9"]
    assert resolve_dataflow(CRS, refresh=True).version == "1.9"

    _a_day_later()
    oecd.constraint_error = 500
    oecd.edge = {
        url: body
        for url, body in oecd.edge.items()
        if edge_holds_latest and url.endswith("/latest")
    }

    assert resolve_dataflow(CRS).version == "1.9"
    assert "version 1.9, the last one known to have data" in caplog.text


@pytest.mark.unit
@pytest.mark.parametrize(
    ("dataflow_id", "pinned", "asked"),
    [
        (DAC1, None, ["latest"]),
        (CRS, None, ["latest", "1.8", "1.9", "1.10", "2.0"]),
        (CRS, "1.8", ["latest", "1.8"]),
        (CRS, "1.7", ["latest"]),
    ],
)
def test_constraints_a_lookup_asks_for(oecd, dataflow_id, pinned, asked):
    """An explicit version asks for its own date alone."""
    resolve_dataflow(dataflow_id)
    oecd.published = oecd.loaded = ["1.7", "1.8"]
    oecd.requests.clear()

    assert resolve_dataflow(dataflow_id, pinned, refresh=True).data_loaded
    assert oecd.constraints_asked == asked
