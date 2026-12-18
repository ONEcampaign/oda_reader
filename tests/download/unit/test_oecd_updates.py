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
import requests_cache
from urllib3 import HTTPResponse

from oda_reader import _http_primitives
from oda_reader._cache.dataframe import DataFrameCache
from oda_reader.download import download_tools, version_discovery
from oda_reader.download.version_discovery import (
    discover_latest_version,
    find_newest_constraint,
    read_latest_listing,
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
    first 200 answer to a URL. It stores no other status. The OECD leaves out of
    an answer an id it does not have, such as the stamp of a ``latest`` request.

    Attributes:
        published: The versions with metadata, oldest first.
        loaded: The versions with data, oldest first.
        loaded_at: When that data was loaded.
        value: The one value a data query returns.
        constraint_error: The status of the constraint lookup, if it fails.
        bulk_file: The name of DAC1's bulk file, after its version.
        stamp_error: The status of every stamped request, if the OECD stops
            leaving out unknown ids.
        edge: The body the edge cache holds for each URL.
        edge_age: The ``Age`` of every answer, if set.
        now: The time the stamps are made from, a second later for each.
        requests: The URL of each request received, by the edge or the OECD.
        received: The number of those requests, which tests do not reset.
        slots: The number of rate limiter slots taken.
    """

    def __init__(self) -> None:
        super().__init__()
        self.published = ["1.7"]
        self.loaded = ["1.7"]
        # At another time of day than a load that a test makes now.
        self.loaded_at = datetime.now(UTC) - timedelta(days=30, hours=1)
        self.value = 1
        self.constraint_error: int | None = None
        self.bulk_file = ""
        self.stamp_error: int | None = None
        self.edge: dict[str, str] = {}
        self.edge_age: int | None = None
        self.now = datetime(2026, 12, 18, 12, tzinfo=UTC)
        self.requests: list[str] = []
        self.received = 0
        self.slots = 0

    def take_slot(self) -> None:
        self.slots += 1

    def tick(self) -> datetime:
        self.now += timedelta(seconds=1)
        return self.now

    def hold_at_edge(self, url: str) -> None:
        """Put the current answer to *url* in the edge cache."""
        _status, self.edge[url] = self._answer(url)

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
            headers={"Vary": "Accept-Encoding"}
            | ({} if self.edge_age is None else {"Age": str(self.edge_age)}),
            status=status,
            preload_content=False,
        )
        return requests.adapters.HTTPAdapter().build_response(request, raw)

    def close(self) -> None:
        pass

    def _answer(self, url: str) -> tuple[int, str]:
        if self.stamp_error and "+T" in url:
            return self.stamp_error, "No Results Found"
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
            text = (_FIXTURES_DIR / name).read_text()
            return 200, text.replace(
                f'{attributes}"{its_version}"', f'{attributes}"{version}"'
            ).replace(
                f"{FILES}Table1_Data.zip", f"{FILES}{version}{self.bulk_file}.zip"
            )
        return 200, (
            '<root xmlns:common="c"><common:Annotation><common:AnnotationText '
            f'xml:lang="en">{BULK_LABEL}|{FILES}{version}.zip'
            "</common:AnnotationText></common:Annotation></root>"
        )

    def _answer_constraint(self, dataflow_id: str, version: str) -> tuple[int, str]:
        if self.constraint_error:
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
    monkeypatch.setattr(_http_primitives, "_utc_now", adapter.tick)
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


def _read(
    dataflow_version: str | None = None,
    *,
    dataflow_id: str = DAC1,
    end: int | str | None = None,
) -> int:
    """The one value of a query."""
    df = download_tools.download(
        version="crs" if dataflow_id == CRS else "dac1",
        dataflow_id=dataflow_id,
        dataflow_version=dataflow_version,
        end_year=end,
        pre_process=False,
        dotstat_codes=False,
    )
    return df["OBS_VALUE"].item()


def _a_day_later(oecd: FakeOecd) -> None:
    """Age the lookups of the version with data by a day, in both caches."""
    oecd.now += timedelta(days=1)
    version_discovery._structure_cache.clear()
    cache = _http_primitives._get_http_session().cache
    for key, response in list(cache.responses.items()):
        if "contentconstraint" in response.url:
            response.created_at -= timedelta(days=1)
            response.expires = datetime.now(UTC)
            cache.responses[key] = response


@pytest.mark.unit
@pytest.mark.parametrize("pinned", [None, "1.7"])
@pytest.mark.parametrize(
    ("dataflow_id", "end"), [(DAC1, None), (CRS, None), (CRS, 2023)]
)
def test_data_replaced_under_the_same_version_is_read(oecd, pinned, dataflow_id, end):
    """Data the OECD replaces under one version is read again after a day.

    The edge cache in front of CRS still holds the old answer.
    """

    def read() -> int:
        return _read(dataflow_version=pinned, dataflow_id=dataflow_id, end=end)

    assert read() == 1

    oecd.value, oecd.loaded_at = 2, datetime.now(UTC)
    assert read() == 1, "the load is looked up once a day"

    _a_day_later(oecd)
    assert read() == 2


@pytest.mark.unit
@pytest.mark.parametrize("http_cache", [True, False])
@pytest.mark.parametrize(
    ("dataflow_id", "end", "advice"),
    [
        (DAC1, None, "Try again in two hours."),
        (CRS, "2023-06-30", "Try again later, or end the query with a year"),
        (CRS, 2023, "Try again later."),
        (CRS, None, "Try again later."),
    ],
)
def test_old_copy_of_the_data_is_returned_but_not_stored(
    oecd, monkeypatch, caplog, http_cache, dataflow_id, end, advice
):
    if not http_cache:
        _disable_http_cache(oecd, monkeypatch)
    oecd.loaded_at = datetime.now(UTC) - timedelta(hours=1)
    oecd.edge_age = 7000

    assert _read(dataflow_id=dataflow_id, end=end) == 1
    assert "answer this query with data from before then" in caplog.text
    assert advice in caplog.text
    assert not list(download_tools.dataframe_cache().cache_dir.glob("*.parquet"))
    stored = _http_primitives._get_http_session().cache.responses.values()
    assert not any("/data/" in response.url for response in stored)

    caplog.clear()
    oecd.value, oecd.edge_age = 2, None
    oecd.edge.clear()
    assert _read(dataflow_id=dataflow_id, end=end) == 2
    assert "data from before then" not in caplog.text


@pytest.mark.unit
def test_cached_data_the_edge_held_since_before_the_load_is_read_again(oecd):
    """It was received after the load, so the time it was stored hides its age."""
    oecd.edge_age = 7000
    assert _read() == 1

    oecd.value, oecd.loaded_at = 2, datetime.now(UTC) - timedelta(hours=1)
    oecd.edge_age = None
    _a_day_later(oecd)

    assert _read() == 2


@pytest.mark.unit
def test_old_copy_does_not_replace_newer_data_that_expired(oecd, caplog):
    oecd.value, oecd.loaded_at = 2, datetime.now(UTC) - timedelta(hours=1)
    _read()
    download_tools.dataframe_cache().clear()
    cache = _http_primitives._get_http_session().cache
    for key, response in list(cache.responses.items()):
        if "/data/" in response.url:
            response.expires = datetime.now(UTC)
            cache.responses[key] = response
    oecd.value, oecd.edge_age = 1, 7000

    assert _read() == 2
    assert oecd.data_requests == 2
    assert "data from before then" not in caplog.text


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
        _a_day_later(oecd)

    oecd.constraint_error = 500
    oecd.requests.clear()
    assert _read() == 1
    assert oecd.constraints_asked == ["latest"], "a failure is not asked again at once"
    assert not any("/dataflow/" in url for url in oecd.requests), "nor is its structure"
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
@pytest.mark.parametrize("age", [None, 3000])
def test_data_that_has_not_changed_is_read_from_the_cache(oecd, caplog, age):
    """An answer without ``Age`` was made when it was received."""
    oecd.loaded_at = datetime.now(UTC) - timedelta(hours=1)
    oecd.edge_age = age
    _read()
    _a_day_later(oecd)
    _read()
    download_tools.dataframe_cache().clear()
    _read()

    assert oecd.data_requests == 1
    assert "data from before then" not in caplog.text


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
    _a_day_later(oecd)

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
    # The structure of 1.7, then the newest listing, whose text names the file.
    assert sum("/dataflow/" in request for request in oecd.requests) == 2


_CRS_REST = "https://sdmx.oecd.org/dcd-public/rest/"
CRS_CONSTRAINT = f"{_CRS_REST}contentconstraint/OECD.DCD.FSD/CR_A_{CRS}/latest"
CRS_LISTING = f"{_CRS_REST}dataflow/OECD.DCD.FSD/{CRS}/latest?references=datastructure"


def _constraint_version() -> str:
    lookup = find_newest_constraint(CRS)
    assert lookup.confirmed
    return lookup.constraint["version"]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("url", "lookup"),
    [
        (CRS_CONSTRAINT, _constraint_version),
        (CRS_LISTING, lambda: discover_latest_version(CRS)),
    ],
)
def test_release_behind_an_old_edge_copy_is_found_with_one_request(oecd, url, lookup):
    oecd.hold_at_edge(url)
    oecd.published = oecd.loaded = ["1.7", "1.8"]

    assert lookup() == "1.8"
    assert len(oecd.requests) == 1


@pytest.mark.unit
def test_refresh_gets_past_the_copy_users_share_for_an_hour(oecd):
    """The stamp of a refresh is its own, that of other lookups the hour's."""
    assert _constraint_version() == "1.7"
    oecd.published = oecd.loaded = ["1.7", "1.8"]

    _http_primitives._get_http_session().cache.clear()
    assert _constraint_version() == "1.7"
    assert resolve_dataflow(CRS, refresh=True).version == "1.8"

    oecd.published = oecd.loaded = ["1.7", "1.8", "1.9"]
    assert resolve_dataflow(CRS, refresh=True).version == "1.9"


@pytest.mark.unit
def test_lookup_is_repeated_once_a_day_across_processes(oecd, caplog):
    """Within the day a new process needs no answer, though the stamp changes."""
    resolve_dataflow(CRS)
    discover_latest_version(CRS)
    oecd.published = oecd.loaded = ["1.7", "1.8"]
    version_discovery._structure_cache.clear()
    oecd.now += timedelta(hours=1)
    oecd.requests.clear()

    assert resolve_dataflow(CRS).version == "1.7"
    assert discover_latest_version(CRS) == "1.7"
    assert oecd.requests == []
    assert "Could not confirm" not in caplog.text

    _a_day_later(oecd)
    assert resolve_dataflow(CRS).version == "1.8"


@pytest.mark.unit
@pytest.mark.parametrize(("age", "requests_sent"), [(0, 0), (30 * 86400, 1)])
def test_entry_stored_under_the_plain_address(oecd, monkeypatch, age, requests_sent):
    """Versions up to 1.18.1 stored such entries, some of them old edge copies."""
    cache = _http_primitives._get_http_session().cache
    earlier = requests_cache.CachedSession(backend=cache, expire_after=86400)
    earlier.mount("https://", oecd)
    oecd.edge_age = age
    _http_primitives.API_RATE_LIMITER.wait()
    # Both sessions share the cache, whose settings hold the key function.
    with monkeypatch.context() as patch:
        patch.setattr(cache._settings, "key_fn", None)
        earlier.get(
            CRS_CONSTRAINT, headers={"Accept": version_discovery._CONSTRAINT_ACCEPT}
        )
    oecd.requests.clear()
    oecd.edge_age = None

    assert find_newest_constraint(CRS).confirmed
    assert len(oecd.requests) == requests_sent


@pytest.mark.unit
@pytest.mark.parametrize("http_cache", [True, False])
@pytest.mark.parametrize("status", [400, 404])
def test_refused_stamp_falls_back_to_the_plain_address(
    oecd, monkeypatch, caplog, status, http_cache
):
    if not http_cache:
        _disable_http_cache(oecd, monkeypatch)
    oecd.stamp_error = status

    lookup = find_newest_constraint(CRS)
    assert lookup.constraint["version"] == "1.7"
    assert not lookup.confirmed
    assert [("+T" in url) for url in oecd.requests] == [True, False]

    assert resolve_dataflow(CRS).version == "1.7"
    assert discover_latest_version(CRS) == "1.7"
    assert caplog.text.count(f"answered HTTP {status} to the address") == 2
    assert "+T" not in caplog.text


@pytest.mark.unit
def test_old_plain_answer_does_not_replace_the_one_cached(oecd):
    """A later process still knows 1.8, which the edge's old copy lacks."""
    for url in (CRS_CONSTRAINT, CRS_LISTING):
        oecd.hold_at_edge(url)
    oecd.published = oecd.loaded = ["1.7", "1.8"]
    resolve_dataflow(CRS)
    discover_latest_version(CRS)
    oecd.stamp_error = 404

    for _process in range(2):
        _a_day_later(oecd)
        assert resolve_dataflow(CRS).version == "1.8"
        assert discover_latest_version(CRS, refresh=True) == "1.8"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("refresh", "age", "confirmed"),
    [(False, 7200, True), (False, 7201, False), (True, 60, True), (True, 7000, False)],
)
def test_old_answer_to_a_stamped_address_is_unconfirmed(oecd, refresh, age, confirmed):
    """The address of a refresh is used once, that of other lookups for an hour."""
    oecd.edge_age = age

    lookup = find_newest_constraint(CRS, force_refresh=refresh)

    assert lookup.confirmed is confirmed
    assert lookup.constraint["version"] == "1.7"
    assert len(oecd.requests) == 1

    assert find_newest_constraint(CRS).confirmed is (confirmed or refresh)
    assert len(oecd.requests) == (1 if confirmed else 2), "a confirmed one is cached"


@pytest.mark.unit
@pytest.mark.parametrize("known_to", ["process", "http cache"])
@pytest.mark.parametrize(
    ("held", "answered"),
    [(("new", 0), ("old", 3 * 86400)), (("old", 3000), ("new", 1000))],
    ids=["held-is-newer", "answer-is-newer"],
)
def test_unconfirmed_listing_of_the_same_version_is_ranked_by_age(
    oecd, monkeypatch, known_to, held, answered
):
    """The OECD can list another bulk file without a new version."""
    if known_to == "process":
        _disable_http_cache(oecd, monkeypatch)
    oecd.bulk_file, oecd.edge_age = held
    read_latest_listing(DAC1)
    if known_to == "http cache":
        version_discovery._structure_cache.clear()

    oecd.stamp_error = 404
    oecd.bulk_file, oecd.edge_age = answered

    listing = read_latest_listing(DAC1, refresh=True)
    assert f"{listing.version}new.zip" in listing.text


@pytest.mark.unit
@pytest.mark.parametrize("http_cache", [True, False])
@pytest.mark.parametrize("status", [429, 504])
def test_refused_lookup_keeps_the_last_version_for_five_minutes(
    oecd, mocker, monkeypatch, caplog, status, http_cache
):
    """With or without an HTTP cache, one request is sent."""
    clock = mocker.patch.object(version_discovery, "monotonic", return_value=0.0)
    if not http_cache:
        _disable_http_cache(oecd, monkeypatch)
    resolve_dataflow(CRS)

    oecd.published = oecd.loaded = ["1.7", "1.8"]
    oecd.constraint_error = status
    oecd.requests.clear()
    assert resolve_dataflow(CRS, refresh=True).version == "1.7"
    assert len(oecd.requests) == 1
    assert f"HTTP {status}" in caplog.text

    oecd.constraint_error = None
    clock.return_value = 299.0
    assert resolve_dataflow(CRS).version == "1.7"
    clock.return_value = 301.0
    assert resolve_dataflow(CRS).version == "1.8"


@pytest.mark.unit
@pytest.mark.parametrize("known_to", ["process", "http cache"])
def test_refused_listing_keeps_the_last_one_for_five_minutes(
    oecd, mocker, monkeypatch, caplog, known_to
):
    """The listing comes with its text, which names the bulk files."""
    clock = mocker.patch.object(version_discovery, "monotonic", return_value=0.0)
    if known_to == "process":
        _disable_http_cache(oecd, monkeypatch)
    known = read_latest_listing(CRS)
    assert CRS in known.text
    if known_to == "http cache":
        version_discovery._structure_cache.clear()
    oecd.requests.clear()
    oecd.stamp_error = 429

    assert read_latest_listing(CRS, refresh=True) == known
    assert len(oecd.requests) == 1
    assert "HTTP 429" in caplog.text

    oecd.stamp_error, oecd.published = None, ["1.7", "1.8"]
    clock.return_value = 301.0
    assert read_latest_listing(CRS).version == "1.8"


@pytest.mark.unit
def test_transport_error_names_the_plain_address(oecd, monkeypatch):
    def time_out(request, **_kwargs):
        oecd.received += 1
        raise requests.ConnectTimeout(f"timed out: {request.url}")

    monkeypatch.setattr(oecd, "send", time_out)

    assert CRS_CONSTRAINT in find_newest_constraint(CRS).problem


@pytest.mark.unit
def test_failed_lookup_keeps_the_version_this_process_holds(
    oecd, mocker, monkeypatch, caplog
):
    """Without an HTTP cache, only the process knows that 1.8 has data.

    The newest version published is 1.9, which has no data.
    """
    clock = mocker.patch.object(version_discovery, "monotonic", return_value=0.0)
    _disable_http_cache(oecd, monkeypatch)
    oecd.published, oecd.loaded = ["1.7", "1.8", "1.9"], ["1.7", "1.8"]
    held = resolve_dataflow(DAC1)
    assert held.version == "1.8"

    clock.return_value = 3600.0
    oecd.constraint_error = 404
    assert resolve_dataflow(DAC1) == held
    assert "version 1.8, the last one known to have data" in caplog.text

    oecd.constraint_error, oecd.loaded = None, ["1.7", "1.8", "1.9"]
    clock.return_value = 3901.0
    assert resolve_dataflow(DAC1).version == "1.9"


@pytest.mark.unit
def test_cached_answer_for_other_headers_or_expired_is_requested(oecd):
    """Each request takes a slot, as the `oecd` fixture checks."""
    url = "https://sdmx.oecd.org/public/rest/data/x"
    gzip, plain = {"Accept-Encoding": "gzip"}, {"Accept-Encoding": "identity"}
    get = _http_primitives.get_answer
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
