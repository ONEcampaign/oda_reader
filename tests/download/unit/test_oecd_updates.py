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
from oda_reader.download.version_discovery import resolve_dataflow

DAC1 = "DSD_DAC1@DF_DAC1"
BULK_LABEL = "DAC1 full dataset (dotStat format)"
FILES = "https://webfs-dcd.oecd.org/files/dotStat/DSD_DAC1/"

_FIXTURES_DIR = Path(__file__).parents[2] / "fixtures" / "dataflow"


class FakeOecd(requests.adapters.BaseAdapter):
    """The OECD's answers for DAC1.

    Attributes:
        published: The versions with metadata, oldest first.
        loaded: The version with data.
        loaded_at: When that data was loaded.
        value: The one value a data query returns.
        constraint_error: The status of the constraint lookup, if it fails.
        requests: The URL of each request received.
    """

    def __init__(self) -> None:
        super().__init__()
        self.published = ["1.7"]
        self.loaded = "1.7"
        self.loaded_at = datetime.now(UTC) - timedelta(days=30)
        self.value = 1
        self.constraint_error: int | None = None
        self.requests: list[str] = []

    @property
    def data_requests(self) -> int:
        return sum("/data/" in url for url in self.requests)

    def send(self, request, **_kwargs):
        self.requests.append(request.url)
        status, body = self._answer(request.url)
        raw = HTTPResponse(
            body=io.BytesIO(body.encode()), status=status, preload_content=False
        )
        return requests.adapters.HTTPAdapter().build_response(request, raw)

    def close(self) -> None:
        pass

    def _answer(self, url: str) -> tuple[int, str]:
        if "/data/" in url:
            return 200, f"DONOR,OBS_VALUE\nUSA,{self.value}\n"
        if "/contentconstraint/" in url and self.constraint_error:
            return self.constraint_error, "No Results Found"
        if "/contentconstraint/" in url:
            constraint = (_FIXTURES_DIR / "constraint_dac1.json").read_text()
            payload = json.loads(constraint.replace("(1.8)", f"({self.loaded})"))
            payload["data"]["contentConstraints"][0]["validFrom"] = (
                self.loaded_at.isoformat()
            )
            return 200, json.dumps(payload)
        version = url.rpartition("/")[2].partition("?")[0]
        version = self.published[-1] if version == "latest" else version
        if version not in self.published:
            return 404, "Could not find Dataflow"
        if url.endswith("references=datastructure"):
            structure = (_FIXTURES_DIR / "structure_dac1_latest.xml").read_text()
            return 200, structure.replace(
                f'id="{DAC1}" agencyID="OECD.DCD.FSD" version="1.8"',
                f'id="{DAC1}" agencyID="OECD.DCD.FSD" version="{version}"',
            )
        return 200, (
            '<root xmlns:common="c"><common:Annotation><common:AnnotationText '
            f'xml:lang="en">{BULK_LABEL}|{FILES}{version}.zip'
            "</common:AnnotationText></common:Annotation></root>"
        )


@pytest.fixture()
def oecd(temp_cache_dir, monkeypatch):
    monkeypatch.setattr(version_discovery, "_structure_cache", {})
    monkeypatch.setattr(version_discovery, "_bypass_http_cache_until_resolved", False)
    monkeypatch.setattr(_http_primitives, "_CACHE_ENABLED", True)
    monkeypatch.setattr(_http_primitives.API_RATE_LIMITER, "wait", lambda: None)
    adapter = FakeOecd()
    _http_primitives._get_http_session().mount("https://", adapter)
    cache = DataFrameCache(temp_cache_dir / "dataframes")
    monkeypatch.setattr(download_tools, "dataframe_cache", lambda: cache)
    return adapter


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
    """Neither the DataFrame nor the HTTP cache answers with the data replaced."""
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
    """It must not pass for the OECD's current answer, and stand for a day."""
    clock = mocker.patch.object(version_discovery, "monotonic", return_value=0.0)
    _read()
    oecd.published = ["1.7", "1.8"]
    oecd.value, oecd.loaded_at = 2, datetime.now(UTC)
    if cleared:
        version_discovery.clear_version_cache()
    else:
        _a_day_later()

    oecd.constraint_error = 500
    assert _read() == 1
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
    oecd.published, oecd.loaded = ["1.7", "1.8"], "1.8"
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

    oecd.published, oecd.loaded = ["1.7", "1.8"], "1.8"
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
