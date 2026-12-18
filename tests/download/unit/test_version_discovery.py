"""Unit tests for the version_discovery module."""

import io
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
import requests
from requests_cache.policy.expiration import get_url_expiration
from urllib3 import HTTPResponse

from oda_reader import _http_primitives
from oda_reader.download import version_discovery
from oda_reader.download.version_discovery import (
    LATEST_PUBLISHED,
    DataflowStructure,
    _build_metadata_url,
    _parse_dataflow_structure,
    clear_version_cache,
    discover_latest_version,
    resolve_dataflow,
)

_FIXTURES_DIR = Path(__file__).parent.parent.parent / "fixtures" / "dataflow"

DAC1 = "DSD_DAC1@DF_DAC1"
CRS = "DSD_CRS@DF_CRS"


def _fixture(name: str) -> str:
    return (_FIXTURES_DIR / name).read_text(encoding="utf-8")


def _structure_xml(
    *,
    dataflow_id: str = DAC1,
    ref: str = '<Ref id="DSD_X" version="2.0" class="DataStructure"/>',
    data_structures: str = "",
) -> str:
    """A namespaced SDMX-ML structure message with one dataflow."""
    return f"""\
<?xml version="1.0" encoding="UTF-8"?>
<m:Structure xmlns:m="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/message"
             xmlns:s="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure">
  <m:Structures>
    <s:Dataflows>
      <s:Dataflow id="{dataflow_id}" agencyID="OECD.DCD.FSD" version="1.9">
        <s:Structure>{ref}</s:Structure>
      </s:Dataflow>
    </s:Dataflows>
    <s:DataStructures>{data_structures}</s:DataStructures>
  </m:Structures>
</m:Structure>
"""


def _dsd(version: str, dimensions: str) -> str:
    return f"""
      <s:DataStructure id="DSD_X" version="{version}">
        <s:DataStructureComponents>
          <s:DimensionList>{dimensions}</s:DimensionList>
        </s:DataStructureComponents>
      </s:DataStructure>"""


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestParseDataflowStructure:
    """Read the dataflow version and its DSD's key dimensions."""

    @pytest.mark.parametrize(
        ("fixture", "dataflow_id", "version", "dimensions"),
        [
            (
                "structure_dac1_latest.xml",
                DAC1,
                "1.8",
                (
                    "DONOR",
                    "SECTOR",
                    "MEASURE",
                    "TYING_STATUS",
                    "FLOW_TYPE",
                    "UNIT_MEASURE",
                    "PRICE_BASE",
                ),
            ),
            (
                "structure_dac1_1.5.xml",
                DAC1,
                "1.5",
                (
                    "DONOR",
                    "MEASURE",
                    "TYING_STATUS",
                    "FLOW_TYPE",
                    "UNIT_MEASURE",
                    "PRICE_BASE",
                    "SECTOR",
                ),
            ),
            (
                "structure_crs_latest.xml",
                CRS,
                "1.7",
                (
                    "DONOR",
                    "RECIPIENT",
                    "SECTOR",
                    "MEASURE",
                    "CHANNEL",
                    "MODALITY",
                    "FLOW_TYPE",
                    "PRICE_BASE",
                    "MD_DIM",
                    "MD_ID",
                    "UNIT_MEASURE",
                ),
            ),
        ],
    )
    def test_real_responses(self, fixture, dataflow_id, version, dimensions):
        """The fixtures also hold AttributeRelationship Dimension refs, which
        the key dimensions exclude."""
        structure = _parse_dataflow_structure(_fixture(fixture), dataflow_id)

        assert structure == DataflowStructure(dataflow_id, version, dimensions)

    def test_orders_by_position_from_referenced_dsd(self):
        """Dimensions follow `position`, from the DSD version the dataflow names."""
        xml = _structure_xml(
            data_structures=_dsd("1.0", '<s:Dimension id="STALE" position="1"/>')
            + _dsd(
                "2.0",
                '<s:Dimension id="B" position="2"/>'
                '<s:TimeDimension id="TIME_PERIOD" position="3"/>'
                '<s:Dimension id="A" position="1"/>',
            ),
        )

        structure = _parse_dataflow_structure(xml, DAC1)

        assert structure.version == "1.9"
        assert structure.dimensions == ("A", "B")

    @pytest.mark.parametrize(
        "xml",
        [
            pytest.param("<not valid xml >>>", id="malformed"),
            pytest.param(_structure_xml(dataflow_id="OTHER"), id="no-dataflow"),
            pytest.param(_structure_xml(ref=""), id="no-structure-ref"),
            # The public host returns this for CRS, the dataflow without its DSD.
            pytest.param(_structure_xml(), id="dsd-missing"),
            pytest.param(_structure_xml(data_structures=_dsd("2.0", "")), id="no-dims"),
            pytest.param(
                _structure_xml(
                    data_structures=_dsd("2.0", '<s:Dimension id="A"/>'),
                ),
                id="no-position",
            ),
        ],
    )
    def test_incomplete_response_raises(self, xml):
        with pytest.raises(ValueError, match=DAC1):
            _parse_dataflow_structure(xml, DAC1)


# ---------------------------------------------------------------------------
# resolve_dataflow
# ---------------------------------------------------------------------------


# The `validFrom` of constraint_dac1.json.
DAC1_LOADED = datetime(2026, 10, 8, 12, 45, 24, tzinfo=UTC)


def _constraint(*versions: str) -> str:
    """The OECD's DAC1 content constraint, attached to *versions*."""
    payload = json.loads(_fixture("constraint_dac1.json"))
    attachment = payload["data"]["contentConstraints"][0]["constraintAttachment"]
    (urn,) = attachment["dataflows"]
    attachment["dataflows"] = [urn.replace("(1.8)", f"({v})") for v in versions]
    return json.dumps(payload)


@pytest.fixture()
def mock_http(mocker, monkeypatch):
    """Patch the HTTP layer of version_discovery and start from a fresh process.

    The constraint lookup is patched out. `TestDataVersion` covers it.
    """
    mocker.patch.object(
        version_discovery, "_loaded_data", return_value=("latest", None)
    )
    monkeypatch.setattr(version_discovery, "_structure_cache", {})
    monkeypatch.setattr(version_discovery, "_bypass_http_cache_until_resolved", False)
    get = mocker.patch("oda_reader.download.version_discovery.get_response_text")
    get.return_value = (200, _fixture("structure_dac1_latest.xml"), False)
    return get


@pytest.fixture()
def clock(mocker):
    """Patch the monotonic clock version_discovery reads. Set `.return_value`."""
    return mocker.patch(
        "oda_reader.download.version_discovery.monotonic", return_value=0.0
    )


def _force_refresh_flags(get) -> list[bool]:
    return [call.kwargs["force_refresh"] for call in get.call_args_list]


@pytest.mark.unit
class TestResolveDataflow:
    """URL choice, caching, and error propagation."""

    @pytest.mark.parametrize(
        ("dataflow_id", "version", "url"),
        [
            (
                DAC1,
                LATEST_PUBLISHED,
                "https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD"
                "/DSD_DAC1@DF_DAC1/latest?references=datastructure",
            ),
            (
                DAC1,
                "1.5",
                "https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD"
                "/DSD_DAC1@DF_DAC1/1.5?references=datastructure",
            ),
            (
                CRS,
                LATEST_PUBLISHED,
                "https://sdmx.oecd.org/dcd-public/rest/dataflow/OECD.DCD.FSD"
                "/DSD_CRS@DF_CRS/latest?references=datastructure",
            ),
            (
                "DSD_MULTI@DF_MULTI",
                LATEST_PUBLISHED,
                "https://sdmx.oecd.org/dcd-public/rest/dataflow/OECD.DCD.FSD"
                "/DSD_MULTI@DF_MULTI/latest?references=datastructure",
            ),
            (
                "DSD_CPA@DF_CRS_CPA",
                LATEST_PUBLISHED,
                "https://sdmx.oecd.org/dcd-public/rest/dataflow/OECD.DCD.FSD"
                "/DSD_CPA@DF_CRS_CPA/latest?references=datastructure",
            ),
        ],
    )
    def test_metadata_url(self, dataflow_id, version, url):
        assert _build_metadata_url(dataflow_id, version) == url

    def test_latest_and_explicit_version_cached_separately(self, mock_http):
        mock_http.side_effect = [
            (200, _fixture("structure_dac1_latest.xml"), False),
            (200, _fixture("structure_dac1_1.5.xml"), False),
        ]

        latest = resolve_dataflow(DAC1)
        pinned = resolve_dataflow(DAC1, "1.5")

        assert (latest.version, pinned.version) == ("1.8", "1.5")
        assert resolve_dataflow(DAC1) is latest
        assert resolve_dataflow(DAC1, "1.5") is pinned
        assert mock_http.call_count == 2

    def test_re_resolved_after_a_day(self, mock_http, clock):
        """A long-lived process sees a release and newly loaded data."""
        resolve_dataflow(DAC1)
        resolve_dataflow(DAC1, "1.8")

        clock.return_value = 86399.0
        resolve_dataflow(DAC1)
        assert mock_http.call_count == 2

        clock.return_value = 86400.0
        resolve_dataflow(DAC1)
        resolve_dataflow(DAC1, "1.8")
        assert mock_http.call_count == 4

    @pytest.mark.parametrize("version", [None, "1.8"])
    def test_cached_failure_is_asked_again(self, mock_http, version):
        """A 404 cached before the OECD published the version ends with it."""
        mock_http.side_effect = [
            (404, "Not found", True),
            (200, _fixture("structure_dac1_latest.xml"), False),
        ]

        assert resolve_dataflow(DAC1, version).version == "1.8"
        assert _force_refresh_flags(mock_http) == [False, True]

    @pytest.mark.parametrize(
        ("version", "match"),
        [
            (None, "HTTP 404"),
            ("9.9", "no version 9.9. Omit dataflow_version to read the latest"),
        ],
    )
    def test_http_404_raises_connection_error(self, mock_http, version, match):
        mock_http.return_value = (404, "Not found", False)

        with pytest.raises(ConnectionError, match=match):
            resolve_dataflow(DAC1, version)

    def test_discover_latest_version(self, mock_http):
        assert discover_latest_version(DAC1) == "1.8"

    def test_discover_latest_version_raises_value_error_on_bad_xml(self, mock_http):
        """The bulk path catches ConnectionError and ValueError only."""
        mock_http.return_value = (200, "<not><valid><xml", False)

        with pytest.raises(ValueError, match=DAC1):
            discover_latest_version(DAC1)


@pytest.mark.unit
class TestDataVersion:
    """A latest lookup reads the newest version whose data the OECD has loaded."""

    @pytest.fixture()
    def http(self, mocker, monkeypatch):
        monkeypatch.setattr(version_discovery, "_structure_cache", {})
        monkeypatch.setattr(
            version_discovery, "_bypass_http_cache_until_resolved", False
        )
        return mocker.patch("oda_reader.download.version_discovery.get_response_text")

    def test_passes_over_a_version_without_data(self, http):
        """DAC1 `latest` is 1.8, but its constraint says 1.5 holds the data."""
        http.side_effect = [
            (200, _constraint("1.5"), False),
            (200, _fixture("structure_dac1_1.5.xml"), False),
        ]

        assert resolve_dataflow(DAC1, refresh=True).version == "1.5"
        assert [call.args[0] for call in http.call_args_list] == [
            "https://sdmx.oecd.org/public/rest/contentconstraint/OECD.DCD.FSD"
            "/CR_A_DSD_DAC1@DF_DAC1/latest",
            _build_metadata_url(DAC1, "1.5"),
        ]
        assert _force_refresh_flags(http) == [True, True]

    def test_bulk_lookup_reads_the_newest_version_published(self, http):
        """A new version's annotations list the current files before it has data."""
        http.return_value = (200, _fixture("structure_dac1_latest.xml"), False)

        assert discover_latest_version(DAC1) == "1.8"
        http.assert_called_once()
        assert http.call_args.args[0] == _build_metadata_url(DAC1, LATEST_PUBLISHED)

    @pytest.mark.parametrize(
        ("version", "structure", "loaded"),
        [
            (None, "structure_dac1_latest.xml", DAC1_LOADED),
            ("1.8", "structure_dac1_latest.xml", DAC1_LOADED),
            ("1.5", "structure_dac1_1.5.xml", None),
        ],
    )
    def test_says_when_the_data_was_loaded(self, http, version, structure, loaded):
        """The constraint dates the data of the version it names alone."""
        http.side_effect = [
            (200, _constraint("1.8"), False),
            (200, _fixture(structure), False),
        ]

        assert resolve_dataflow(DAC1, version).data_loaded == loaded

    def test_reads_the_version_of_a_constraint_without_a_date(self, http):
        payload = json.loads(_constraint("1.5"))
        del payload["data"]["contentConstraints"][0]["validFrom"]
        http.return_value = (200, json.dumps(payload), False)

        assert version_discovery._loaded_data(DAC1, force_refresh=False) == (
            "1.5",
            None,
        )

    def test_reads_the_highest_version_with_data(self, http):
        http.return_value = (200, _constraint("1.9", "1.10"), False)

        loaded = version_discovery._loaded_data(DAC1, force_refresh=False)
        assert loaded == ("1.10", DAC1_LOADED)

    @pytest.mark.parametrize(
        "unusable", [(404, "No Results Found"), (200, "<not json>")]
    )
    def test_unusable_cached_constraint_is_read_again(self, http, unusable):
        http.side_effect = [
            (*unusable, True),
            (200, _constraint("1.5"), False),
            (200, _fixture("structure_dac1_1.5.xml"), False),
        ]

        assert resolve_dataflow(DAC1).version == "1.5"
        assert _force_refresh_flags(http) == [False, True, False]

    @pytest.mark.parametrize(
        "answer",
        [
            (404, "No Results Found", False),
            (200, "<not json>", False),
            (200, '{"data": {}}', False),
            (200, _constraint(), False),
            requests.exceptions.ConnectTimeout("timed out"),
        ],
    )
    def test_unreadable_constraint_falls_back_to_latest_for_five_minutes(
        self, http, mocker, caplog, answer
    ):
        clock = mocker.patch.object(version_discovery, "monotonic", return_value=0.0)
        http.side_effect = [
            answer,
            (200, _fixture("structure_dac1_latest.xml"), False),
            (200, _constraint("1.5"), False),
            (200, _fixture("structure_dac1_1.5.xml"), False),
        ]

        assert resolve_dataflow(DAC1).version == "1.8"
        assert http.call_args.args[0] == _build_metadata_url(DAC1, LATEST_PUBLISHED)
        assert "may have no data yet" in caplog.text

        clock.return_value = 299.0
        assert resolve_dataflow(DAC1).version == "1.8"
        clock.return_value = 301.0
        assert resolve_dataflow(DAC1).version == "1.5"


# ---------------------------------------------------------------------------
# clear_version_cache
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestClearVersionCache:
    """The next lookup of each key after a clear bypasses the HTTP cache."""

    def test_fresh_process_uses_http_cache(self, mock_http):
        resolve_dataflow(DAC1)

        assert _force_refresh_flags(mock_http) == [False]

    def test_bypasses_http_cache_once_per_key_in_fresh_process(self, mock_http, clock):
        """A restart empties the in-process cache but not the HTTP cache."""
        mock_http.side_effect = lambda url, **_: (
            200,
            _fixture(
                "structure_crs_latest.xml"
                if CRS in url
                else "structure_dac1_latest.xml"
            ),
            False,
        )
        clear_version_cache()
        resolve_dataflow(DAC1)
        resolve_dataflow(CRS)
        resolve_dataflow(DAC1, "1.5")

        clock.return_value = 86400.0
        resolve_dataflow(DAC1)

        assert _force_refresh_flags(mock_http) == [True, True, True, False]

    def test_refetches_resolved_key_past_http_cache(self, mock_http):
        resolve_dataflow(DAC1)

        clear_version_cache()
        resolve_dataflow(DAC1)
        resolve_dataflow(DAC1)

        assert _force_refresh_flags(mock_http) == [False, True]


# ---------------------------------------------------------------------------
# HTTP cache freshness
# ---------------------------------------------------------------------------


@pytest.mark.unit
@pytest.mark.parametrize(
    ("dataflow_id", "version", "expire_after"),
    [
        (DAC1, LATEST_PUBLISHED, 86400),
        (CRS, LATEST_PUBLISHED, 86400),
        (DAC1, "1.5", None),
    ],
)
def test_latest_lookup_expires_after_one_day(
    temp_cache_dir, dataflow_id, version, expire_after
):
    """`None` falls back to the session's 7-day default."""
    session = _http_primitives._get_http_session()
    url = requests.Request("GET", _build_metadata_url(dataflow_id, version)).prepare()

    assert get_url_expiration(url.url, session.settings.urls_expire_after) == (
        expire_after
    )


@pytest.mark.unit
def test_constraint_lookup_expires_after_one_day(temp_cache_dir):
    session = _http_primitives._get_http_session()
    url = (
        "https://sdmx.oecd.org/public/rest/contentconstraint/OECD.DCD.FSD"
        "/CR_A_DSD_DAC1@DF_DAC1/latest"
    )

    assert get_url_expiration(url, session.settings.urls_expire_after) == 86400


@pytest.mark.unit
@pytest.mark.parametrize(
    ("body", "cached"),
    [
        (
            'Error while retrieving Mappings from "Mapping Store"! Cause:Dataflow '
            "'urn:sdmx:org.sdmx.infomodel.datastructure.Dataflow="
            "OECD.DCD.FSD:DSD_MULTI@DF_MULTI(1.8)' doesn't contain a mapping set",
            False,
        ),
        ("NoRecordsFound", True),
    ],
)
def test_404_for_a_version_without_data_is_not_cached(
    temp_cache_dir, monkeypatch, body, cached
):
    """The first call after the OECD loads the data must reach the OECD."""
    monkeypatch.setattr(_http_primitives, "_HTTP_SESSION", None)
    session = _http_primitives._get_http_session()

    class Adapter(requests.adapters.BaseAdapter):
        def send(self, request, **_kwargs):
            raw = HTTPResponse(
                body=io.BytesIO(body.encode()), status=404, preload_content=False
            )
            return requests.adapters.HTTPAdapter().build_response(request, raw)

        def close(self):
            pass

    session.mount("https://", Adapter())

    assert session.get("https://sdmx.oecd.org/x").from_cache is False
    assert session.get("https://sdmx.oecd.org/x").from_cache is cached


@pytest.mark.unit
class TestRefresh:
    """`refresh=True` reads the OECD's current latest version."""

    def test_refresh_bypasses_cached_latest(self, mock_http):
        discover_latest_version(DAC1)
        mock_http.side_effect = [
            (200, _fixture("structure_dac1_1.5.xml"), False),
        ]

        assert discover_latest_version(DAC1) == "1.8"
        assert discover_latest_version(DAC1, refresh=True) == "1.5"
        assert discover_latest_version(DAC1) == "1.5"
        assert _force_refresh_flags(mock_http) == [False, True]
