"""Unit tests for CPA dispatch wiring (offline, no network)."""

import zipfile
from math import nan

import pandas as pd
import pytest

import oda_reader.cpa as cpa_module
import oda_reader.download.download_tools as dt
from oda_reader import get_available_filters
from oda_reader.download.version_discovery import DataflowStructure
from oda_reader.schemas.schema_tools import read_schema_translation


@pytest.mark.unit
class TestCPADispatch:
    """Assert that CPA is correctly wired to the CRS filter/schema machinery."""

    def test_schema_alias_matches_crs(self):
        """CPA schema alias resolves to the same mapping as CRS."""
        assert read_schema_translation("cpa") == read_schema_translation("crs")

    def test_available_filters_match_crs(self):
        """get_available_filters('cpa') returns the same surface as CRS."""
        assert get_available_filters("cpa", quiet=True) == get_available_filters(
            "crs", quiet=True
        )

    def test_dataflow_id(self):
        """DATAFLOW_ID is set to the confirmed live value."""
        assert cpa_module.DATAFLOW_ID == "DSD_CPA@DF_CRS_CPA"

    def test_cpa_dispatch_uses_crs_converter(self, mocker):
        """The 'cpa' dispatch in download() calls convert_crs_to_dotstat_codes."""
        raw = pd.DataFrame({"x": [1]})

        # Prevent any network call
        mocker.patch.object(
            dt,
            "resolve_dataflow",
            return_value=DataflowStructure(
                dataflow_id="DSD_CPA@DF_CRS_CPA",
                version="1.4",
                dimensions=(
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
        )
        mocker.patch.object(dt, "api_response_to_df", return_value=raw)
        # preprocess must accept (df, schema_translation) and return a DataFrame
        mocker.patch.object(
            dt, "preprocess", side_effect=lambda df, schema_translation: df
        )
        # Spy on the CRS converter to verify it is the one called
        spy = mocker.patch.object(
            dt, "convert_crs_to_dotstat_codes", side_effect=lambda df: df
        )
        # Bypass the DataFrame cache so the call always reaches the converter
        cache_instance = dt.dataframe_cache()
        mocker.patch.object(cache_instance, "get", return_value=None)
        mocker.patch.object(cache_instance, "set", return_value=None)

        dt.download(
            version="cpa",
            dataflow_id="DSD_CPA@DF_CRS_CPA",
            pre_process=True,
            dotstat_codes=True,
        )

        spy.assert_called_once()


_CPA_PAGE = "".join(
    f'<common:AnnotationText xml:lang="en">CRS CPA {year} (dotStat format)'
    "-v20261006|https://webfs-dcd.oecd.org/files/dotStat/DSD_CRSCPA/"
    f"CrsCPA {year} data.zip</common:AnnotationText>"
    for year in (2022, 2023)
)


_REFUSED = dt.BulkProbe(None, refused=True)


def _cpa_rows(*, usd_per_million: float) -> pd.DataFrame:
    """Three activities of 2, 3 and 0 million dollars, the last with no tying status."""
    millions = pd.Series([2.0, 3.0, 0.0])
    return pd.DataFrame(
        {
            **dict.fromkeys(cpa_module._USD_COLUMNS, millions * usd_per_million),
            "Amount_Tied_USD_million": [2.0, 1.0, nan],
            "Amount_Untied_USD_million": [nan, 2.0, nan],
            "Amount_Partially_Untied_USD_million": [nan, nan, nan],
        }
    )


@pytest.fixture()
def cpa_file(mocker):
    """Serve a CPA file in thousands, and return the patched annotation and reader."""
    mocker.patch.object(dt, "discover_latest_version", return_value="1.6")
    annotations = mocker.patch.object(
        dt, "_get_response_text", return_value=(200, _CPA_PAGE, False)
    )
    mocker.patch.object(dt, "_probe_bulk_file", return_value=_REFUSED)
    reader = mocker.patch.object(
        cpa_module,
        "_bulk_download_parquet",
        return_value=_cpa_rows(usd_per_million=1000),
    )
    return annotations, reader


@pytest.mark.unit
class TestDownloadCpaFile:
    def test_reads_the_year_from_the_host_that_serves_the_data(self, cpa_file):
        annotations, reader = cpa_file

        cpa_module.download_cpa_file(2023, use_raw_cache=False)

        assert annotations.call_args.args[0] == (
            "https://sdmx.oecd.org/dcd-public/rest/dataflow/OECD.DCD.FSD"
            "/DSD_CPA@DF_CRS_CPA/1.6"
        )
        assert reader.call_args.kwargs["url"].endswith("/CrsCPA%202023%20data.zip")
        assert reader.call_args.kwargs["use_raw_cache"] is False
        assert reader.call_args.kwargs["probe"].refused

    def test_every_output_is_in_millions(self, cpa_file, mocker, tmp_path):
        mocker.patch.object(cpa_module, "_CSV_ITERATOR_CHUNK_SIZE", 2)
        expected = _cpa_rows(usd_per_million=1)

        frame = cpa_module.download_cpa_file(2023)
        chunks = list(cpa_module.download_cpa_file(2023, as_iterator=True))
        saved = cpa_module.download_cpa_file(2023, save_to_path=tmp_path / "new")

        assert saved is None
        pd.testing.assert_frame_equal(frame, expected)
        assert [len(chunk) for chunk in chunks] == [2, 1]
        pd.testing.assert_frame_equal(pd.concat(chunks, ignore_index=True), expected)
        pd.testing.assert_frame_equal(
            pd.read_parquet(tmp_path / "new" / "crscpa_2023_data.parquet"),
            expected,
            check_dtype=False,
        )

    def test_a_file_already_in_millions_is_left_alone(self, cpa_file):
        _, reader = cpa_file
        reader.return_value = _cpa_rows(usd_per_million=1)

        pd.testing.assert_frame_equal(
            cpa_module.download_cpa_file(2023), _cpa_rows(usd_per_million=1)
        )

    @pytest.mark.parametrize("usd_per_million", [1_000_000, nan])
    def test_an_unknown_unit_is_refused(self, cpa_file, usd_per_million):
        _, reader = cpa_file
        reader.return_value = _cpa_rows(usd_per_million=usd_per_million)

        with pytest.raises(ValueError):
            cpa_module.download_cpa_file(2023)

    @pytest.mark.parametrize(
        "records",
        [
            ["extra|1|2|2||", "extra|2|3|1|2|"],
            ["1|2|2||", "2|extra|3|1|2|"],
            ["1|2|2||", "2|3|1|2"],
        ],
        ids=["every record wider", "one record wider", "one record narrower"],
    )
    def test_a_record_without_the_fields_of_the_header_is_refused(
        self, mocker, tmp_path, records
    ):
        payload = tmp_path / "cpa.zip"
        header = "OECD_ID|USD_Extended|Tied|Untied|Partially"
        with zipfile.ZipFile(payload, "w") as archive:
            archive.writestr("CPA.txt", "\n".join([header, *records]) + "\n")
        mocker.patch.object(
            cpa_module,
            "_resolve_and_probe_bulk_file",
            return_value=("https://x/a.zip", _REFUSED),
        )
        mocker.patch.object(dt, "_ensure_cached_bulk_file", return_value=(payload, {}))

        with pytest.raises(pd.errors.ParserError):
            cpa_module.download_cpa_file(2023)
