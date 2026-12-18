"""Unit tests for download tools with mocked API responses."""

import contextlib
import io
import logging
import warnings
import zipfile
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath, PureWindowsPath

import pandas as pd
import pyarrow
import pyarrow.parquet as pq
import pytest
import requests

from oda_reader import BulkDownloadChallengeError as PublicBulkDownloadChallengeError
from oda_reader import aiddata, crdf
from oda_reader._cache.lease import release_lease, take_lease
from oda_reader._cache.manager import CacheEntry, CacheManager, Delivery
from oda_reader._http_primitives import UnconfirmedAnswerError
from oda_reader._logging import _warn_once
from oda_reader.common import get_data_from_api
from oda_reader.crdf import download_crdf_file
from oda_reader.download import download_tools as dt
from oda_reader.download.download_tools import (
    _WARNED_REVALIDATION_URLS,
    BulkProbe,
    _atomic_write,
    _check_truncated,
    _detect_delimiter,
    _extract_dataflow_id_from_flow_url,
    _fetch_revalidation_token,
    _fetch_revalidation_validator,
    _finalize_resolved_url,
    _get_with_validated_redirects,
    _iter_csv_chunks,
    _parse_ext_resources,
    _resolve_bulk_file,
    _safe_member_path,
    _save_or_return_parquet_files_from_content,
    _stream_to_file,
    bulk_download_parquet,
    get_bulk_file_id,
    get_bulk_file_url,
    get_bulk_file_url_with_version,
)
from oda_reader.download.version_discovery import DataflowListing, DataflowStructure
from oda_reader.exceptions import (
    BulkDownloadChallengeError,
    BulkDownloadHTTPError,
    BulkPayloadCorruptError,
)

_FIXTURES_DIR = Path(__file__).parent.parent.parent / "fixtures" / "dataflow"


@pytest.mark.unit
class TestDownloadWithMocks:
    """Test download functions with mocked HTTP responses."""

    def test_get_data_from_api_success(self, mocker, sample_csv_response):
        """Test successful API data retrieval."""
        # Mock the _get_response_text function
        mock_response = (200, sample_csv_response, False)
        mocker.patch(
            "oda_reader.common._get_response_text",
            return_value=mock_response,
        )

        result = get_data_from_api("https://example.com/data")

        assert result == sample_csv_response
        assert "DONOR,RECIPIENT" in result

    @pytest.mark.parametrize(
        ("body", "message"),
        [
            ("NoRecordsFound", "No data matches the filters"),
            (
                "Could not find Dataflow and/or DSD related with this data request",
                "clear_version_cache",
            ),
            ("Dataflow '...' doesn't contain a mapping set", "has not loaded its data"),
        ],
    )
    def test_get_data_from_api_404_raises_without_retry(self, mocker, body, message):
        """A 404 raises at once, and only a missing dataflow suggests the cache."""
        mock_get_response = mocker.patch(
            "oda_reader.common._get_response_text",
            return_value=(404, body, False),
        )

        url = "https://sdmx.oecd.org/public/rest/data/OECD.DCD.FSD,DSD_DAC1@DF_DAC1,1.8/all"
        with pytest.raises(ConnectionError, match=message) as error:
            get_data_from_api(url)

        assert mock_get_response.call_count == 1
        assert url in str(error.value)
        if "Could not find" not in body:
            assert "clear_version_cache" not in str(error.value)

    def test_get_data_from_api_rereads_a_cached_no_data_404(
        self, mocker, sample_csv_response
    ):
        """Versions up to 1.17.0 cached it for a week, and the data may be there."""
        mock_get_response = mocker.patch(
            "oda_reader.common._get_response_text",
            side_effect=[
                (404, "Dataflow '...' doesn't contain a mapping set", True),
                (200, sample_csv_response, False),
            ],
        )

        loaded = datetime(2026, 10, 8, tzinfo=UTC)
        url = "https://example.com/data"
        assert get_data_from_api(url, newer_than=loaded) == sample_csv_response
        assert mock_get_response.call_args.kwargs["force_refresh"] is True
        assert mock_get_response.call_args.kwargs["newer_than"] == loaded

    def test_get_data_from_api_not_set_retries_on_dcd_public(
        self, mocker, sample_csv_response
    ):
        """A 500 naming an unset dataflow retries once on the dcd-public host.

        An old copy of that 500 does not make the second answer old.
        """
        refusal = requests.Response()
        refusal.status_code = 500
        refusal._content = b"Dataflow DF_CRS is not set to public"
        loaded = datetime(2026, 10, 8, tzinfo=UTC)
        mock_get_response = mocker.patch(
            "oda_reader.common._get_response_text",
            side_effect=[
                UnconfirmedAnswerError(response=refusal),
                (200, sample_csv_response, False),
            ],
        )

        result = get_data_from_api(
            "https://sdmx.oecd.org/public/rest/data/OECD.DCD.FSD,DSD_CRS@DF_CRS,1.6/all",
            newer_than=loaded,
        )

        assert result == sample_csv_response
        assert mock_get_response.call_args_list[1].kwargs["newer_than"] == loaded
        assert mock_get_response.call_args_list[1].args[0] == (
            "https://sdmx.oecd.org/dcd-public/rest/data/OECD.DCD.FSD,DSD_CRS@DF_CRS,1.6/all"
        )

    def test_get_data_from_api_non_404_error_raises(self, mocker):
        """Test that non-404 errors raise ConnectionError."""
        mock_response = (500, "Internal Server Error", False)
        mocker.patch(
            "oda_reader.common._get_response_text",
            return_value=mock_response,
        )

        with pytest.raises(ConnectionError, match="Error 500"):
            get_data_from_api("https://example.com/data")


DAC1_1_8 = DataflowStructure(
    dataflow_id="DSD_DAC1@DF_DAC1",
    version="1.8",
    dimensions=(
        "DONOR",
        "SECTOR",
        "MEASURE",
        "TYING_STATUS",
        "FLOW_TYPE",
        "UNIT_MEASURE",
        "PRICE_BASE",
    ),
)
DAC1_1_5 = DataflowStructure(
    dataflow_id="DSD_DAC1@DF_DAC1",
    version="1.5",
    dimensions=(
        "DONOR",
        "MEASURE",
        "TYING_STATUS",
        "FLOW_TYPE",
        "UNIT_MEASURE",
        "PRICE_BASE",
        "SECTOR",
    ),
)


@pytest.mark.unit
class TestDownload:
    """`download` reads the resolved dataflow version with its key order."""

    @pytest.mark.parametrize(
        ("dataflow_version", "structure", "key"),
        [
            (None, DAC1_1_8, "OECD.DCD.FSD,DSD_DAC1@DF_DAC1,1.8/..1010..1140.."),
            ("1.5", DAC1_1_5, "OECD.DCD.FSD,DSD_DAC1@DF_DAC1,1.5/.1010..1140..."),
        ],
    )
    def test_download_reads_resolved_version(
        self, mocker, caplog, dataflow_version, structure, key
    ):
        resolve = mocker.patch.object(dt, "resolve_dataflow", return_value=structure)
        fetch = mocker.patch.object(
            dt, "api_response_to_df", return_value=pd.DataFrame({"x": [1]})
        )
        cache = dt.dataframe_cache()
        mocker.patch.object(cache, "get", return_value=None)
        cache_set = mocker.patch.object(cache, "set", return_value=None)

        with caplog.at_level(logging.INFO, logger=dt.logger.name):
            dt.download(
                version="dac1",
                dataflow_id="DSD_DAC1@DF_DAC1",
                dataflow_version=dataflow_version,
                filters={"measure": "1010", "flow_type": "1140"},
                pre_process=False,
                dotstat_codes=False,
            )

        resolve.assert_called_once_with("DSD_DAC1@DF_DAC1", dataflow_version)
        assert fetch.call_args.kwargs["url"].startswith(
            f"https://sdmx.oecd.org/public/rest/data/{key}?"
        )
        assert cache_set.call_args.kwargs["dataflow_version"] == structure.version
        assert (
            f"Reading dataflow DSD_DAC1@DF_DAC1 version {structure.version}."
            in caplog.messages
        )

    def test_download_missing_dimension_raises(self, mocker):
        """A filter on a dimension the resolved structure lacks raises."""
        mocker.patch.object(
            dt,
            "resolve_dataflow",
            return_value=DataflowStructure(
                dataflow_id="DSD_DAC1@DF_DAC1",
                version="9.9",
                dimensions=("DONOR", "MEASURE"),
            ),
        )
        fetch = mocker.patch.object(dt, "api_response_to_df")

        with pytest.raises(ValueError, match="SECTOR"):
            dt.download(
                version="dac1",
                dataflow_id="DSD_DAC1@DF_DAC1",
                filters={"sector": "1820"},
                pre_process=False,
                dotstat_codes=False,
            )

        fetch.assert_not_called()


def _zip_of(text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("data.txt", text)
    return buffer.getvalue()


@pytest.mark.unit
class TestDetectDelimiter:
    """Test delimiter detection for CSV/txt files."""

    def test_detect_comma_delimiter(self):
        """Test that comma-delimited content is detected correctly."""
        csv_content = "col1,col2,col3\nval1,val2,val3\nval4,val5,val6"
        file_obj = io.BytesIO(csv_content.encode("utf-8"))

        delimiter = _detect_delimiter(file_obj)

        assert delimiter == ","
        # Verify file position was reset
        assert file_obj.tell() == 0

    def test_detect_pipe_delimiter(self):
        """Test that pipe-delimited content is detected correctly."""
        csv_content = "col1|col2|col3\nval1|val2|val3\nval4|val5|val6"
        file_obj = io.BytesIO(csv_content.encode("utf-8"))

        delimiter = _detect_delimiter(file_obj)

        assert delimiter == "|"
        assert file_obj.tell() == 0

    def test_detect_tab_delimiter(self):
        """Test that tab-delimited content is detected correctly."""
        csv_content = "col1\tcol2\tcol3\nval1\tval2\tval3"
        file_obj = io.BytesIO(csv_content.encode("utf-8"))

        delimiter = _detect_delimiter(file_obj)

        assert delimiter == "\t"
        assert file_obj.tell() == 0

    def test_comma_wins_when_ambiguous(self):
        """Test that comma is preferred when sniffing fails and counts are equal."""
        # Content with no clear delimiter
        csv_content = "just some text without clear delimiters"
        file_obj = io.BytesIO(csv_content.encode("utf-8"))

        delimiter = _detect_delimiter(file_obj)

        # Should default to comma when counts are equal (both 0)
        assert delimiter == ","

    def test_works_with_string_io(self):
        """Test that delimiter detection works with StringIO objects too."""
        csv_content = "col1;col2;col3\nval1;val2;val3"
        file_obj = io.StringIO(csv_content)

        delimiter = _detect_delimiter(file_obj)

        assert delimiter == ";"
        assert file_obj.tell() == 0


@pytest.mark.unit
class TestFileTypeAutoDetection:
    """Test automatic file type detection in zip archives."""

    def _create_zip_with_parquet(self) -> bytes:
        """Create a zip file containing a parquet file."""
        df = pd.DataFrame({"col1": [1, 2, 3], "col2": ["a", "b", "c"]})
        parquet_buffer = io.BytesIO()
        df.to_parquet(parquet_buffer)

        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w") as z:
            z.writestr("test_data.parquet", parquet_buffer.getvalue())
        return zip_buffer.getvalue()

    def _create_zip_with_txt(self, delimiter: str = ",") -> bytes:
        """Create a zip file containing a txt file."""
        if delimiter == "|":
            csv_content = "col1|col2|col3\n1|2|3\n4|5|6"
        else:
            csv_content = "col1,col2,col3\n1,2,3\n4,5,6"

        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w") as z:
            z.writestr("test_data.txt", csv_content.encode("utf-8"))
        return zip_buffer.getvalue()

    def _create_zip_with_csv(self, delimiter: str = ",") -> bytes:
        """Create a zip file containing a .csv file."""
        if delimiter == "|":
            csv_content = "col1|col2|col3\n1|2|3\n4|5|6"
        else:
            csv_content = "col1,col2,col3\n1,2,3\n4,5,6"

        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w") as z:
            z.writestr("test_data.csv", csv_content.encode("utf-8"))
        return zip_buffer.getvalue()

    def test_auto_detect_parquet_files(self):
        """Test that parquet files are auto-detected and read correctly."""
        zip_content = self._create_zip_with_parquet()

        result = _save_or_return_parquet_files_from_content(zip_content)

        assert result is not None
        assert len(result) == 1
        assert isinstance(result[0], pd.DataFrame)
        assert list(result[0].columns) == ["col1", "col2"]
        assert len(result[0]) == 3

    def test_auto_detect_txt_files_comma(self):
        """Test that comma-delimited txt files are auto-detected."""
        zip_content = self._create_zip_with_txt(delimiter=",")

        result = _save_or_return_parquet_files_from_content(zip_content)

        assert result is not None
        assert len(result) == 1
        assert isinstance(result[0], pd.DataFrame)
        assert list(result[0].columns) == ["col1", "col2", "col3"]

    def test_auto_detect_txt_files_pipe(self):
        """Test that pipe-delimited txt files are auto-detected."""
        zip_content = self._create_zip_with_txt(delimiter="|")

        result = _save_or_return_parquet_files_from_content(zip_content)

        assert result is not None
        assert len(result) == 1
        df = result[0]
        assert isinstance(df, pd.DataFrame)
        assert list(df.columns) == ["col1", "col2", "col3"]
        assert len(df) == 2

    def test_auto_detect_csv_files(self):
        """Test that .csv files are auto-detected and read correctly."""
        zip_content = self._create_zip_with_csv(delimiter=",")

        result = _save_or_return_parquet_files_from_content(zip_content)

        assert result is not None
        assert len(result) == 1
        assert isinstance(result[0], pd.DataFrame)
        assert list(result[0].columns) == ["col1", "col2", "col3"]
        assert len(result[0]) == 2

    def test_auto_detect_csv_files_pipe(self):
        """Test that pipe-delimited .csv files are auto-detected."""
        zip_content = self._create_zip_with_csv(delimiter="|")

        result = _save_or_return_parquet_files_from_content(zip_content)

        assert result is not None
        assert len(result) == 1
        df = result[0]
        assert isinstance(df, pd.DataFrame)
        assert list(df.columns) == ["col1", "col2", "col3"]
        assert len(df) == 2

    def test_save_csv_as_parquet_to_path(self, tmp_path):
        """Test that .csv files are converted to parquet when saving."""
        zip_content = self._create_zip_with_csv()

        result = _save_or_return_parquet_files_from_content(
            zip_content, save_to_path=tmp_path
        )

        assert result is None
        saved_files = list(tmp_path.glob("*.parquet"))
        assert len(saved_files) == 1
        # Verify conversion to parquet with correct name
        assert saved_files[0].suffix == ".parquet"
        assert "test_data" in saved_files[0].name
        df = pd.read_parquet(saved_files[0])
        assert len(df) == 2

    def test_save_parquet_to_path(self, tmp_path):
        """Test saving parquet files to a path."""
        zip_content = self._create_zip_with_parquet()

        result = _save_or_return_parquet_files_from_content(
            zip_content, save_to_path=tmp_path
        )

        assert result is None
        saved_files = list(tmp_path.glob("*.parquet"))
        assert len(saved_files) == 1
        # Verify the saved file can be read
        df = pd.read_parquet(saved_files[0])
        assert len(df) == 3

    def test_save_txt_as_parquet_to_path(self, tmp_path):
        """Test that txt files are converted to parquet when saving."""
        zip_content = self._create_zip_with_txt()

        result = _save_or_return_parquet_files_from_content(
            zip_content, save_to_path=tmp_path
        )

        assert result is None
        saved_files = list(tmp_path.glob("*.parquet"))
        assert len(saved_files) == 1
        # Verify conversion to parquet
        assert saved_files[0].suffix == ".parquet"
        df = pd.read_parquet(saved_files[0])
        assert len(df) == 2

    @pytest.mark.parametrize("mode", ["frame", "iterator", "save"])
    @pytest.mark.parametrize(
        "records",
        ["extra|1|10|a\nextra|2|20|b\n", "extra|1|10|\nextra|2|20|\n"],
        ids=["filled", "blank last field"],
    )
    def test_records_wider_than_the_header_are_refused(
        self, mocker, tmp_path, mode, records
    ):
        """pandas would take the first field as the index and shift the rest.

        The OECD published the file this way, so the cached copy is kept.
        """
        payload = tmp_path / "data.zip"
        payload.write_bytes(_zip_of("id|value|note\n" + records))
        manager = mocker.Mock()

        with pytest.raises(ValueError):
            list(
                dt._consume_bulk_zip(
                    zip_path=payload,
                    url="https://x/data.zip",
                    save_to_path=tmp_path / "out" if mode == "save" else None,
                    as_iterator=mode == "iterator",
                    use_raw_cache=True,
                    manager=manager,
                    url_key="key",
                )
            )

        manager.discard.assert_not_called()

    def test_short_records_are_read_unless_the_width_is_fixed(self):
        """The CRS 2024 file has a few, and CPA files are read with a fixed width."""
        content = _zip_of("id|value|note\n1|10|a\n2|20\n\n")

        (df,) = _save_or_return_parquet_files_from_content(content)
        assert df["value"].tolist() == [10, 20]
        with pytest.raises(ValueError):
            _save_or_return_parquet_files_from_content(content, fixed_width=True)

    def test_blank_lines_fit_a_fixed_width(self):
        content = _zip_of("id|value\n1|10\n\n2|20\n\n")

        (df,) = _save_or_return_parquet_files_from_content(content, fixed_width=True)
        assert df["value"].tolist() == [10, 20]

    def test_raises_on_empty_zip(self):
        """Test that ValueError is raised when zip has no valid files."""
        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w") as z:
            z.writestr("readme.md", "Not a data file")

        with pytest.raises(ValueError, match="No parquet, csv, or txt files"):
            _save_or_return_parquet_files_from_content(zip_buffer.getvalue())

    def test_txt_iterator_yields_chunks(self):
        """as_iterator=True works for txt files."""
        zip_content = self._create_zip_with_txt()

        result = _save_or_return_parquet_files_from_content(
            zip_content, as_iterator=True
        )

        chunks = list(result)
        assert len(chunks) == 1
        assert isinstance(chunks[0], pd.DataFrame)
        assert list(chunks[0].columns) == ["col1", "col2", "col3"]
        assert len(chunks[0]) == 2

    def test_csv_iterator_yields_chunks(self):
        """as_iterator also works for .csv files, not just .txt."""
        zip_content = self._create_zip_with_csv()

        result = _save_or_return_parquet_files_from_content(
            zip_content, as_iterator=True
        )

        chunks = list(result)
        assert len(chunks) == 1
        assert isinstance(chunks[0], pd.DataFrame)
        assert list(chunks[0].columns) == ["col1", "col2", "col3"]

    def test_csv_iterator_respects_chunk_size(self):
        """Multiple chunks are yielded when the data exceeds chunk_size."""
        rows = "\n".join(f"{i},{i * 2},{i * 3}" for i in range(10))
        csv_content = f"col1,col2,col3\n{rows}\n"
        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w") as z:
            z.writestr("test_data.csv", csv_content.encode("utf-8"))

        chunks = list(_iter_csv_chunks(zip_buffer.getvalue(), chunk_size=3))

        assert len(chunks) == 4  # 10 rows / chunk_size=3 -> 3+3+3+1
        combined = pd.concat(chunks, ignore_index=True)
        assert len(combined) == 10
        assert list(combined.columns) == ["col1", "col2", "col3"]
        assert combined["col1"].tolist() == list(range(10))

    def test_csv_iterator_matches_whole_file_dtypes_exactly(self):
        """Concatenated chunks must equal the non-iterator read exactly.

        Regression test for a real bug reproduced against the actual 2024
        CRS file: `pd.read_csv(..., chunksize=N)` infers dtypes
        independently per chunk. `Interest1` there mixes numeric-looking
        values (some with a leading zero, e.g. "04216") with genuinely
        non-numeric ones (interest-rate formulas like "EURIBOR6M+1.60%"),
        so the whole-file read correctly keeps it as strings -- but a chunk
        containing only the numeric-looking rows gets inferred as float in
        isolation, silently dropping the leading zero from "04216" before
        concatenation ever happens. `_iter_csv_chunks` must not exhibit
        this: it reads the member once and slices an already-parsed frame,
        so there is only ever one parse to disagree with itself.
        """
        # Row 2 ("04216") and row 4 ("EURIBOR...") land in different
        # 3-row chunks below, matching the real split that triggered this.
        rows = [
            "code|interest",
            "1|0",
            "2|04216",
            "3|1000",
            "4|EURIBOR6M+1.60%",
            "5|500",
        ]
        csv_content = "\n".join(rows) + "\n"
        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w") as z:
            z.writestr("test_data.txt", csv_content.encode("utf-8"))

        whole = _save_or_return_parquet_files_from_content(zip_buffer.getvalue())[0]
        chunks = list(_iter_csv_chunks(zip_buffer.getvalue(), chunk_size=3))
        chunked = pd.concat(chunks, ignore_index=True)

        assert whole.equals(chunked)
        # The leading zero must actually survive in both -- confirms this
        # test would have caught the bug (a naive chunksize-based
        # implementation fails this exact assertion), not just passed
        # vacuously.
        assert "04216" in whole["interest"].tolist()
        assert "04216" in chunked["interest"].tolist()


@pytest.mark.unit
class TestAtomicWrite:
    """`_atomic_write`: tmp-sibling-then-replace, matching CacheManager's pattern."""

    def test_successful_write_lands_at_dest(self, tmp_path):
        dest = tmp_path / "out.bin"

        _atomic_write(dest, lambda tmp: tmp.write_bytes(b"hello"))

        assert dest.read_bytes() == b"hello"
        assert list(tmp_path.glob("*.tmp-*")) == []

    def test_failed_write_leaves_dest_untouched_and_cleans_tmp(self, tmp_path):
        """A disk-full or interrupted write must not leave a partial file at
        `dest`, and must not leave the tmp sibling behind either."""
        dest = tmp_path / "out.bin"
        dest.write_bytes(b"original good content")

        def _boom(tmp: Path) -> None:
            tmp.write_bytes(b"partial")
            raise OSError("simulated disk full")

        with pytest.raises(OSError, match="simulated disk full"):
            _atomic_write(dest, _boom)

        # The pre-existing good file at dest must survive untouched -- the
        # whole point of tmp-then-replace is that a failed write never
        # gets the chance to clobber it.
        assert dest.read_bytes() == b"original good content"
        assert list(tmp_path.glob("*.tmp-*")) == []

    def test_write_to_new_dest_leaves_nothing_on_failure(self, tmp_path):
        dest = tmp_path / "out.bin"

        def _boom(tmp: Path) -> None:
            tmp.write_bytes(b"partial")
            raise OSError("simulated disk full")

        with pytest.raises(OSError):
            _atomic_write(dest, _boom)

        assert not dest.exists()
        assert list(tmp_path.glob("*.tmp-*")) == []


@pytest.mark.unit
class TestSafeMemberPath:
    """`_safe_member_path`: the sanitizer behind the zip-slip fix.

    Unlike its basename-flattening predecessor (`_safe_member_name`), this
    preserves directory structure for legitimate nested members while still
    rejecting anything that could escape `dest_dir`.
    """

    def test_plain_name_resolves_inside_dest(self, tmp_path):
        result = _safe_member_path("CRS 2024 data.txt", tmp_path)
        assert result == (tmp_path / "CRS 2024 data.txt").resolve()

    def test_nested_structure_is_preserved(self, tmp_path):
        """Nested members keep their directory structure, not flattened to a basename."""
        result = _safe_member_path("a/b/data.parquet", tmp_path)
        assert result == (tmp_path / "a" / "b" / "data.parquet").resolve()

    def test_traversal_component_is_unsafe(self, tmp_path):
        assert _safe_member_path("../../../tmp/evil.parquet", tmp_path) is None
        assert _safe_member_path("a/../../etc/evil.parquet", tmp_path) is None

    def test_absolute_member_is_unsafe(self, tmp_path):
        assert _safe_member_path("/etc/cron.d/evil", tmp_path) is None

    def test_empty_name_is_unsafe(self, tmp_path):
        assert _safe_member_path("", tmp_path) is None

    def test_bare_dot_and_dotdot_are_unsafe(self, tmp_path):
        assert _safe_member_path(".", tmp_path) is None
        assert _safe_member_path("..", tmp_path) is None

    def test_embedded_dot_component_is_harmless(self, tmp_path):
        """`PurePosixPath` normalizes away a `.` segment on its own --
        `a/./b.parquet` is equivalent to `a/b.parquet`, not unsafe."""
        assert _safe_member_path("a/./b.parquet", tmp_path) == _safe_member_path(
            "a/b.parquet", tmp_path
        )


@pytest.mark.unit
class TestZipSlipSanitization:
    """A malicious zip member name must never escape `save_to_path`.

    Covers two exploit shapes: `../`-traversal, and an outright absolute
    member name (`Path(dest) / "/etc/x"` discards `dest` entirely, since
    pathlib evaluates the right operand's absoluteness first -- no `..`
    needed for that one). Both are *rejected* outright (the member is
    skipped, with a warning) rather than reinterpreted -- unlike the
    predecessor fix, which flattened a traversal/absolute member to its
    basename and wrote it inside `dest` anyway. Rejecting is what makes
    directory-structure preservation (below) safe: there's no silent
    reinterpretation step left that a crafted name could exploit.
    """

    def _malicious_zip(self, *, member_name: str, content: bytes) -> bytes:
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as z:
            z.writestr(member_name, content)
        return buffer.getvalue()

    def test_traversal_parquet_member_is_skipped_entirely(self, tmp_path):
        dest = tmp_path / "dest"
        outside_marker = tmp_path / "escaped.parquet"
        df = pd.DataFrame({"a": [1]})
        buf = io.BytesIO()
        df.to_parquet(buf)
        zip_content = self._malicious_zip(
            member_name="../escaped.parquet", content=buf.getvalue()
        )

        _save_or_return_parquet_files_from_content(zip_content, save_to_path=dest)

        assert not outside_marker.exists()
        assert list(dest.glob("**/*")) == []

    def test_absolute_parquet_member_is_skipped_entirely(self, tmp_path):
        dest = tmp_path / "dest"
        df = pd.DataFrame({"a": [1]})
        buf = io.BytesIO()
        df.to_parquet(buf)
        zip_content = self._malicious_zip(
            member_name="/etc/cron.d/evil.parquet", content=buf.getvalue()
        )

        _save_or_return_parquet_files_from_content(zip_content, save_to_path=dest)

        assert not Path("/etc/cron.d/evil.parquet").exists()
        assert list(dest.glob("**/*")) == []

    def test_traversal_txt_member_is_skipped_entirely(self, tmp_path):
        dest = tmp_path / "dest"
        outside_marker = tmp_path / "escaped.parquet"
        zip_content = self._malicious_zip(
            member_name="../../escaped.txt", content=b"col1,col2\n1,2\n"
        )

        _save_or_return_parquet_files_from_content(zip_content, save_to_path=dest)

        assert not outside_marker.exists()
        assert list(dest.glob("**/*")) == []

    def test_absolute_txt_member_is_skipped_entirely(self, tmp_path):
        dest = tmp_path / "dest"
        zip_content = self._malicious_zip(
            member_name="/tmp/evil.txt", content=b"col1,col2\n1,2\n"
        )

        _save_or_return_parquet_files_from_content(zip_content, save_to_path=dest)

        assert not Path("/tmp/evil.txt").exists()
        assert list(dest.glob("**/*")) == []

    def test_unsafe_member_name_is_skipped_not_written(self, mocker, tmp_path):
        """A member that sanitizes to `None` is skipped, not written."""
        dest = tmp_path / "dest"
        df = pd.DataFrame({"a": [1]})
        buf = io.BytesIO()
        df.to_parquet(buf)
        zip_content = self._malicious_zip(
            member_name="whatever.parquet", content=buf.getvalue()
        )
        mocker.patch(
            "oda_reader.download.download_tools._safe_member_path",
            return_value=None,
        )

        result = _save_or_return_parquet_files_from_content(
            zip_content, save_to_path=dest
        )

        assert result is None
        assert list(dest.glob("*")) == []

    def test_nested_members_preserve_structure_without_collision(self, tmp_path):
        """Two legitimate members with the same filename in different
        subdirectories must both survive -- the exact case flattening to
        a basename would have silently collided on."""
        dest = tmp_path / "dest"
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as z:
            z.writestr("a/data.txt", "col1,col2\n1,2\n")
            z.writestr("b/data.txt", "col1,col2\n3,4\n")

        _save_or_return_parquet_files_from_content(buffer.getvalue(), save_to_path=dest)

        assert (dest / "a" / "data.parquet").exists()
        assert (dest / "b" / "data.parquet").exists()
        assert pd.read_parquet(dest / "a" / "data.parquet")["col1"].tolist() == [1]
        assert pd.read_parquet(dest / "b" / "data.parquet")["col1"].tolist() == [3]

    def test_genuine_collision_raises_instead_of_overwriting(self, tmp_path):
        """Two members that resolve to the *same* destination path (here,
        via the csv->parquet name-cleaning step colliding, not the zip
        path itself) must error, not silently let the second overwrite
        the first."""
        dest = tmp_path / "dest"
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as z:
            z.writestr("Data A.txt", "col1,col2\n1,2\n")
            z.writestr("data_a.txt", "col1,col2\n9,9\n")

        with pytest.raises(ValueError, match="already used by another member"):
            _save_or_return_parquet_files_from_content(
                buffer.getvalue(), save_to_path=dest
            )

    def test_case_insensitive_collision_raises_instead_of_overwriting(self, tmp_path):
        """`Path.__eq__` is case-sensitive regardless of the underlying
        filesystem, but APFS (macOS) and NTFS (Windows) are not --
        "A/data.parquet" and "a/data.parquet" are two different `Path`s
        that are the same file there. The collision guard must catch this
        even though a plain `Path` set wouldn't."""
        dest = tmp_path / "dest"
        df_a = pd.DataFrame({"a": [1]})
        buf_a = io.BytesIO()
        df_a.to_parquet(buf_a)
        df_b = pd.DataFrame({"a": [2]})
        buf_b = io.BytesIO()
        df_b.to_parquet(buf_b)
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as z:
            z.writestr("A/data.parquet", buf_a.getvalue())
            z.writestr("a/data.parquet", buf_b.getvalue())

        with pytest.raises(ValueError, match="already used by another member"):
            _save_or_return_parquet_files_from_content(
                buffer.getvalue(), save_to_path=dest
            )


@pytest.mark.unit
class TestDeprecationWarnings:
    """Test deprecation warnings for backward compatibility."""

    @staticmethod
    def _mock_download_pipeline(mocker, tmp_path):
        """Stub the cache manager + content extractor to avoid real downloads.

        The fake path must exist and start with the zip magic bytes, since
        ``bulk_cache_manager().ensure_record()``'s path gets its magic bytes
        inspected by ``_consume_bulk_zip`` before any extraction is
        attempted. ``_save_or_return_parquet_files_from_content`` is the
        patch point for the extraction itself.
        """
        fake_path = tmp_path / "fake.zip"
        fake_path.write_bytes(b"PK\x03\x04" + b"\x00" * 16)
        fake_manager = mocker.Mock()
        fake_manager.ensure_record.return_value = (fake_path, {})
        mocker.patch(
            "oda_reader.download.download_tools.bulk_cache_manager",
            return_value=fake_manager,
        )
        mocker.patch(
            "oda_reader.download.download_tools._save_or_return_parquet_files_from_content",
            return_value=[pd.DataFrame({"col": [1, 2]})],
        )

    def test_is_txt_parameter_emits_deprecation_warning(self, mocker, tmp_path):
        """Test that using is_txt parameter emits a deprecation warning."""
        self._mock_download_pipeline(mocker, tmp_path)

        with pytest.warns(DeprecationWarning, match="is_txt.*deprecated"):
            bulk_download_parquet("https://example.oecd.org/fake-id", is_txt=True)

    def test_is_txt_false_also_emits_warning(self, mocker, tmp_path):
        """Test that is_txt=False also emits deprecation warning."""
        self._mock_download_pipeline(mocker, tmp_path)

        with pytest.warns(DeprecationWarning, match="is_txt.*deprecated"):
            bulk_download_parquet("https://example.oecd.org/fake-id", is_txt=False)

    def test_no_warning_when_is_txt_not_provided(self, mocker, tmp_path):
        """Test that no warning is emitted when is_txt is not provided."""
        self._mock_download_pipeline(mocker, tmp_path)

        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            bulk_download_parquet("https://example.oecd.org/fake-id")

    def test_file_id_parameter_emits_deprecation_warning_and_is_treated_as_url(
        self, mocker, tmp_path
    ):
        """The deprecated `file_id` kwarg still works, treated as a URL."""
        self._mock_download_pipeline(mocker, tmp_path)

        with pytest.warns(DeprecationWarning, match="file_id.*deprecated"):
            result = bulk_download_parquet(file_id="https://example.oecd.org/fake-id")

        assert isinstance(result, pd.DataFrame)

    def test_url_and_file_id_together_raises(self, mocker, tmp_path):
        """Passing both `url` and the deprecated `file_id` is rejected."""
        self._mock_download_pipeline(mocker, tmp_path)

        with (
            pytest.warns(DeprecationWarning),
            pytest.raises(ValueError, match="not both"),
        ):
            bulk_download_parquet(
                "https://example.oecd.org/a", file_id="https://example.oecd.org/b"
            )

    def test_no_url_or_file_id_raises(self):
        """Calling with neither `url` nor `file_id` is a clear ValueError."""
        with pytest.raises(ValueError, match="requires a 'url'"):
            bulk_download_parquet()


@pytest.mark.unit
class TestExtractDataflowIdFromFlowUrl:
    """Test the helper that extracts a dataflow ID from a bulk-download flow URL."""

    @pytest.mark.parametrize(
        "url,expected",
        [
            (
                "https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/DSD_CRS@DF_CRS/",
                "DSD_CRS@DF_CRS",
            ),
            (
                "https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/DSD_DAC2@DF_DAC2A/",
                "DSD_DAC2@DF_DAC2A",
            ),
            (
                "https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/DSD_MULTI@DF_MULTI/",
                "DSD_MULTI@DF_MULTI",
            ),
            # trailing slash optional
            (
                "https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/DSD_CRS@DF_CRS",
                "DSD_CRS@DF_CRS",
            ),
        ],
    )
    def test_recognized_urls(self, url, expected):
        assert _extract_dataflow_id_from_flow_url(url) == expected

    def test_unrecognized_url_returns_none(self):
        assert (
            _extract_dataflow_id_from_flow_url("https://example.com/other/path") is None
        )


FLOW_URL = "https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/DSD_CRS@DF_CRS/"
LABEL = "CRS-Parquet"
RESOLVED_URL = "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS.parquet"


def _annotation_xml(label_with_suffix: str, url: str) -> str:
    """A minimal dataflow XML fragment with one EN EXT_RESOURCE annotation."""
    return (
        '<common:AnnotationText xml:lang="en">'
        f"{label_with_suffix}|{url}"
        "</common:AnnotationText>"
    )


def _listing(version: str, xml: str) -> DataflowListing:
    """The newest listing of the CRS dataflow, as `read_latest_listing` returns it."""
    return DataflowListing("DSD_CRS@DF_CRS", version, ("DONOR",), text=xml)


@pytest.mark.unit
def test_get_bulk_file_id_raises_runtime_error():
    """The retired get_bulk_file_id always raises, pointing at get_bulk_file_url."""
    with pytest.raises(RuntimeError, match="get_bulk_file_url"):
        get_bulk_file_id(FLOW_URL, LABEL)


@pytest.mark.unit
class TestGetBulkFileUrl:
    """Test get_bulk_file_url with discovery and fallback paths."""

    @pytest.fixture(autouse=True)
    def _no_revalidation_probe(self, mocker):
        """Several tests below resolve a bare `LABEL` (no `-vYYYYMMDD`
        suffix), which makes a successful resolution fall back to a live
        `_probe_bulk_file` ranged GET. None of these fixtures
        point at a real reachable host, so stub it out for the whole class
        rather than per-test. That keeps this test module offline and fast
        regardless of which label shape an individual test happens to use.
        """
        mocker.patch(
            "oda_reader.download.download_tools._probe_bulk_file",
            return_value=BulkProbe(None),
        )

    def test_explicit_version_succeeds_immediately(self, mocker):
        """When latest_flow is provided and works, discovery is not called."""
        mocker.patch(
            "oda_reader.download.download_tools._get_response_text",
            return_value=(
                200,
                _annotation_xml(f"{LABEL}-v20260803", RESOLVED_URL),
                False,
            ),
        )
        mock_discover = mocker.patch(
            "oda_reader.download.download_tools.read_latest_listing",
        )

        result = get_bulk_file_url(FLOW_URL, LABEL, latest_flow=1.6)

        assert result == RESOLVED_URL
        mock_discover.assert_not_called()

    def test_discovery_succeeds_when_no_explicit_version(self, mocker):
        """When latest_flow=None, the newest listing's own text names the file."""
        numbered = mocker.patch("oda_reader.download.download_tools._get_response_text")
        mocker.patch(
            "oda_reader.download.download_tools.read_latest_listing",
            return_value=_listing("1.7", _annotation_xml(LABEL, RESOLVED_URL)),
        )

        result = get_bulk_file_url(FLOW_URL, LABEL)

        assert result == RESOLVED_URL
        numbered.assert_not_called()

    def test_explicit_version_fails_then_discovery_rescues(self, mocker):
        """When explicit version fails, discovery finds a working version."""
        mocker.patch(
            "oda_reader.download.download_tools._get_response_text",
            return_value=(404, "Not found", False),
        )
        mocker.patch(
            "oda_reader.download.download_tools.read_latest_listing",
            return_value=_listing("1.7", _annotation_xml(LABEL, RESOLVED_URL)),
        )

        result = get_bulk_file_url(FLOW_URL, LABEL, latest_flow=1.8)
        assert result == RESOLVED_URL

    def test_discovery_fails_then_scan_rescues(self, mocker):
        """When discovery raises, the decrement scan finds a working version."""
        responses = [(404, "Not found", False)] * 5 + [
            (200, _annotation_xml(LABEL, RESOLVED_URL), False),
        ]
        mocker.patch(
            "oda_reader.download.download_tools._get_response_text",
            side_effect=responses,
        )
        mocker.patch(
            "oda_reader.download.download_tools.read_latest_listing",
            side_effect=ConnectionError("metadata endpoint down"),
        )

        result = get_bulk_file_url(FLOW_URL, LABEL, latest_flow=2.0)
        assert result == RESOLVED_URL

    def test_all_methods_exhausted_raises(self, mocker):
        """When discovery and scan both fail, RuntimeError is raised."""
        mocker.patch(
            "oda_reader.download.download_tools._get_response_text",
            return_value=(404, "Not found", False),
        )
        mocker.patch(
            "oda_reader.download.download_tools.read_latest_listing",
            side_effect=ConnectionError("metadata endpoint down"),
        )

        with pytest.raises(RuntimeError, match="could not be found"):
            get_bulk_file_url(FLOW_URL, LABEL, latest_flow=1.0)

    def test_label_collision_resolved_exactly_not_by_substring(self, mocker):
        """'CRS-Parquet' must not match inside 'CRS-reduced-parquet' -- the
        substring bug the old SEARCH= matcher had."""
        xml = _annotation_xml(
            "CRS-reduced-parquet-v20260803",
            "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS-reduced.parquet",
        ) + _annotation_xml(f"{LABEL}-v20260803", RESOLVED_URL)
        mocker.patch(
            "oda_reader.download.download_tools._get_response_text",
            return_value=(200, xml, False),
        )

        result = get_bulk_file_url(FLOW_URL, LABEL, latest_flow=1.6)

        assert result == RESOLVED_URL

    def test_bypass_annotation_cache_forces_refresh(self, mocker):
        """bypass_annotation_cache=True is threaded through to force_refresh."""
        mock_get = mocker.patch(
            "oda_reader.download.download_tools._get_response_text",
            return_value=(200, _annotation_xml(LABEL, RESOLVED_URL), False),
        )

        mocker.patch(
            "oda_reader.download.download_tools.read_latest_listing",
            return_value=_listing("1.5", ""),
        )

        get_bulk_file_url(
            FLOW_URL, LABEL, latest_flow=1.6, bypass_annotation_cache=True
        )

        assert mock_get.call_args.kwargs["force_refresh"] is True

    @pytest.mark.parametrize("discovery_works", [True, False])
    def test_bypass_discovers_before_explicit_version(self, mocker, discovery_works):
        """A bypass tries the discovered version first and latest_flow second."""
        old_url = RESOLVED_URL.replace(".parquet", "-retired.parquet")
        mocker.patch(
            "oda_reader.download.download_tools._get_response_text",
            return_value=(200, _annotation_xml(LABEL, old_url), False),
        )
        if discovery_works:
            mocker.patch(
                "oda_reader.download.download_tools.read_latest_listing",
                return_value=_listing("1.9", _annotation_xml(LABEL, RESOLVED_URL)),
            )
        else:
            mocker.patch(
                "oda_reader.download.download_tools.read_latest_listing",
                side_effect=ConnectionError("metadata endpoint down"),
            )

        result = get_bulk_file_url(
            FLOW_URL, LABEL, latest_flow=1.8, bypass_annotation_cache=True
        )

        assert result == (RESOLVED_URL if discovery_works else old_url)

    @pytest.mark.parametrize(
        ("published", "expected"),
        [
            (("1.9", "1.10"), "v20261218"),
            (("1.9",), "v20261006"),
            (("1.2",), "v20261006"),
        ],
        ids=["newer-first", "newer-missing", "both-missing-scans"],
    )
    def test_bypass_tries_an_explicit_version_newer_than_the_discovered_one(
        self, mocker, published, expected
    ):
        """An unconfirmed listing can be 1.9's after 1.10 is published.

        A label that neither version lists comes from an older one.
        """

        def page(version):
            if version not in published:
                return ""
            release = "v20261218" if version == "1.10" else "v20261006"
            return _annotation_xml(f"{LABEL}-{release}", RESOLVED_URL)

        def get(url, **_kwargs):
            version = url.removeprefix(FLOW_URL)
            assert version != "1.9", "the listing already holds this version"
            return 200, page(version), False

        mocker.patch(
            "oda_reader.download.download_tools._get_response_text", side_effect=get
        )
        mocker.patch(
            "oda_reader.download.download_tools.read_latest_listing",
            return_value=_listing("1.9", page("1.9")),
        )

        resolved = _resolve_bulk_file(
            FLOW_URL, LABEL, "1.10", bypass_annotation_cache=True
        )

        assert resolved == (RESOLVED_URL, expected)

    def test_annotation_cache_not_bypassed_by_default(self, mocker):
        """Without the flag, force_refresh stays False."""
        mock_get = mocker.patch(
            "oda_reader.download.download_tools._get_response_text",
            return_value=(200, _annotation_xml(LABEL, RESOLVED_URL), False),
        )

        get_bulk_file_url(FLOW_URL, LABEL, latest_flow=1.6)

        assert mock_get.call_args.kwargs["force_refresh"] is False

    @pytest.mark.parametrize(
        ("annotation_label", "host_token", "expected"),
        [
            (f"{LABEL}-v20261006", "0x8DF2B9AD7FFE00E", "0x8DF2B9AD7FFE00E"),
            (f"{LABEL}-v20261006", None, None),
            (LABEL, "0x8DF2B9AD7FFE00E", "0x8DF2B9AD7FFE00E"),
        ],
        ids=["host-token-ignores-label", "probe-fails", "unsuffixed-label"],
    )
    def test_version_token_prefers_file_host(
        self, mocker, annotation_label, host_token, expected
    ):
        """The token is the file host's alone, because OECD can rewrite a
        file without changing its label date."""
        mocker.patch(
            "oda_reader.download.download_tools._get_response_text",
            return_value=(
                200,
                _annotation_xml(annotation_label, RESOLVED_URL),
                False,
            ),
        )
        probe = mocker.patch(
            "oda_reader.download.download_tools._probe_bulk_file",
            return_value=BulkProbe(
                None if host_token is None else (host_token, "etag")
            ),
        )

        url, version = get_bulk_file_url_with_version(FLOW_URL, LABEL, latest_flow=1.6)

        assert (url, version) == (RESOLVED_URL, expected)
        assert probe.call_args.args == (RESOLVED_URL,)

    @pytest.mark.parametrize("bypass", [False, True])
    def test_bypass_reaches_version_discovery(self, mocker, bypass):
        """A bypassed annotation lookup also bypasses the cached latest version."""
        discover = mocker.patch(
            "oda_reader.download.download_tools.read_latest_listing",
            return_value=_listing("1.7", _annotation_xml(LABEL, RESOLVED_URL)),
        )

        get_bulk_file_url(FLOW_URL, LABEL, bypass_annotation_cache=bypass)

        assert discover.call_args.kwargs == {"refresh": bypass}


@pytest.mark.unit
class TestParseExtResourcesRealFixtures:
    """`_parse_ext_resources` against real captured dataflow XML.

    These are the actual XML payloads OECD served for each dataflow at
    capture time, not synthetic fragments -- they exercise the label
    suffix-stripping and namespace-prefix handling against the real thing.
    """

    @staticmethod
    def _load(name: str) -> str:
        return (_FIXTURES_DIR / name).read_text(encoding="utf-8")

    def test_crs_version_suffixed_labels_resolve_to_different_urls(self):
        """CRS-Parquet and CRS-reduced-parquet carry a -vYYYYMMDD suffix in
        the live XML and must resolve to two distinct URLs -- the exact case
        the old substring matcher got wrong."""
        resources = _parse_ext_resources(self._load("dataflow_crs.xml"))

        full = resources["CRS-Parquet"]
        reduced = resources["CRS-reduced-parquet"]

        assert full == "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS.parquet"
        assert (
            reduced
            == "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS-reduced.parquet"
        )
        assert full != reduced

    def test_crs_year_zip_label(self):
        resources = _parse_ext_resources(self._load("dataflow_crs.xml"))
        resource = resources["CRS 2024 (dotStat format)"]
        assert (
            resource
            == "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS 2024 data.zip"
        )

    def test_dac2a_unsuffixed_label(self):
        """The DAC2A fixture's label carries no -vYYYYMMDD suffix at all --
        the lookup must still match it as-is."""
        resources = _parse_ext_resources(self._load("dataflow_dac2a.xml"))
        resource = resources["DAC2A full dataset (dotStat format)"]
        assert (
            resource
            == "https://webfs-dcd.oecd.org/files/dotStat/DSD_DAC2/Table2a_Data.zip"
        )

    def test_dac2b_unsuffixed_label(self):
        """The DAC2B fixture's label carries no -vYYYYMMDD suffix at all --
        the lookup must still match it as-is."""
        resources = _parse_ext_resources(self._load("dataflow_dac2b.xml"))
        resource = resources["DAC2B full dataset (dotStat format)"]
        assert (
            resource
            == "https://webfs-dcd.oecd.org/files/dotStat/DSD_DAC2/Table2b_Data.zip"
        )

    def test_multisystem_suffixed_label(self):
        resources = _parse_ext_resources(self._load("dataflow_multi.xml"))
        resource = resources["Entire dataset (dotStat format)"]
        assert (
            resource
            == "https://webfs-dcd.oecd.org/files/dotStat/DSD_MULTI/MultiSystem entire dataset.zip"
        )

    def test_cpa_suffixed_label(self):
        resources = _parse_ext_resources(self._load("dataflow_cpa.xml"))
        resource = resources["CRS CPA 2024 (dotStat format)"]
        assert (
            resource
            == "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRSCPA/CrsCPA 2024 data.zip"
        )

    def test_dac1_legacy_fileview_url_unsuffixed(self):
        """DAC1's fixture predates the URL migration (still a fileview2.aspx
        GUID link, no -vYYYYMMDD suffix) -- parsing must not choke on it."""
        resources = _parse_ext_resources(self._load("dataflow_dac1.xml"))
        resource = resources["DAC1 full dataset (dotStat format)"]
        assert resource == (
            "https://stats.oecd.org/wbos/fileview2.aspx?"
            "IDFile=570b240e-df9c-4586-b53d-99946fac437d"
        )

    def test_same_day_republish_suffix_variant(self):
        """No captured fixture has been republished same-day yet, so the
        -vYYYYMMDD-N tail is exercised directly here."""
        xml = _annotation_xml(f"{LABEL}-v20260803-1", RESOLVED_URL)
        resources = _parse_ext_resources(xml)
        assert resources[LABEL] == RESOLVED_URL


@pytest.mark.unit
class TestFinalizeResolvedUrl:
    """`_finalize_resolved_url`: encoding and the host allowlist."""

    def test_encodes_spaces_in_path(self):
        url = _finalize_resolved_url(
            "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS 2024 data.zip"
        )
        assert (
            url
            == "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS%202024%20data.zip"
        )

    def test_does_not_double_encode_an_already_encoded_url(self):
        already_encoded = (
            "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS%202024%20data.zip"
        )
        url = _finalize_resolved_url(already_encoded)
        assert url == already_encoded
        assert "%2520" not in url

    def test_rejects_non_oecd_host(self):
        with pytest.raises(ValueError, match="untrusted host"):
            _finalize_resolved_url("https://evil.example.com/CRS.parquet")

    def test_rejects_non_https_scheme(self):
        with pytest.raises(ValueError, match="untrusted host"):
            _finalize_resolved_url("http://webfs-dcd.oecd.org/files/x.zip")

    def test_allows_any_oecd_org_subdomain(self):
        url = _finalize_resolved_url("https://sdmx.oecd.org/files/x.zip")
        assert url == "https://sdmx.oecd.org/files/x.zip"


@pytest.mark.unit
class TestFetchRevalidationToken:
    """`_fetch_revalidation_token`: the ETag/Last-Modified ranged-GET
    fallback for a label with no `-vYYYYMMDD` suffix (DAC1, DAC2A and
    DAC2B today)."""

    _URL = "https://webfs-dcd.oecd.org/files/dotStat/DSD_DAC2/Table2a_Data.zip"

    @pytest.fixture(autouse=True)
    def _clear_warned_urls(self):
        """The probe warns only once per URL per process. Reset that state
        so one test's warning can't silence another's."""
        _WARNED_REVALIDATION_URLS.clear()
        yield
        _WARNED_REVALIDATION_URLS.clear()

    @staticmethod
    def _response(mocker, status_code, headers=None):
        """A response double for the probe's `with ... as response:` usage.

        Closes itself on context-manager exit, matching real
        `requests.Response`. `_FakeStreamResponse` below leaves closing to
        its callers instead, so tests here can assert the probe never
        leaves a connection open.
        """
        response = mocker.MagicMock()
        response.status_code = status_code
        response.headers = headers or {}
        response.encoding = "utf-8"
        response.iter_content.return_value = iter([])
        response.__enter__.return_value = response

        def _exit(*_exc_info):
            response.close()
            return False

        response.__exit__.side_effect = _exit
        return response

    def _session(self, mocker, *responses):
        """A session double whose `.get` yields *responses* in order, and
        stubs the rate limiter so the probe runs unthrottled."""
        session = mocker.Mock()
        session.get.side_effect = list(responses)
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        return session

    def test_206_with_etag_and_last_modified_returns_etag(self, mocker):
        response = self._response(
            mocker,
            206,
            headers={"ETag": '"abc123"', "Last-Modified": "Tue, 07 Jul 2026"},
        )
        session = self._session(mocker, response)

        assert _fetch_revalidation_token(self._URL) == '"abc123"'

        _, kwargs = session.get.call_args
        assert kwargs["headers"]["Range"] == "bytes=0-0"
        assert kwargs["stream"] is True
        assert kwargs["allow_redirects"] is False
        session.head.assert_not_called()
        response.close.assert_called_once()

    def test_falls_back_to_last_modified_when_no_etag(self, mocker):
        response = self._response(
            mocker, 206, headers={"Last-Modified": "Tue, 07 Jul 2026 13:05:26 GMT"}
        )
        self._session(mocker, response)

        result = _fetch_revalidation_validator(self._URL)

        assert result == ("Tue, 07 Jul 2026 13:05:26 GMT", "last_modified")

    def test_200_with_range_ignored_returns_etag_without_reading_body(self, mocker):
        """The server ignoring the Range header (200 instead of 206) is
        still a usable response, and the body must never be read either
        way. Only headers are needed."""
        response = self._response(mocker, 200, headers={"ETag": '"abc123"'})
        self._session(mocker, response)

        assert _fetch_revalidation_token(self._URL) == '"abc123"'
        response.iter_content.assert_not_called()
        response.close.assert_called_once()

    def test_2xx_with_neither_header_returns_none_and_warns(self, mocker, caplog):
        response = self._response(mocker, 200, headers={})
        self._session(mocker, response)

        with caplog.at_level(logging.WARNING, logger="oda_reader"):
            result = _fetch_revalidation_token(self._URL)

        assert result is None
        assert "neither" in caplog.text.lower()
        response.close.assert_called_once()

    @pytest.mark.parametrize("status_code", [202, 204])
    def test_other_2xx_returns_none_and_warns_ignoring_etag(
        self, mocker, caplog, status_code
    ):
        """Only 200 and 206 are usable responses. Any other 2xx is
        rejected without reading its validators, even when one is
        present."""
        response = self._response(mocker, status_code, headers={"ETag": '"abc123"'})
        self._session(mocker, response)

        with caplog.at_level(logging.WARNING, logger="oda_reader"):
            result = _fetch_revalidation_token(self._URL)

        assert result is None
        assert str(status_code) in caplog.text

    def test_challenge_returns_none_and_warning_names_ray_id(self, mocker, caplog):
        response = self._response(
            mocker,
            403,
            headers={"cf-mitigated": "challenge", "cf-ray": "abcd1234-LHR"},
        )
        self._session(mocker, response)

        with caplog.at_level(logging.WARNING, logger="oda_reader"):
            result = _fetch_revalidation_token(self._URL)

        assert result is None
        assert "abcd1234-LHR" in caplog.text
        response.close.assert_called_once()

    def test_plain_403_returns_none_and_warning_has_no_body_text(self, mocker, caplog):
        """A plain (non-challenge) HTTP error's warning must not leak the
        response body preview `BulkDownloadHTTPError.__str__` embeds, and
        the probe must never read the body at all: a server that sends
        error headers then stalls the body would otherwise cost the probe
        up to its read timeout."""
        response = self._response(mocker, 403, headers={})
        response.iter_content.side_effect = AssertionError(
            "the probe must not read an error body"
        )
        self._session(mocker, response)

        with caplog.at_level(logging.WARNING, logger="oda_reader"):
            result = _fetch_revalidation_token(self._URL)

        assert result is None
        assert "403" in caplog.text
        assert "secret internal body" not in caplog.text
        response.iter_content.assert_not_called()

    def test_500_returns_none_and_warning_names_status(self, mocker, caplog):
        """Captured through the deprecated `oda_importer` name, which receives
        the package's records until 2.0."""
        response = self._response(mocker, 500, headers={})
        self._session(mocker, response)
        _warn_once.cache_clear()

        with (
            pytest.warns(DeprecationWarning, match="oda_reader"),
            caplog.at_level(logging.WARNING, logger="oda_importer"),
        ):
            result = _fetch_revalidation_token(self._URL)

        assert result is None
        assert "500" in caplog.text

    def test_transport_error_returns_none_and_warns(self, mocker, caplog):
        session = mocker.Mock()
        session.get.side_effect = requests.exceptions.ConnectionError("boom")
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")

        with caplog.at_level(logging.WARNING, logger="oda_reader"):
            result = _fetch_revalidation_token(self._URL)

        assert result is None
        assert "boom" in caplog.text

    def test_untrusted_host_returns_none_without_a_request(self, mocker):
        """The host allowlist applies here too. The URL is rejected before
        any request goes out, same as the main fetch path."""
        session = mocker.Mock()
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        mock_wait = mocker.patch(
            "oda_reader.download.download_tools.API_RATE_LIMITER.wait"
        )

        assert _fetch_revalidation_token("https://evil.example.com/f.zip") is None
        session.get.assert_not_called()
        session.head.assert_not_called()
        mock_wait.assert_not_called()

    def test_redirect_without_location_returns_none(self, mocker):
        redirect = self._response(mocker, 302, headers={})
        self._session(mocker, redirect)

        assert _fetch_revalidation_token(self._URL) is None

    def test_redirect_to_disallowed_host_returns_none(self, mocker):
        redirect = self._response(
            mocker, 302, headers={"Location": "https://evil.example.com/f.zip"}
        )
        self._session(mocker, redirect)

        assert _fetch_revalidation_token(self._URL) is None

    def test_rate_limiter_is_invoked_once(self, mocker):
        """Every other network call this package makes goes through
        API_RATE_LIMITER.wait() first. This ranged GET must too."""
        response = self._response(mocker, 200, headers={})
        session = mocker.Mock()
        session.get.return_value = response
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        mock_wait = mocker.patch(
            "oda_reader.download.download_tools.API_RATE_LIMITER.wait"
        )

        _fetch_revalidation_token(self._URL)

        mock_wait.assert_called_once()

    def test_redirect_hop_takes_its_own_rate_limiter_slot(self, mocker):
        """The caller waits once before the first hop; each redirect hop
        after that takes its own slot on top of it."""
        redirect = self._response(mocker, 302, headers={"Location": self._URL})
        final = self._response(mocker, 206, headers={"ETag": '"abc123"'})
        session = mocker.Mock()
        session.get.side_effect = [redirect, final]
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        mock_wait = mocker.patch(
            "oda_reader.download.download_tools.API_RATE_LIMITER.wait"
        )

        result = _fetch_revalidation_token(self._URL)

        assert result == '"abc123"'
        assert mock_wait.call_count == 2

    def test_warns_once_per_url_then_logs_at_debug(self, mocker, caplog):
        """Repeated failures for the same URL in one process degrade to
        debug after the first warning."""
        response = self._response(mocker, 500, headers={})
        session = mocker.Mock()
        session.get.return_value = response
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")

        with caplog.at_level(logging.DEBUG, logger="oda_reader"):
            _fetch_revalidation_token(self._URL)
            _fetch_revalidation_token(self._URL)

        warning_records = [r for r in caplog.records if r.levelname == "WARNING"]
        debug_records = [r for r in caplog.records if r.levelname == "DEBUG"]
        assert len(warning_records) == 1
        assert len(debug_records) == 1


class _FakeStreamResponse:
    """A minimal stand-in for `requests.Response` used as a context manager."""

    def __init__(
        self,
        status_code: int,
        chunks: list[bytes] | None = None,
        text: str = "",
        headers: dict | None = None,
    ):
        self.status_code = status_code
        self.text = text
        self.encoding = None
        self.headers = headers or {}
        self._chunks = (
            chunks if chunks is not None else ([text.encode()] if text else [])
        )
        self.requested_chunk_sizes: list[int] = []

    def iter_content(self, chunk_size: int = 8192):
        self.requested_chunk_sizes.append(chunk_size)
        return iter(self._chunks)

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False


@pytest.mark.unit
class TestStreamToFileRetry:
    """Tests response classification and retry behaviour in `_stream_to_file`."""

    @staticmethod
    def _fake_response(
        status_code: int,
        chunks: list[bytes] | None = None,
        text: str = "",
        headers: dict | None = None,
    ):
        return _FakeStreamResponse(
            status_code, chunks=chunks, text=text, headers=headers
        )

    def test_generic_403_fails_fast_after_one_request(self, mocker, tmp_path):
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        # The global rate limiter accumulates call timestamps across the
        # whole test session; stub it out so its own internal sleep() calls
        # (unrelated to this test's retry backoff) can't pollute the
        # assertions below.
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.side_effect = [
            self._fake_response(403),
            self._fake_response(200, chunks=[b"chunk1", b"chunk2"]),
        ]
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        target = tmp_path / "out.bin"

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, target)

        assert type(exc_info.value) is BulkDownloadHTTPError
        assert exc_info.value.status_code == 403
        assert session.get.call_count == 1
        mock_sleep.assert_not_called()

    def test_404_fails_fast_with_no_backoff(self, mocker, tmp_path):
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.return_value = self._fake_response(404, text="not found")
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert exc_info.value.status_code == 404
        assert session.get.call_count == 1
        mock_sleep.assert_not_called()

    def test_malformed_url_fails_fast_with_no_backoff(self, mocker, tmp_path):
        """A permanent, request-is-malformed error is not retried.

        `MissingSchema`/`InvalidURL`/`InvalidSchema` can never succeed on a
        retry -- unlike `ConnectionError`/`Timeout`/etc., which are
        genuinely transient. In practice `_validate_allowed_host` already
        rejects a URL malformed enough to trip these before `requests` is
        ever called; this exercises the narrowed exception catch directly
        (`session.get` raising) as the defense-in-depth backstop for
        whatever that earlier check doesn't anticipate.
        """
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.side_effect = requests.exceptions.MissingSchema(
            "Invalid URL '570b240e-df9c-4586-b53d-99946fac437d': No scheme supplied."
        )
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(requests.exceptions.MissingSchema):
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert session.get.call_count == 1
        mock_sleep.assert_not_called()

    def test_challenge_raises_subclass_after_one_request(self, mocker, tmp_path):
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.return_value = self._fake_response(
            403,
            text="challenge",
            headers={"Cf-Mitigated": "ChAlLeNgE", "CF-Ray": "abc123"},
        )
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert isinstance(exc_info.value, BulkDownloadChallengeError)
        assert isinstance(exc_info.value, ConnectionError)
        assert exc_info.value.status_code == 403
        assert exc_info.value.url == "https://sdmx.oecd.org/f.zip"
        assert exc_info.value.body == "challenge"
        assert exc_info.value.cf_ray == "abc123"
        assert "Ray ID abc123" in str(exc_info.value)
        assert session.get.call_count == 1
        mock_sleep.assert_not_called()

    def test_challenge_without_ray_instructs_user_to_contact_oecd(
        self, mocker, tmp_path
    ):
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.return_value = self._fake_response(
            403, headers={"cf-mitigated": "challenge"}
        )
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadChallengeError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert exc_info.value.cf_ray is None
        assert "OECD support" in str(exc_info.value)

    def test_challenge_header_wins_over_2xx_status(self, mocker, tmp_path):
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.return_value = self._fake_response(
            200, headers={"cf-mitigated": "challenge", "cf-ray": "ray-2xx"}
        )
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadChallengeError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert exc_info.value.status_code == 200
        assert exc_info.value.cf_ray == "ray-2xx"
        assert session.get.call_count == 1

    def test_http_error_body_preview_is_bounded(self, mocker, tmp_path):
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        response = self._fake_response(503, chunks=[b"x" * 4096])
        session = mocker.Mock()
        session.get.return_value = response
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert response.requested_chunk_sizes == [1024]
        assert exc_info.value.body == "x" * 500

    def test_challenge_body_preview_is_bounded(self, mocker, tmp_path):
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        response = self._fake_response(
            200,
            chunks=[b"x" * 4096],
            headers={"cf-mitigated": "challenge"},
        )
        session = mocker.Mock()
        session.get.return_value = response
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadChallengeError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert response.requested_chunk_sizes == [1024]
        assert exc_info.value.body == "x" * 500

    @pytest.mark.parametrize(
        "error_type",
        [
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.ContentDecodingError,
        ],
    )
    def test_challenge_is_preserved_when_body_preview_fails(
        self, mocker, tmp_path, error_type
    ):
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        response = self._fake_response(
            200, headers={"cf-mitigated": "challenge", "cf-ray": "ray-preview"}
        )
        mocker.patch.object(response, "iter_content", side_effect=error_type("broken"))
        session = mocker.Mock()
        session.get.return_value = response
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadChallengeError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert exc_info.value.status_code == 200
        assert exc_info.value.body == ""
        assert exc_info.value.cf_ray == "ray-preview"
        assert session.get.call_count == 1
        mock_sleep.assert_not_called()

    @pytest.mark.parametrize(
        "error_type",
        [
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.ContentDecodingError,
        ],
    )
    def test_http_error_is_preserved_when_body_preview_fails(
        self, mocker, tmp_path, error_type
    ):
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        response = self._fake_response(503)
        mocker.patch.object(response, "iter_content", side_effect=error_type("broken"))
        session = mocker.Mock()
        session.get.return_value = response
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert type(exc_info.value) is BulkDownloadHTTPError
        assert exc_info.value.status_code == 503
        assert exc_info.value.body == ""
        assert session.get.call_count == 1
        mock_sleep.assert_not_called()

    @pytest.mark.parametrize("status_code", [429, 503])
    def test_throttle_waits_retry_after_then_succeeds(
        self, mocker, tmp_path, status_code
    ):
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.side_effect = [
            self._fake_response(status_code, headers={"Retry-After": "7"}),
            self._fake_response(200, chunks=[b"payload"]),
        ]
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        target = tmp_path / "out.bin"

        _stream_to_file("https://sdmx.oecd.org/f.zip", {}, target)

        assert target.read_bytes() == b"payload"
        mock_sleep.assert_called_once_with(7.0)

    def test_throttle_raises_after_three_retries(self, mocker, tmp_path):
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.side_effect = lambda *a, **k: self._fake_response(
            429, headers={"retry-after": "2"}
        )
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert exc_info.value.status_code == 429
        assert exc_info.value.retry_after == 2.0
        assert session.get.call_count == 4
        assert [c.args for c in mock_sleep.call_args_list] == [(2.0,)] * 3

    @pytest.mark.parametrize(
        ("headers", "retry_after"),
        [
            ({"Retry-After": "301"}, 301.0),
            ({"Retry-After": "soon"}, None),
            ({}, None),
        ],
        ids=["over-cap", "unparsable", "absent"],
    )
    def test_throttle_without_usable_retry_after_raises_at_once(
        self, mocker, tmp_path, headers, retry_after
    ):
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.return_value = self._fake_response(503, headers=headers)
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert session.get.call_count == 1
        mock_sleep.assert_not_called()
        assert exc_info.value.retry_after == retry_after

    def test_http_date_retry_after_is_honoured(self, mocker, tmp_path):
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.side_effect = [
            self._fake_response(
                429, headers={"Retry-After": "Sun, 06 Nov 1994 08:49:37 GMT"}
            ),
            self._fake_response(200, chunks=[b"payload"]),
        ]
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        mock_sleep.assert_called_once_with(0.0)

    def test_challenge_with_retry_after_is_not_retried(self, mocker, tmp_path):
        mock_sleep = mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.return_value = self._fake_response(
            429, headers={"cf-mitigated": "challenge", "Retry-After": "1"}
        )
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadChallengeError):
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert session.get.call_count == 1
        mock_sleep.assert_not_called()

    def test_challenge_error_is_publicly_importable(self):
        assert PublicBulkDownloadChallengeError is BulkDownloadChallengeError

    @pytest.mark.parametrize(
        ("validator", "expected"),
        [
            (
                {"ETag": '"B"', "Last-Modified": "Tue, 07 Jul 2026"},
                Delivery('"B"', "etag", "Tue, 07 Jul 2026"),
            ),
            (
                {"Last-Modified": "Tue, 07 Jul 2026"},
                Delivery("Tue, 07 Jul 2026", "last_modified", "Tue, 07 Jul 2026"),
            ),
            ({}, None),
        ],
        ids=["etag", "last-modified", "none"],
    )
    def test_truncated_download_retries_and_succeeds(
        self, mocker, tmp_path, validator, expected
    ):
        """A truncated transfer is retried, and the kept attempt's validator is returned."""
        mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.side_effect = [
            self._fake_response(
                200,
                chunks=[b"chunk1"],
                headers={"Content-Length": "12", "ETag": '"A"'},
            ),
            self._fake_response(
                200,
                chunks=[b"chunk1", b"chunk2"],
                headers={"Content-Length": "12", **validator},
            ),
        ]
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        target = tmp_path / "out.bin"

        delivered = _stream_to_file("https://sdmx.oecd.org/f.zip", {}, target)

        assert target.read_bytes() == b"chunk1chunk2"
        assert session.get.call_count == 2
        assert delivered == expected

    def test_truncated_download_exhausts_retries_then_raises(self, mocker, tmp_path):
        mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.return_value = self._fake_response(
            200, chunks=[b"chunk1"], headers={"Content-Length": "12"}
        )
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            _stream_to_file("https://sdmx.oecd.org/f.zip", {}, tmp_path / "out.bin")

        assert "Truncated" in exc_info.value.body
        assert session.get.call_count == 4

    def test_gzip_encoded_response_skips_truncation_check(self, mocker, tmp_path):
        """Content-Length is the *compressed* size for a gzip response, but
        iter_content hands back decompressed bytes -- comparing the two
        would always false-positive, so the check must be skipped."""
        mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.return_value = self._fake_response(
            200,
            chunks=[b"decompressed content longer than Content-Length"],
            headers={"Content-Length": "10", "Content-Encoding": "gzip"},
        )
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        target = tmp_path / "out.bin"

        _stream_to_file("https://sdmx.oecd.org/f.zip", {}, target)

        assert target.read_bytes() == b"decompressed content longer than Content-Length"
        assert session.get.call_count == 1

    def test_missing_content_length_skips_truncation_check(self, mocker, tmp_path):
        mocker.patch("oda_reader.download.download_tools.time.sleep")
        mocker.patch("oda_reader.download.download_tools.API_RATE_LIMITER.wait")
        session = mocker.Mock()
        session.get.return_value = self._fake_response(200, chunks=[b"whatever"])
        mocker.patch(
            "oda_reader.download.download_tools._get_bulk_stream_session",
            return_value=session,
        )
        target = tmp_path / "out.bin"

        _stream_to_file("https://sdmx.oecd.org/f.zip", {}, target)

        assert target.read_bytes() == b"whatever"
        assert session.get.call_count == 1


@pytest.mark.unit
class TestCheckTruncated:
    """`_check_truncated`: the O(1) Content-Length comparison directly."""

    def test_matching_length_is_not_truncated(self):
        headers = {"Content-Length": "5"}
        assert _check_truncated(headers, 5) is None

    def test_short_write_is_truncated(self):
        headers = {"Content-Length": "10"}
        result = _check_truncated(headers, 3)
        assert result is not None
        assert "3" in result and "10" in result

    def test_missing_content_length_skips_check(self):
        assert _check_truncated({}, 3) is None

    def test_content_encoding_present_skips_check(self):
        headers = {"Content-Length": "10", "Content-Encoding": "gzip"}
        assert _check_truncated(headers, 3) is None

    def test_unparseable_content_length_skips_check(self):
        headers = {"Content-Length": "not-a-number"}
        assert _check_truncated(headers, 3) is None


@pytest.mark.unit
class TestValidatedRedirects:
    """`_get_with_validated_redirects`: redirects re-checked against the allowlist."""

    @staticmethod
    def _fake_response(status_code: int, location: str | None = None, **kwargs):
        headers = {"Location": location} if location else {}
        return _FakeStreamResponse(status_code, headers=headers, **kwargs)

    def test_terminal_2xx_returned_without_following(self, mocker):
        session = mocker.Mock()
        session.get.return_value = self._fake_response(200, chunks=[b"data"])

        response = _get_with_validated_redirects(
            session, "https://webfs-dcd.oecd.org/f.zip", {}, timeout=(10, 60)
        )

        assert response.status_code == 200
        assert session.get.call_count == 1

    def test_same_allowlist_redirect_is_followed(self, mocker):
        session = mocker.Mock()
        session.get.side_effect = [
            self._fake_response(302, location="https://webfs-dcd.oecd.org/moved.zip"),
            self._fake_response(200, chunks=[b"data"]),
        ]

        response = _get_with_validated_redirects(
            session, "https://webfs-dcd.oecd.org/f.zip", {}, timeout=(10, 60)
        )

        assert response.status_code == 200
        assert session.get.call_count == 2

    def test_cross_host_redirect_raises_before_following(self, mocker):
        session = mocker.Mock()
        session.get.return_value = self._fake_response(
            302, location="https://evil.example.com/payload.zip"
        )

        with pytest.raises(ValueError, match="untrusted host"):
            _get_with_validated_redirects(
                session, "https://webfs-dcd.oecd.org/f.zip", {}, timeout=(10, 60)
            )

        # The malicious target is never requested -- rejected on inspection
        # of the Location header, before a second call is made.
        assert session.get.call_count == 1

    def test_redirect_with_no_location_raises(self, mocker):
        session = mocker.Mock()
        session.get.return_value = self._fake_response(302, location=None)

        with pytest.raises(BulkDownloadHTTPError, match="no Location"):
            _get_with_validated_redirects(
                session, "https://webfs-dcd.oecd.org/f.zip", {}, timeout=(10, 60)
            )

    def test_redirect_chain_exceeding_hop_cap_raises(self, mocker):
        session = mocker.Mock()
        session.get.side_effect = [
            self._fake_response(302, location=f"https://webfs-dcd.oecd.org/hop{i}.zip")
            for i in range(10)
        ]

        with pytest.raises(BulkDownloadHTTPError, match="Exceeded"):
            _get_with_validated_redirects(
                session, "https://webfs-dcd.oecd.org/f.zip", {}, timeout=(10, 60)
            )

    def test_initial_url_off_allowlist_raises_without_any_request(self, mocker):
        session = mocker.Mock()

        with pytest.raises(ValueError, match="untrusted host"):
            _get_with_validated_redirects(
                session, "https://evil.example.com/f.zip", {}, timeout=(10, 60)
            )

        session.get.assert_not_called()

    def test_first_hop_does_not_wait_on_rate_limiter(self, mocker):
        """Callers wait once before calling this helper, covering the first
        hop; the helper itself must not wait again for it."""
        session = mocker.Mock()
        session.get.return_value = self._fake_response(200, chunks=[b"data"])
        mock_wait = mocker.patch(
            "oda_reader.download.download_tools.API_RATE_LIMITER.wait"
        )

        _get_with_validated_redirects(
            session, "https://webfs-dcd.oecd.org/f.zip", {}, timeout=(10, 60)
        )

        mock_wait.assert_not_called()

    def test_redirect_hop_waits_on_rate_limiter(self, mocker):
        """Each hop after the first takes its own rate-limiter slot."""
        session = mocker.Mock()
        session.get.side_effect = [
            self._fake_response(302, location="https://webfs-dcd.oecd.org/moved.zip"),
            self._fake_response(200, chunks=[b"data"]),
        ]
        mock_wait = mocker.patch(
            "oda_reader.download.download_tools.API_RATE_LIMITER.wait"
        )

        _get_with_validated_redirects(
            session, "https://webfs-dcd.oecd.org/f.zip", {}, timeout=(10, 60)
        )

        mock_wait.assert_called_once()


@pytest.mark.unit
class TestStaleAnnotationRecovery:
    """bulk_download_parquet's re-resolve-and-retry-once on a stale annotation."""

    def test_404_triggers_reresolve_with_bypass_and_single_retry(self, mocker):
        stale_url = "https://sdmx.oecd.org/stale.zip"
        fresh_url = "https://sdmx.oecd.org/fresh.zip"
        calls: list[str] = []

        def fake_stream(url: str, headers: dict, path, **_kwargs) -> None:
            calls.append(url)
            if url == stale_url:
                raise BulkDownloadHTTPError(status_code=404, url=url, body="gone")
            with zipfile.ZipFile(path, "w") as zf:
                zf.writestr("data.parquet", b"\x00")

        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=fake_stream,
        )
        mock_resolve = mocker.patch(
            "oda_reader.download.download_tools._resolve_and_probe_bulk_file",
            return_value=(fresh_url, BulkProbe(("v20260804", "etag"))),
        )
        mocker.patch(
            "oda_reader.download.download_tools._consume_bulk_zip",
            return_value=pd.DataFrame({"a": [1]}),
        )

        result = bulk_download_parquet(
            url=stale_url,
            flow_url=FLOW_URL,
            label=LABEL,
            use_raw_cache=False,
        )

        assert calls == [stale_url, fresh_url]
        mock_resolve.assert_called_once_with(
            FLOW_URL, LABEL, None, bypass_annotation_cache=True
        )
        assert isinstance(result, pd.DataFrame)

    def test_second_failure_after_reresolve_propagates(self, mocker):
        """Only a single retry is attempted -- a repeat failure must not loop."""
        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=BulkDownloadHTTPError(
                status_code=404, url="https://sdmx.oecd.org/x.zip", body="gone"
            ),
        )
        mock_resolve = mocker.patch(
            "oda_reader.download.download_tools._resolve_and_probe_bulk_file",
            return_value=("https://sdmx.oecd.org/still-dead.zip", BulkProbe(None)),
        )

        with pytest.raises(BulkDownloadHTTPError):
            bulk_download_parquet(
                url="https://sdmx.oecd.org/x.zip",
                flow_url=FLOW_URL,
                label=LABEL,
                use_raw_cache=False,
            )

        mock_resolve.assert_called_once()

    def test_no_reresolve_without_flow_url_and_label(self, mocker):
        """Without flow_url/label, a 404 just propagates -- nothing to re-resolve with."""
        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=BulkDownloadHTTPError(
                status_code=404, url="https://sdmx.oecd.org/x.zip", body="gone"
            ),
        )
        mock_resolve = mocker.patch(
            "oda_reader.download.download_tools._resolve_and_probe_bulk_file",
        )

        with pytest.raises(BulkDownloadHTTPError):
            bulk_download_parquet(
                url="https://sdmx.oecd.org/x.zip", use_raw_cache=False
            )

        mock_resolve.assert_not_called()

    def test_500_leaves_annotation_unchanged(self, mocker):
        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=BulkDownloadHTTPError(
                status_code=500, url="https://sdmx.oecd.org/x.zip", body="oops"
            ),
        )
        mock_resolve = mocker.patch(
            "oda_reader.download.download_tools._resolve_and_probe_bulk_file",
        )

        with pytest.raises(BulkDownloadHTTPError) as exc_info:
            bulk_download_parquet(
                url="https://sdmx.oecd.org/x.zip",
                flow_url=FLOW_URL,
                label=LABEL,
                use_raw_cache=False,
            )

        assert exc_info.value.status_code == 500
        mock_resolve.assert_not_called()

    @pytest.mark.parametrize(
        "error",
        [
            BulkDownloadChallengeError(
                status_code=403,
                url="https://sdmx.oecd.org/x.zip",
                body="challenge",
                cf_ray="ray-id",
            ),
            BulkDownloadHTTPError(
                status_code=403, url="https://sdmx.oecd.org/x.zip", body="forbidden"
            ),
        ],
        ids=["cloudflare-challenge", "generic-403"],
    )
    def test_403_leaves_annotation_unchanged(self, mocker, error):
        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file", side_effect=error
        )
        mock_resolve = mocker.patch(
            "oda_reader.download.download_tools._resolve_and_probe_bulk_file",
        )

        with pytest.raises(BulkDownloadHTTPError):
            bulk_download_parquet(
                url="https://sdmx.oecd.org/x.zip",
                flow_url=FLOW_URL,
                label=LABEL,
                use_raw_cache=False,
            )

        mock_resolve.assert_not_called()


def _write_tiny_parquet(path) -> None:
    pd.DataFrame({"a": [1, 2], "b": ["x", "y"]}).to_parquet(path)


@pytest.mark.unit
class TestBareParquetExtractionViaBulkDownload:
    """Bare (non-zipped) parquet payloads through all three bulk_download_parquet
    modes. Only `_stream_to_file` is mocked (no real network); the real pyarrow
    read/write path runs on a tiny in-test file, so this exercises the actual
    `_consume_bare_parquet` / `_save_or_return_bare_parquet` code, not a stub.
    """

    def test_whole_frame_mode(self, mocker):
        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=lambda url, headers, path, **_: _write_tiny_parquet(path),
        )

        result = bulk_download_parquet(
            url="https://sdmx.oecd.org/CRS.parquet", use_raw_cache=False
        )

        assert isinstance(result, pd.DataFrame)
        assert len(result) == 2
        assert list(result.columns) == ["a", "b"]

    def test_save_to_path_mode(self, mocker, tmp_path):
        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=lambda url, headers, path, **_: _write_tiny_parquet(path),
        )
        dest = tmp_path / "out_dir"

        result = bulk_download_parquet(
            url="https://sdmx.oecd.org/CRS.parquet",
            save_to_path=dest,
            use_raw_cache=False,
        )

        assert result is None
        saved = list(dest.glob("*.parquet"))
        assert len(saved) == 1
        assert len(pd.read_parquet(saved[0])) == 2

    def test_as_iterator_mode(self, mocker):
        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=lambda url, headers, path, **_: _write_tiny_parquet(path),
        )

        result = bulk_download_parquet(
            url="https://sdmx.oecd.org/CRS.parquet",
            as_iterator=True,
            use_raw_cache=False,
        )

        frames = list(result)
        assert sum(len(f) for f in frames) == 2


@pytest.mark.unit
class TestVersionThreadedInvalidation:
    """`version` (from `get_bulk_file_url_with_version`) actually forces a refetch.

    The URLs OECD now serves are permanently stable (`CRS.parquet` never
    changes, unlike the old GUID URLs that rotated on every republish), so
    a cache keyed on `sha1(url)` alone can no longer tell a republish apart
    from a genuine cache hit -- same key, no version, stale data returned
    silently for up to the TTL. The assertion that matters is not that
    `CacheEntry.version` is populated; it's that changing it actually
    triggers a new fetch.
    """

    def test_same_url_different_version_triggers_refetch(self, tmp_path, mocker):
        manager = CacheManager(base_dir=tmp_path)
        mocker.patch(
            "oda_reader.download.download_tools.bulk_cache_manager",
            return_value=manager,
        )

        fetch_count = {"n": 0}
        served = {"version": "v20260803"}

        def fake_stream(url_, headers, path, **_kwargs):
            fetch_count["n"] += 1
            _write_tiny_parquet(path)
            return served["version"], "etag"

        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=fake_stream,
        )

        url = "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS.parquet"

        bulk_download_parquet(url=url, version="v20260803", use_raw_cache=True)
        assert fetch_count["n"] == 1

        # Same URL, called again immediately with the SAME version: a
        # genuine cache hit, no new fetch -- this is the control case that
        # proves the second call below isn't just "always refetches".
        bulk_download_parquet(url=url, version="v20260803", use_raw_cache=True)
        assert fetch_count["n"] == 1

        # Same URL, but the label was republished under a new version token
        # (exactly what a real OECD republish produces via
        # get_bulk_file_url_with_version). This must force a real refetch,
        # not silently reuse the stale cached payload.
        served["version"] = "v20260804"
        bulk_download_parquet(url=url, version="v20260804", use_raw_cache=True)
        assert fetch_count["n"] == 2

    @pytest.mark.parametrize(
        ("delivered", "recorded"),
        [
            (("v1", "etag"), ("v1", "etag", "download")),
            (Delivery("v1", "etag", source="mirror"), ("v1", "etag", "mirror")),
            (None, (None, None, "download")),
        ],
        ids=["plain-tuple", "delivery", "none"],
    )
    def test_ensure_record_accepts_every_fetcher_shape(
        self, tmp_path, delivered, recorded
    ):
        """A fetcher may return the plain ``(token, kind)`` validator of 1.14.0."""
        manager = CacheManager(base_dir=tmp_path)

        def fetcher(path):
            _write_tiny_parquet(path)
            return delivered

        _path, record = manager.ensure_record(
            CacheEntry(key="k", filename="k.parquet", fetcher=fetcher)
        )

        assert (record["version"], record["version_kind"], record["source"]) == (
            recorded
        )

    def test_delivery_takes_source_and_content_hash_by_keyword_only(self):
        """A positional ``"mirror"`` would otherwise land in ``last_modified``."""
        with pytest.raises(TypeError):
            Delivery("v1", "etag", None, "mirror")  # ty: ignore[too-many-positional-arguments]

    def test_no_version_falls_back_to_ttl_only(self, tmp_path, mocker):
        """version=None (e.g. DAC2A when its ranged-GET revalidation also
        fails) must not error -- it degrades to the pre-existing TTL-only
        behavior."""
        manager = CacheManager(base_dir=tmp_path)
        mocker.patch(
            "oda_reader.download.download_tools.bulk_cache_manager",
            return_value=manager,
        )

        fetch_count = {"n": 0}

        def fake_stream(url_, headers, path, **_kwargs):
            fetch_count["n"] += 1
            _write_tiny_parquet(path)

        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=fake_stream,
        )

        url = "https://webfs-dcd.oecd.org/files/dotStat/DSD_DAC2/Table2a_Data.zip"

        bulk_download_parquet(url=url, version=None, use_raw_cache=True)
        bulk_download_parquet(url=url, version=None, use_raw_cache=True)

        assert fetch_count["n"] == 1
        assert manager.list_records()[0]["version"] is None

    def test_failed_probe_keeps_fresh_cache(self, tmp_path, mocker):
        """A probe that fails between two successful ones must not refetch,
        and must not touch the network for the file at all."""
        manager = CacheManager(base_dir=tmp_path)
        mocker.patch(
            "oda_reader.download.download_tools.bulk_cache_manager",
            return_value=manager,
        )
        mocker.patch(
            "oda_reader.download.download_tools._get_response_text",
            return_value=(
                200,
                _annotation_xml(f"{LABEL}-v20261006", RESOLVED_URL),
                False,
            ),
        )
        mocker.patch(
            "oda_reader.download.download_tools._probe_bulk_file",
            side_effect=[
                BulkProbe(("0x8DF2533665E7CB7", "etag")),
                BulkProbe(None),
                BulkProbe(("0x8DF2533665E7CB7", "etag")),
            ],
        )

        fetch_count = {"n": 0}

        def fake_stream(url_, headers, path, **_kwargs):
            fetch_count["n"] += 1
            if fetch_count["n"] > 1:
                raise ConnectionError("host offline")
            _write_tiny_parquet(path)
            return "0x8DF2533665E7CB7", "etag"

        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=fake_stream,
        )

        for _ in range(3):
            url, version = get_bulk_file_url_with_version(
                FLOW_URL, LABEL, latest_flow=1.6
            )
            bulk_download_parquet(url=url, version=version, use_raw_cache=True)

        assert fetch_count["n"] == 1


@pytest.mark.unit
class TestLazyIteratorCorruptionEviction:
    """Corruption discovered mid-iteration (not at eager validation time)
    must still evict the cache entry, matching BULK_PAYLOAD_CORRUPT_HINT's
    promise that "the corrupt entry has been removed". `as_iterator=True`
    hands back a generator; constructing it runs none of its body, so a
    corrupt payload that only fails once actually read used to escape the
    try/except around construction entirely -- surfacing as a raw
    pyarrow/pandas exception, with the cache never cleared, so every future
    call failed identically.

    The end state that matters, per format, is asserted explicitly: not
    just "the right exception type comes out", but that the cache entry is
    actually gone afterward and a subsequent call re-fetches cleanly.
    """

    def test_bare_parquet_iterator_corruption_evicts_and_refetches(
        self, tmp_path, mocker
    ):
        """CRS.parquet-style bare payload: footer validates, a row group doesn't."""
        manager = CacheManager(base_dir=tmp_path)
        mocker.patch(
            "oda_reader.download.download_tools.bulk_cache_manager",
            return_value=manager,
        )

        fetch_count = {"n": 0}

        def fake_stream(url_, headers, path, **_kwargs):
            fetch_count["n"] += 1
            _write_tiny_parquet(path)

        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=fake_stream,
        )

        # Footer-only validation (CacheManager.ensure -> validate_payload_or_raise)
        # can't catch this -- it deliberately doesn't walk row-group data --
        # so simulate the corruption at the one place it actually surfaces:
        # a row-group read, which only runs once the iterator is consumed.
        should_corrupt = {"value": True}
        real_read_row_group = pq.ParquetFile.read_row_group

        def maybe_corrupt_read(self, i, *args, **kwargs):
            if should_corrupt["value"]:
                raise pyarrow.ArrowInvalid("simulated mid-file corruption")
            return real_read_row_group(self, i, *args, **kwargs)

        mocker.patch.object(pq.ParquetFile, "read_row_group", maybe_corrupt_read)

        url = "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS.parquet"

        it = bulk_download_parquet(url=url, as_iterator=True, use_raw_cache=True)
        with pytest.raises(BulkPayloadCorruptError):
            list(it)

        assert fetch_count["n"] == 1
        assert manager.list_records() == []
        assert list(tmp_path.glob("*.parquet")) == []

        # Corruption is gone; a subsequent call must re-fetch cleanly rather
        # than reuse a stale (and by now nonexistent) cache entry.
        should_corrupt["value"] = False
        it2 = bulk_download_parquet(url=url, as_iterator=True, use_raw_cache=True)
        chunks = list(it2)

        assert fetch_count["n"] == 2
        assert sum(len(c) for c in chunks) == 2

    def test_corruption_keeps_a_leased_derived_file(self, tmp_path, mocker):
        """The eviction drops the payload but leaves a file a reader leases."""
        manager = CacheManager(base_dir=tmp_path)
        mocker.patch(
            "oda_reader.download.download_tools.bulk_cache_manager",
            return_value=manager,
        )
        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=lambda url_, headers, path, **_: _write_tiny_parquet(path),
        )
        mocker.patch.object(
            pq.ParquetFile,
            "read_row_group",
            side_effect=pyarrow.ArrowInvalid("simulated mid-file corruption"),
        )
        url = "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS.parquet"

        it = bulk_download_parquet(url=url, as_iterator=True, use_raw_cache=True)
        [record] = manager.list_records()
        payload = tmp_path / record["filename"]
        leased, unleased = (
            payload.with_name(f"{payload.stem}-{digest}.parquet")
            for digest in ("0" * 16, "1" * 16)
        )
        leased.write_bytes(b"PAR1")
        unleased.write_bytes(b"PAR1")
        lock = take_lease(leased)
        with pytest.raises(BulkPayloadCorruptError):
            list(it)
        release_lease(lock)

        assert manager.list_records() == []
        assert not payload.exists()
        assert leased.exists()
        assert not unleased.exists()

    def test_delimited_iterator_corruption_evicts_and_refetches(self, tmp_path, mocker):
        """CRS-per-year-style zip payload: zip CRC validates, a CSV row doesn't."""
        manager = CacheManager(base_dir=tmp_path)
        mocker.patch(
            "oda_reader.download.download_tools.bulk_cache_manager",
            return_value=manager,
        )

        fetch_count = {"n": 0}

        def fake_stream(url_, headers, path, **_kwargs):
            fetch_count["n"] += 1
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w") as z:
                # A well-formed zip (valid CRC) -- validate_payload_or_raise
                # passes -- containing a CSV row with the wrong field count.
                # The C parser only discovers that once it actually reads
                # the row, i.e. mid-iteration, not at construction time.
                content = (
                    "col1,col2,col3\n1,2,3\n1,2,3,4,5\n"
                    if fetch_count["n"] == 1
                    else "col1,col2,col3\n1,2,3\n4,5,6\n"
                )
                z.writestr("CRS 2024 data.txt", content.encode("utf-8"))
            path.write_bytes(buf.getvalue())

        mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=fake_stream,
        )

        url = "https://webfs-dcd.oecd.org/files/dotStat/DSD_CRS/CRS 2024 data.zip"

        it = bulk_download_parquet(url=url, as_iterator=True, use_raw_cache=True)
        with pytest.raises(BulkPayloadCorruptError):
            list(it)

        assert fetch_count["n"] == 1
        assert manager.list_records() == []
        assert list(tmp_path.glob("*.zip")) == []

        # Corruption is gone from the second write; a subsequent call must
        # re-fetch cleanly rather than reuse a stale (and by now
        # nonexistent) cache entry.
        it2 = bulk_download_parquet(url=url, as_iterator=True, use_raw_cache=True)
        chunks = list(it2)

        assert fetch_count["n"] == 2
        combined = pd.concat(chunks, ignore_index=True)
        assert len(combined) == 2
        assert combined["col1"].tolist() == [1, 4]


def _no_fetch(*args, **kwargs):
    raise AssertionError("fetched before the save path was checked")


@pytest.mark.parametrize("url", ["gs://bucket/x", Path("gs://bucket/x")])
@pytest.mark.parametrize(
    "call",
    [
        lambda p: _save_or_return_parquet_files_from_content(b"", save_to_path=p),
        lambda p: dt._save_or_return_bare_parquet(
            Path("x.parquet"), "https://h/x.parquet", save_to_path=p
        ),
        lambda p: dt._save_or_return_excel_files_from_content(b"", save_to_path=p),
        lambda p: bulk_download_parquet(url="https://h/x.parquet", save_to_path=p),
        lambda p: bulk_download_parquet(
            flow_url="f", label="l", save_to_path=p, offline=True
        ),
        lambda p: dt.bulk_download_aiddata(save_to_path=p),
    ],
    ids=["zip", "bare_parquet", "excel", "parquet", "offline", "aiddata"],
)
def test_url_save_to_path_is_rejected_and_writes_nothing(
    call, url, tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    for name in (
        "bulk_cache_manager",
        "_read_cached_bulk_file",
        "_download_aiddata_response",
    ):
        monkeypatch.setattr(dt, name, _no_fetch)

    with pytest.raises(ValueError):
        call(url)

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("path", ["C:/data/x.parquet", "C:\\data\\x.parquet"])
def test_windows_drive_is_not_a_url(path):
    dt._reject_url_save_path(path, name="save_to_path")


@pytest.mark.parametrize(
    "path",
    [str(PurePosixPath("gs://bucket/x")), str(PureWindowsPath("gs://bucket/x"))],
    ids=["posix", "windows"],
)
def test_url_collapsed_by_path_is_rejected_on_either_os(path):
    with pytest.raises(ValueError):
        dt._reject_url_save_path(path, name="save_to_path")


def test_bulk_download_aiddata_saves_parquet_suffix(tmp_path, monkeypatch):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr("AidDataGCDF.xlsx", b"")
    monkeypatch.setattr(dt, "_download_aiddata_response", buffer.getvalue)
    monkeypatch.setattr(
        pd,
        "read_excel",
        lambda *a, **k: pd.DataFrame(
            {"AidData Parent ID": [1], "Contact Position": ["a"]}
        ),
    )

    dt.bulk_download_aiddata(save_to_path=tmp_path)

    assert [f.name for f in tmp_path.iterdir()] == ["AidDataGCDF.parquet"]


def _stub_aiddata(monkeypatch):
    monkeypatch.setattr(
        aiddata, "bulk_download_aiddata", lambda: pd.DataFrame({"a": [1]})
    )
    monkeypatch.setattr(aiddata, "filter_years", lambda df, **k: df)
    monkeypatch.setattr(aiddata, "read_schema_translation", lambda **k: {})
    monkeypatch.setattr(aiddata, "convert_dtypes", lambda df, schema: df)
    monkeypatch.setattr(aiddata, "preprocess", lambda df, schema: df)


def test_download_aiddata_passes_a_url_to_to_parquet(monkeypatch):
    _stub_aiddata(monkeypatch)
    saved = []
    monkeypatch.setattr(
        pd.DataFrame, "to_parquet", lambda self, path, **k: saved.append(path)
    )

    assert aiddata.download_aiddata(save_to_path="gs://bucket/x.parquet") is None

    assert saved == ["gs://bucket/x.parquet"]


def test_download_aiddata_rejects_a_missing_parent_before_downloading(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(aiddata, "bulk_download_aiddata", _no_fetch)

    with pytest.raises(ValueError):
        aiddata.download_aiddata(save_to_path=tmp_path / "missing" / "x.parquet")


def test_crdf_url_save_to_path_is_rejected_and_writes_nothing(tmp_path, monkeypatch):
    """The file is listed and cached, so only the path check can stop the copy."""
    cached = tmp_path / "cached.xlsx"
    cached.write_bytes(b"x")
    workdir = tmp_path / "work"
    workdir.mkdir()
    monkeypatch.chdir(workdir)
    monkeypatch.setattr(
        crdf,
        "list_crdf_files",
        lambda: pd.DataFrame({"name": ["x.xlsx"], "url": ["https://h/x.xlsx"]}),
    )
    monkeypatch.setattr(
        crdf, "_fetch", lambda url: contextlib.nullcontext((cached, None, None))
    )

    with pytest.raises(ValueError):
        download_crdf_file("x.xlsx", "gs://bucket/x")

    assert list(workdir.iterdir()) == []
