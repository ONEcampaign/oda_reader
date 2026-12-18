import csv
import hashlib
import io
import logging
import os
import re
import shutil
import tempfile
import time
import typing
import warnings
import zipfile
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from html import unescape
from pathlib import Path, PurePosixPath
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

import pandas as pd
import pyarrow
import pyarrow.parquet as pq
import requests

import oda_reader.download._deflate64  # noqa: F401  # adds Deflate64 support
from oda_reader._cache.config import _HOSTNAME
from oda_reader._cache.dataframe import dataframe_cache
from oda_reader._cache.manager import (
    CacheEntry,
    CacheManager,
    Delivery,
    Kept,
    _payload_id,
    bulk_cache_manager,
    offers_older_file,
)
from oda_reader._http_primitives import (
    DEFAULT_HEADERS,
    UnconfirmedAnswerError,
    _get_bulk_stream_session,
    edge_stamp,
)
from oda_reader.common import (
    API_RATE_LIMITER,
    _csv_to_df,
    _get_response_content,
    _get_response_text,
    _reject_url_save_path,
    api_response_to_df,
)
from oda_reader.download.mirror import (
    MirrorFile,
    MirrorIntegrityError,
    TokenKind,
    fetch_manifest,
    file_sha256,
    holds_mirror_copy,
    manifest_url,
    mirror_base_url,
    mirror_may_replace,
    mirror_token_stands,
    mirror_url_validator,
    object_url,
    served_from_mirror,
    verify_mirror_copy,
    warn_if_mirror_lags,
)
from oda_reader.download.query_builder import QueryBuilder, ends_on_a_date
from oda_reader.download.version_discovery import (
    PUBLIC_REST_HOST,
    _version_numbers,
    read_latest_listing,
    resolve_dataflow,
    sdmx_rest_host,
)
from oda_reader.exceptions import (
    BulkDownloadChallengeError,
    BulkDownloadHTTPError,
    BulkFileNotCachedError,
    BulkPayloadCorruptError,
    validate_payload_or_raise,
)
from oda_reader.schemas.crs_translation import convert_crs_to_dotstat_codes
from oda_reader.schemas.dac1_translation import convert_dac1_to_dotstat_codes
from oda_reader.schemas.dac2_translation import (
    convert_dac2_to_dotstat_codes,
    convert_dac2b_to_dotstat_codes,
)
from oda_reader.schemas.multisystem_translation import (
    convert_multisystem_to_dotstat_codes,
)
from oda_reader.schemas.schema_tools import (
    get_dtypes,
    preprocess,
    read_schema_translation,
)

logger = logging.getLogger(__name__)

BASE_DATAFLOW = "https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/"
CRS_FLOW_URL = BASE_DATAFLOW + "DSD_CRS@DF_CRS/"
DAC1_FLOW_URL = BASE_DATAFLOW + "DSD_DAC1@DF_DAC1/"
DAC2A_FLOW_URL = BASE_DATAFLOW + "DSD_DAC2@DF_DAC2A/"
DAC2B_FLOW_URL = BASE_DATAFLOW + "DSD_DAC2@DF_DAC2B/"
MULTI_FLOW_URL = BASE_DATAFLOW + "DSD_MULTI@DF_MULTI/"
# The `public` host serves an older version of the CPA dataflow than `dcd-public`,
# the host that serves its data.
CPA_FLOW_URL = (
    "https://sdmx.oecd.org/dcd-public/rest/dataflow/OECD.DCD.FSD/DSD_CPA@DF_CRS_CPA/"
)

# Names `register_bulk_file` accepts for `dataset`, each mapped to the
# dataflow and EXT_RESOURCE label its bulk reader resolves. The labels match
# the ones crs.py, dac1.py, dac2a.py, dac2b.py and multisystem.py pass to
# `get_bulk_file_url_with_version`.
BULK_DATASETS: dict[str, tuple[str, str]] = {
    "crs": (CRS_FLOW_URL, "CRS-Parquet"),
    "crs-reduced": (CRS_FLOW_URL, "CRS-reduced-parquet"),
    "dac1": (DAC1_FLOW_URL, "DAC1 full dataset (dotStat format)"),
    "dac2a": (DAC2A_FLOW_URL, "DAC2A full dataset (dotStat format)"),
    "dac2b": (DAC2B_FLOW_URL, "DAC2B full dataset (dotStat format)"),
    "multisystem": (MULTI_FLOW_URL, "Entire dataset (dotStat format)"),
}

AIDDATA_VERSION = "3.0"
AIDDATA_DOWNLOAD_URL = (
    "https://docs.aiddata.org/ad4/datasets/"
    "AidDatas_Global_Chinese_Development_Finance_Dataset_Version_"
    f"{AIDDATA_VERSION.replace('.', '_')}.zip"
)

# Matches an EXT_RESOURCE annotation's English AnnotationText, whatever
# namespace prefix the server used -- the live XML uses `common:`, but the
# prefix is not part of the SDMX contract, so it's optional here rather than
# hardcoded.
_ANNOTATION_TEXT_RE = re.compile(
    r'<(?:\w+:)?AnnotationText[^>]*xml:lang="en"[^>]*>([^<]*)</(?:\w+:)?AnnotationText>'
)
# Strips the `-vYYYYMMDD` republish-date suffix OECD appends to labels, plus
# the optional `-N` tail a same-day republish adds. The group holds the
# suffix without its leading hyphen, the readable release id.
_LABEL_VERSION_SUFFIX_RE = re.compile(r"-(v\d{8}(?:-\d+)?)$")

# The dataflow XML is a trusted OECD source, but it's remote input that
# becomes a request target once resolved -- this allowlist is what keeps a
# malformed or compromised annotation from turning into an SSRF vector. A
# CDN move is a one-line extension here.
_ALLOWED_URL_HOST_SUFFIXES = (".oecd.org",)

# `requests` follows redirects transparently by default, which would let a
# 302 from an allowlisted host carry the request off-allowlist without
# `_validate_allowed_host` ever seeing the new target. `_stream_to_file`
# follows redirects itself instead, capped here, re-validating every hop.
_MAX_REDIRECT_HOPS = 5

# The host of OECD's bulk files. A file keeps its address when OECD replaces it,
# and the edge cache in front of the host answers by address, so it can serve the
# old file for days. The host ignores a query parameter it does not know, and the
# edge cache holds no copy for a new one (`_address_past_edge`).
_BULK_FILE_HOST = "webfs-dcd.oecd.org"

# Error responses are streamed. Keep diagnostic previews bounded so the server
# cannot make the error path buffer an arbitrarily large response body.
_BULK_DOWNLOAD_ERROR_PREVIEW_BYTES = 1024

_PARQUET_MAGIC = b"PAR1"

# Rows per yielded chunk on the delimited (csv/txt) as_iterator path. Large
# enough that a single chunk is a meaningful, GC-friendly DataFrame; small
# enough that the annual CRS/CPA files (hundreds of thousands of rows) split
# into a handful of chunks rather than one, matching as_iterator's whole
# point of bounding memory.
_CSV_ITERATOR_CHUNK_SIZE = 100_000

# _stream_to_file retries transient transport failures and truncated transfers
# up to three times with this backoff. HTTP errors and Cloudflare challenges
# raise after the first response, except a throttling response below.
_STREAM_RETRY_BACKOFF_SECONDS = (1, 2, 4)

# A 429 or 503 carrying a Retry-After of at most this many seconds is retried
# after that wait, within the same three retries. A longer wait, or no
# Retry-After at all, raises at once with the wait on `.retry_after`.
_THROTTLE_STATUS_CODES = (429, 503)
_MAX_RETRY_AFTER_SECONDS = 300

# Same set codelists/_fetch.py's _handshake_request retries on, and the same
# reasoning: these are genuinely transient transport failures (a timeout, a
# reset connection, a chunked response breaking mid-stream, a corrupt
# compressed body), not a verdict on the request itself. Catching
# requests.exceptions.RequestException wholesale would also retry permanent,
# unretryable failures -- MissingSchema/InvalidURL/InvalidSchema for a
# malformed URL (e.g. a pre-migration bare-GUID file_id passed through the
# deprecated kwarg) -- burning the full backoff on something a retry can
# never fix, and disguising a bad argument as a flaky network.
_TRANSIENT_STREAM_EXCEPTIONS = (
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ContentDecodingError,
)

# Corruption signals for a lazy zip-member iterator (_iter_frames for
# parquet members, _iter_csv_chunks for delimited members). A member read
# can fail at the zip layer (bad CRC, discovered only once the member is
# actually read) on top of whatever its payload format raises once parsed.
_ZIP_ITERATOR_CORRUPT_EXCEPTIONS = (
    zipfile.BadZipFile,
    pyarrow.ArrowInvalid,
    pd.errors.ParserError,
    OSError,
)

# Corruption signals for the bare-parquet row-group iterator, matching
# _consume_bare_parquet's eager-read except clause.
_BARE_PARQUET_ITERATOR_CORRUPT_EXCEPTIONS = (pyarrow.ArrowInvalid, OSError)


def _validate_allowed_host(url: str) -> None:
    """Raise ValueError unless *url* is https with a host on the OECD allowlist.

    Applied independently at three points, so the check holds no matter how
    a URL entered the download path: once in `_finalize_resolved_url` for
    the freshly-resolved annotation URL, again inside `_stream_to_file` for
    whatever URL is actually about to be fetched (which covers a URL handed
    straight to `bulk_download_parquet(url=...)`, bypassing
    `get_bulk_file_url` entirely), and again on every redirect hop
    `_get_with_validated_redirects` follows (an allowlisted URL that
    server-side-redirects elsewhere would otherwise slip the check after the
    first hop, since `requests` follows redirects silently by default).

    Args:
        url: The URL to check.

    Raises:
        ValueError: If the scheme isn't ``https`` or the host doesn't end in
            one of `_ALLOWED_URL_HOST_SUFFIXES`.
    """
    parsed = urlsplit(url)
    host = parsed.hostname or ""
    if parsed.scheme != "https" or not host.endswith(_ALLOWED_URL_HOST_SUFFIXES):
        raise ValueError(
            f"Refusing to fetch bulk-download URL with untrusted host {host!r}: {url}"
        )


def _detect_delimiter(file_obj: typing.IO[bytes], sample_size: int = 8192) -> str:
    """Detect the delimiter used in a CSV/text file.

    Reads a sample of the file and uses csv.Sniffer to detect the delimiter.
    Falls back to comma if detection fails.

    Args:
        file_obj: A file-like object to read from.
        sample_size: Number of bytes to sample for detection.

    Returns:
        str: The detected delimiter (typically ',' or '|').
    """
    sample = file_obj.read(sample_size)
    if isinstance(sample, bytes):
        sample = sample.decode("utf-8", errors="replace")

    # Reset file position
    file_obj.seek(0)

    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",|\t;")
        return dialect.delimiter
    except csv.Error:
        # If sniffing fails, check which delimiter appears more often
        comma_count = sample.count(",")
        pipe_count = sample.count("|")
        return "|" if pipe_count > comma_count else ","


def _check_record_widths(
    file_obj: typing.IO[bytes], delimiter: str, *, member: str, every_record: bool
) -> None:
    """Raise if a record of *file_obj* does not fit the header's columns.

    A record with a delimiter too many or too few has its later fields under the
    wrong columns, and a total of one column does not show it.

    The first record must not be wider than the header, because pandas then
    takes its first field as the index and moves every value one column to the
    left. pandas itself refuses a later record wider than the first.

    Args:
        file_obj: The delimited file. It is read and rewound.
        delimiter: Its delimiter.
        member: Its name, for the error.
        every_record: If True, every record must have as many fields as the
            header.

    Raises:
        ValueError: If a record does not fit.
    """
    text = io.TextIOWrapper(file_obj, encoding="utf-8", newline="")
    try:
        reader = csv.reader(text, delimiter=delimiter, quotechar='"')
        # A blank line is an empty record, which pandas skips.
        records = (record for record in reader if record)
        width = len(next(records, []))
        if every_record:
            bad_lines = [reader.line_num for record in records if len(record) != width]
        else:
            first = next(records, [])
            bad_lines = [reader.line_num] if len(first) > width else []
    finally:
        text.detach()
    file_obj.seek(0)
    if bad_lines:
        raise ValueError(
            f"{member}: the record at line {bad_lines[0]} does not have the {width} "
            f"fields of the header ({len(bad_lines)} such records found), so its "
            "values cannot be matched to columns. The OECD published the file this way."
        )


def _read_delimited(
    archive: zipfile.ZipFile, member: str, *, fixed_width: bool = False
) -> pd.DataFrame:
    """Read a delimited (csv/txt) zip *member*, detecting its delimiter.

    Args:
        archive: The open zip.
        member: The member's name.
        fixed_width: If True, refuse a file with a record whose field count is
            not the header's. Off by default, since the CRS 2024 file has a few
            short records.

    Raises:
        ValueError: If a record has more fields than the header, or another
            number with *fixed_width*.
    """
    with archive.open(member) as file_obj:
        delimiter = _detect_delimiter(file_obj)
        logger.info(f"Detected delimiter for {member}: '{delimiter}'")
        _check_record_widths(
            file_obj, delimiter, member=member, every_record=fixed_width
        )
        return pd.read_csv(
            file_obj,
            delimiter=delimiter,
            encoding="utf-8",
            quotechar='"',
            low_memory=False,
        )


def _open_zip(response_content: bytes | Path) -> zipfile.ZipFile:
    """Open a zip file from bytes or a file path."""
    if isinstance(response_content, bytes | bytearray):
        return zipfile.ZipFile(io.BytesIO(response_content))
    return zipfile.ZipFile(response_content)


def _iter_frames(response_content: bytes | Path) -> typing.Iterator[pd.DataFrame]:
    """Iterate over row groups in parquet files within a zip archive."""
    with _open_zip(response_content) as z:
        parquet_files = [n for n in z.namelist() if n.endswith(".parquet")]
        for file_name in parquet_files:
            logger.info(f"Streaming {file_name}")
            with z.open(file_name) as f:
                pf = pq.ParquetFile(f)
                for rg in range(pf.num_row_groups):
                    yield pf.read_row_group(rg).to_pandas()


def _iter_csv_chunks(
    response_content: bytes | Path,
    chunk_size: int = _CSV_ITERATOR_CHUNK_SIZE,
    *,
    fixed_width: bool = False,
) -> typing.Iterator[pd.DataFrame]:
    """Iterate over chunks of delimited (csv/txt) files within a zip archive.

    The delimited analog of `_iter_frames`'s row-group iteration: the annual
    CRS and CPA bulk files are pipe-delimited `.txt` inside a zip rather
    than parquet, so `as_iterator` needs a chunked path for them too.

    Deliberately *not* `pd.read_csv(..., chunksize=...)`: that parses each
    chunk independently, and pandas' per-chunk dtype inference can disagree
    with a whole-file parse of the same data (observed on real CRS data --
    a code column with a leading zero read as string over the whole file,
    but silently coerced to a float and losing the leading zero when one
    particular chunk of the same column looked purely numeric in
    isolation). Reading the member whole with the exact same call the eager
    (non-iterator) path makes, then slicing the result, means this
    iterator's chunks are the same parse, just handed out in pieces --
    guaranteed identical to the non-iterator read of the same file, which a
    true streaming parse can't promise. `as_iterator` bounds what the
    *caller* accumulates, not the cost of this read; for the
    multi-hundred-thousand-row annual CRS/CPA files this targets, the
    non-iterator path already pays for one whole-file parse.

    Args:
        response_content: Bytes or `Path` pointing to the zipped file.
        chunk_size: Rows per yielded `DataFrame`.
        fixed_width: As in `_read_delimited`.

    Yields:
        pd.DataFrame: One chunk per `chunk_size` rows, in member order.
    """
    with _open_zip(response_content) as z:
        csv_files = [
            name
            for name in z.namelist()
            if name.endswith(".txt") or name.endswith(".csv")
        ]
        for file_name in csv_files:
            logger.info(f"Streaming {file_name}")
            df = _read_delimited(z, file_name, fixed_width=fixed_width)
            for start in range(0, len(df), chunk_size):
                yield df.iloc[start : start + chunk_size].reset_index(drop=True)


def _safe_member_path(member_name: str, dest_dir: Path) -> Path | None:
    """Resolve a zip member name to a path inside `dest_dir`, or None if unsafe.

    Zip member names are attacker-controlled -- the archive could be a
    compromised OECD file or a redirect target that slipped the host
    allowlist. Joining a raw member name to a destination directory is a
    zip-slip / arbitrary-file-write: a `../../etc/cron.d/evil` entry
    traverses out of the destination, and an outright absolute entry like
    `/etc/cron.d/evil` is worse -- `Path(dest) / "/etc/cron.d/evil"`
    discards `dest` entirely, since pathlib evaluates the right operand's
    absoluteness first.

    Unlike flattening every member to its basename (this function's
    predecessor), this keeps the member's directory structure: two members
    with the same filename in different subdirectories, e.g.
    `a/data.parquet` and `b/data.parquet`, land at two different paths
    instead of the second silently overwriting the first. Every path
    *component* is checked instead -- an empty component, `.`, or `..`
    makes the whole member unsafe -- and the final resolved path is
    verified to still be inside `dest_dir` before ever being returned, as a
    defense-in-depth backstop against whatever the component check doesn't
    anticipate.

    Zip member names always use `/` as a separator regardless of platform
    (the zip spec requires it), so this parses with `PurePosixPath` rather
    than `Path` -- on Windows, `Path` would also treat a literal backslash
    in a malicious member name as a separator, which the zip format never
    intended.

    Args:
        member_name: A raw name from `ZipFile.namelist()`.
        dest_dir: The destination directory being extracted into.

    Returns:
        The resolved absolute path inside `dest_dir`, or `None` if the
        member name is unsafe (empty, absolute, contains a `.`/`..`
        component, or somehow still resolves outside `dest_dir`).
    """
    raw = PurePosixPath(member_name)
    if raw.is_absolute():
        return None

    parts = []
    for part in raw.parts:
        if not part or part in (".", ".."):
            return None
        parts.append(part)
    if not parts:
        return None

    dest_root = dest_dir.resolve()
    try:
        candidate = dest_root.joinpath(*parts).resolve()
    except (OSError, ValueError):
        return None
    if not candidate.is_relative_to(dest_root):
        return None
    return candidate


def _atomic_write(dest: Path, write_fn: typing.Callable[[Path], None]) -> None:
    """Write to `dest` atomically via a tmp-sibling then `Path.replace()`.

    The same pattern `CacheManager._fetch_and_cache` already uses for the
    raw cache download itself: `write_fn` writes the complete content to a
    host+pid-suffixed tmp sibling (so concurrent writers on a shared NFS
    mount can't collide), then a single `Path.replace()` swaps it into
    place. A disk-full or interrupted write leaves the tmp file truncated
    and `dest` untouched -- never a half-written file replacing a good one,
    and never a half-written file left masquerading as complete.

    Args:
        dest: Final destination path.
        write_fn: Callable that writes the complete content to the tmp path
            it is given (not `dest` itself).
    """
    tmp_path = Path(f"{dest}.tmp-{_HOSTNAME}-{os.getpid()}")
    try:
        write_fn(tmp_path)
        tmp_path.replace(dest)
    finally:
        tmp_path.unlink(missing_ok=True)


def download(
    version: str,
    dataflow_id: str,
    dataflow_version: str | None = None,
    start_year: int | None = None,
    end_year: int | None = None,
    filters: dict | None = None,
    pre_process: bool = True,
    dotstat_codes: bool = True,
) -> pd.DataFrame:
    """
    Download the data from the API.

    When the OECD's servers still answer with data from before its last load, that
    data is returned with a warning and is not cached, so the next call asks again.

    Args:
        version (str): The version of the data to download.
        dataflow_id (str): The dataflow id of the data to download.
        dataflow_version (str | None): The dataflow version to read. Defaults to the
            latest version with data.
        start_year (int): The start year of the data to download. Optional
        end_year (int): The end year of the data to download. Optional
        filters (dict): Optional filters to pass to the download.
        pre_process (bool): Whether to preprocess the data. Defaults to True.
        Preprocessing makes it comply with the .stat schema.
        dotstat_codes (bool): Whether to convert the donor codes to the .stat schema.

    Returns:
        pd.DataFrame: The DAC1 data.

    """
    # Load the translation schema from .stat  to the new explorer
    schema_translation = read_schema_translation(version=version)

    # Get a data types dictionary
    data_types = get_dtypes(schema=schema_translation)

    # Set read csv options
    df_options = {
        "na_values": ("_Z", "nan"),
        "keep_default_na": True,
        "dtype": data_types,
    }

    # Resolve the dataflow version and the key order of its data structure
    structure = resolve_dataflow(dataflow_id, dataflow_version)
    logger.info(f"Reading dataflow {dataflow_id} version {structure.version}.")

    # instantiate the query builder
    qb = QueryBuilder(
        dataflow_id=dataflow_id,
        dataflow_version=structure.version,
        dimensions=structure.dimensions,
    )

    # Define the version functions
    version_functions = {
        "dac1": {
            "filter_builder": qb.build_dac1_filter,
            "convert_func": convert_dac1_to_dotstat_codes,
        },
        "dac2a": {
            "filter_builder": qb.build_dac2_filter,
            "convert_func": convert_dac2_to_dotstat_codes,
        },
        "dac2b": {
            "filter_builder": qb.build_dac2_filter,
            "convert_func": convert_dac2b_to_dotstat_codes,
        },
        "multisystem": {
            "filter_builder": qb.build_multisystem_filter,
            "convert_func": convert_multisystem_to_dotstat_codes,
        },
        "crs": {
            "filter_builder": qb.build_crs_filter,
            "convert_func": convert_crs_to_dotstat_codes,
        },
        "cpa": {
            "filter_builder": qb.build_crs_filter,
            "convert_func": convert_crs_to_dotstat_codes,
        },
    }

    try:
        filter_builder = version_functions[version]["filter_builder"]
        convert_func = version_functions[version]["convert_func"]
    except KeyError:
        raise ValueError(
            f"Version must be one of {', '.join(list(version_functions))}."
        )

    # Optionally set filters
    if isinstance(filters, dict):
        filter_str = filter_builder(**filters)
        qb.set_filter(filter_str)

    # Get the url
    url = qb.set_time_period(
        start=start_year, end=end_year, data_loaded=structure.data_loaded
    ).build_query()

    # Check DataFrame cache first. The key includes the preprocessing params and
    # when the OECD loaded the data, so data it replaces under the same version
    # is read again.
    df_cache = dataframe_cache()
    cached_df = df_cache.get(
        dataflow_id=dataflow_id,
        dataflow_version=structure.version,
        url=url,
        pre_process=pre_process,
        dotstat_codes=dotstat_codes,
        data_loaded=structure.data_loaded,
    )

    if cached_df is not None:
        logger.info("Data loaded from DataFrame cache.")
        return cached_df

    # Cache miss - fetch from API (HTTP layer may still cache)
    is_current = True
    try:
        df = api_response_to_df(
            url=url, read_csv_options=df_options, newer_than=structure.data_loaded
        )
    except UnconfirmedAnswerError as old_copy:
        is_current = False
        if sdmx_rest_host(dataflow_id) == PUBLIC_REST_HOST:
            advice = "Try again in two hours."
        elif ends_on_a_date(end_year):
            advice = "Try again later, or end the query with a year, not a date."
        else:
            advice = "Try again later."
        logger.warning(
            f"The OECD loaded new data for {dataflow_id} version {structure.version} "
            f"at {structure.data_loaded:%Y-%m-%d %H:%M} UTC, but its servers still "
            "answer this query with data from before then. That older data is "
            f"returned and not cached. {advice}"
        )
        response = typing.cast(requests.Response, old_copy.response)
        df = _csv_to_df(response.text, df_options)

    # Preprocess the data
    if pre_process:
        df = preprocess(df=df, schema_translation=schema_translation)
        if dotstat_codes:
            df = convert_func(df)
    elif dotstat_codes:
        raise ValueError("Cannot convert to dotstat codes without preprocessing.")

    if not is_current:
        return df

    # Cache the processed DataFrame
    df_cache.set(
        df=df,
        dataflow_id=dataflow_id,
        dataflow_version=structure.version,
        url=url,
        pre_process=pre_process,
        dotstat_codes=dotstat_codes,
        data_loaded=structure.data_loaded,
    )

    logger.info("Data processed and cached.")
    return df


def _save_or_return_parquet_files_from_content(
    response_content: bytes | Path,
    save_to_path: Path | str | None = None,
    *,
    as_iterator: bool = False,
    fixed_width: bool = False,
) -> list[pd.DataFrame] | None | typing.Iterator[pd.DataFrame]:
    """Extract parquet, csv, or txt files from a zip archive.

    If `save_to_path` is provided the files are extracted and written
    to disk. Otherwise the contents are returned either as a list of
    `DataFrame` objects or, when `as_iterator` is `True`, as an iterator --
    one `DataFrame` per row group for parquet, or one per
    `_CSV_ITERATOR_CHUNK_SIZE` rows for csv/txt.

    The function auto-detects whether the zip contains parquet, csv, or txt files.
    CSV/txt files have their delimiter auto-detected (comma, pipe, tab, etc.) and
    are converted to parquet when saving.

    Args:
        response_content: Bytes or `Path` pointing to the zipped file.
        save_to_path: Optional path to save the files to.
        as_iterator: When `True` return an iterator that yields `DataFrame`
            chunks instead of a single combined `DataFrame`. Defaults to
            ``False``.
        fixed_width: As in `_read_delimited`. Ignored for parquet members.

    Returns:
        list[pd.DataFrame] | Iterator[pd.DataFrame] | None
    """

    _reject_url_save_path(save_to_path, name="save_to_path")
    save_to_path = Path(save_to_path).expanduser().resolve() if save_to_path else None

    with _open_zip(response_content=response_content) as z:
        parquet_files = [name for name in z.namelist() if name.endswith(".parquet")]
        csv_files = [
            name
            for name in z.namelist()
            if name.endswith(".txt") or name.endswith(".csv")
        ]

        # Determine which file type we're dealing with
        if parquet_files:
            if save_to_path:
                save_to_path.mkdir(parents=True, exist_ok=True)
                written_paths: set[str] = set()
                for file_name in parquet_files:
                    dest_path = _safe_member_path(file_name, save_to_path)
                    if dest_path is None:
                        logger.warning(
                            f"Skipping unsafe zip member name: {file_name!r}"
                        )
                        continue
                    # Path.__eq__ is case-sensitive regardless of the underlying
                    # filesystem, but APFS (macOS) and NTFS (Windows) are
                    # case-insensitive -- "A/data.parquet" and "a/data.parquet"
                    # are two different Paths that are the same file there.
                    # Casefold the *tracking key* only; dest_path itself, used
                    # for the actual write below, keeps its original case.
                    tracking_key = str(dest_path).casefold()
                    if tracking_key in written_paths:
                        raise ValueError(
                            f"Zip member {file_name!r} resolves to a destination "
                            f"path already used by another member: {dest_path}"
                        )
                    written_paths.add(tracking_key)
                    dest_path.parent.mkdir(parents=True, exist_ok=True)
                    logger.info(f"Saving {dest_path.relative_to(save_to_path)}")

                    def _write_member(tmp_path: Path, *, _fn: str = file_name) -> None:
                        with z.open(_fn) as f_in, tmp_path.open("wb") as f_out:
                            shutil.copyfileobj(f_in, f_out, length=1024 * 1024)

                    _atomic_write(dest_path, _write_member)
                return None

            if as_iterator:
                # Return a generator over row groups
                return _iter_frames(response_content=response_content)

            logger.info(f"Reading {len(parquet_files)} parquet files.")
            return [pd.read_parquet(z.open(file)) for file in parquet_files]

        elif csv_files:
            if as_iterator:
                return _iter_csv_chunks(
                    response_content=response_content, fixed_width=fixed_width
                )

            if save_to_path:
                save_to_path.mkdir(parents=True, exist_ok=True)
                written_paths = set()
                for file_name in csv_files:
                    dest_path = _safe_member_path(file_name, save_to_path)
                    if dest_path is None:
                        logger.warning(
                            f"Skipping unsafe zip member name: {file_name!r}"
                        )
                        continue
                    clean_name = (
                        dest_path.name.replace(".txt", ".parquet")
                        .replace(".csv", ".parquet")
                        .lower()
                        .replace(" ", "_")
                    )
                    dest_path = dest_path.with_name(clean_name)
                    tracking_key = str(dest_path).casefold()
                    if tracking_key in written_paths:
                        raise ValueError(
                            f"Zip member {file_name!r} resolves to a destination "
                            f"path already used by another member: {dest_path}"
                        )
                    written_paths.add(tracking_key)
                    dest_path.parent.mkdir(parents=True, exist_ok=True)
                    logger.info(f"Saving {dest_path.relative_to(save_to_path)}")
                    df = _read_delimited(z, file_name, fixed_width=fixed_width)
                    _atomic_write(dest_path, lambda tmp, _df=df: _df.to_parquet(tmp))
                return None

            logger.info(f"Reading {len(csv_files)} csv/txt files.")
            return [
                _read_delimited(z, file_name, fixed_width=fixed_width)
                for file_name in csv_files
            ]

        else:
            raise ValueError("No parquet, csv, or txt files found in the zip archive.")


def _save_or_return_bare_parquet(
    parquet_path: Path,
    url: str,
    save_to_path: Path | str | None = None,
    *,
    as_iterator: bool = False,
) -> list[pd.DataFrame] | None | typing.Iterator[pd.DataFrame]:
    """Extract a bare (non-zipped) parquet file's contents.

    Mirrors `_save_or_return_parquet_files_from_content`'s three modes, but
    for a payload that IS the parquet file rather than a zip containing one.
    There is exactly one "member" here, so it's named after the URL rather
    than a zip entry.

    Args:
        parquet_path: Path to the downloaded bare-parquet payload.
        url: The URL the payload was fetched from. Used only to name the
            file when `save_to_path` is given.
        save_to_path: Optional directory to copy the parquet file into,
            matching the zip path's directory semantics (`save_to_path` is
            always a directory in this API, never a target filename).
        as_iterator: When `True` return an iterator yielding one `DataFrame`
            per row group instead of a single `DataFrame`.

    Returns:
        list[pd.DataFrame] | Iterator[pd.DataFrame] | None
    """
    dest_name = Path(urlsplit(url).path).name or f"{parquet_path.name}.parquet"

    _reject_url_save_path(save_to_path, name="save_to_path")
    if save_to_path:
        dest_dir = Path(save_to_path).expanduser().resolve()
        dest_dir.mkdir(parents=True, exist_ok=True)
        logger.info(f"Saving {dest_name}")

        def _copy_bare_parquet(tmp_path: Path) -> None:
            shutil.copyfile(parquet_path, tmp_path)

        _atomic_write(dest_dir / dest_name, _copy_bare_parquet)
        return None

    if as_iterator:
        logger.info(f"Streaming {dest_name}")
        pf = pq.ParquetFile(parquet_path)

        def _iter_row_groups() -> typing.Iterator[pd.DataFrame]:
            # try/finally, so that `pf` closes on the error path as well as
            # on normal exhaustion. Mid-iteration corruption is caught by
            # `_wrap_iterator_corruption`, which evicts and unlinks
            # `parquet_path`; leaving the handle open there races the
            # eviction, which POSIX tolerates but Windows refuses.
            try:
                for rg in range(pf.num_row_groups):
                    yield pf.read_row_group(rg).to_pandas()
            finally:
                pf.close()

        return _iter_row_groups()

    logger.info(f"Reading {dest_name}")
    return [pd.read_parquet(parquet_path)]


def _save_or_return_excel_files_from_content(
    response_content: bytes,
    save_to_path: Path | str | None = None,
) -> pd.DataFrame | None:
    """
    Extract exactly one Excel file from a zip archive in the response content.

    Args:
        response_content (bytes): Raw content from a requests.Response.
        save_to_path (Path | str | None): If provided, saves the file to this path.

    Returns:
        pd.DataFrame | None: The extracted DataFrame if not saving, else None.
    """
    _reject_url_save_path(save_to_path, name="save_to_path")
    save_to_path = Path(save_to_path).expanduser().resolve() if save_to_path else None

    with zipfile.ZipFile(io.BytesIO(response_content)) as z:
        excel_files = [
            info.filename
            for info in z.infolist()
            if info.filename.endswith(".xlsx")
            and not info.filename.startswith("__MACOSX/")
            and not info.filename.split("/")[-1].startswith("._")
            and not info.is_dir()
        ]

        if len(excel_files) != 1:
            raise ValueError(
                f"Expected exactly 1 Excel file, found {len(excel_files)}: {excel_files}"
            )

        excel_file = excel_files[0]
        df = pd.read_excel(z.open(excel_file), sheet_name=f"GCDF_{AIDDATA_VERSION}")

        if save_to_path:
            save_to_path.mkdir(parents=True, exist_ok=True)
            output_file = save_to_path / Path(excel_file).with_suffix(".parquet").name
            logger.info(f"Saving {excel_file} as parquet to {output_file}")
            df = df.astype(
                {
                    "AidData Parent ID": "string[pyarrow]",
                    "Contact Position": "string[pyarrow]",
                }
            )
            df.to_parquet(output_file)
            return None

        return df


def _address_past_edge(url: str, stamp: str) -> str:
    """Return the address to request for *url*, with *stamp* if it is a bulk file's.

    The stamp goes in a ``refresh`` parameter. A URL on another host is returned
    unchanged, as is any URL when *stamp* is empty.
    """
    parts = urlsplit(url)
    if not stamp or parts.hostname != _BULK_FILE_HOST:
        return url
    refresh = f"refresh={stamp}"
    query = f"{parts.query}&{refresh}" if parts.query else refresh
    return urlunsplit(parts._replace(query=query))


def _without_stamp(text: str, stamp: str) -> str:
    """Return *text* with the parameter `_address_past_edge` adds taken out."""
    return re.sub(rf"[?&]refresh={stamp}(?![\d&])", "", text) if stamp else text


def _split_stamp(address: str) -> tuple[str, str]:
    """Return the URL and the stamp `_address_past_edge` made *address* from.

    The stamp is empty when *address* carries none.
    """
    match = re.search(r"[?&]refresh=(\d{10}(?:\d{4})?)$", address)
    if match is None or urlsplit(address).hostname != _BULK_FILE_HOST:
        return address, ""
    return address[: match.start()], match[1]


def _get_with_validated_redirects(
    session: requests.Session,
    url: str,
    headers: dict,
    *,
    timeout: tuple[int, int],
    validate: typing.Callable[[str], None] = _validate_allowed_host,
    rate_limit: bool = True,
    stamp: str = "",
) -> requests.Response:
    """Stream-GET *url*, following redirects manually and re-validating each hop.

    ``requests`` follows redirects transparently by default -- so an
    allowlisted URL that server-side-redirects elsewhere would be followed
    without `_validate_allowed_host` ever seeing the new target, silently
    turning the allowlist into a first-hop-only check. Each hop here is
    validated *before* being followed; a hop that fails validation, or a
    chain that exceeds `_MAX_REDIRECT_HOPS`, raises rather than handing back
    a response to stream from.

    Callers wait on `API_RATE_LIMITER` once before calling this helper, which
    covers the first hop. Each extra hop a redirect chain adds takes its own
    rate-limiter slot, unless *rate_limit* is False.

    Args:
        session: The session to issue the request(s) through.
        url: The URL to fetch.
        headers: Headers to send with every hop.
        timeout: (connect, read) timeout passed to every hop.
        validate: Raises ``ValueError`` for a URL that must not be fetched.
            Applied to the first URL and every redirect hop. Defaults to the
            OECD allowlist, `_validate_allowed_host`.
        rate_limit: Whether extra hops wait on `API_RATE_LIMITER`, which
            paces requests to OECD. A request to another host passes False.
        stamp: Added to the address of every hop on OECD's bulk-file host, to
            get past its edge cache. Errors name the address without it.

    Returns:
        requests.Response: The terminal (non-redirect) response, still open
            for streaming.

    Raises:
        ValueError: If a hop's URL fails *validate*.
        BulkDownloadHTTPError: If a redirect carries no ``Location`` header,
            or the chain exceeds `_MAX_REDIRECT_HOPS`.
    """
    for hop in range(_MAX_REDIRECT_HOPS + 1):
        if hop > 0 and rate_limit:
            API_RATE_LIMITER.wait()
        validate(url)
        try:
            response = session.get(
                _address_past_edge(url, stamp),
                headers=headers,
                stream=True,
                timeout=timeout,
                allow_redirects=False,
            )
        except requests.RequestException as error:
            error.args = (_without_stamp(str(error), stamp),)
            raise
        if not (300 <= response.status_code < 400):
            return response

        location = response.headers.get("Location")
        response.close()
        if not location:
            raise BulkDownloadHTTPError(
                status_code=response.status_code,
                url=url,
                body="Redirect response carried no Location header.",
            )
        if hop == _MAX_REDIRECT_HOPS:
            raise BulkDownloadHTTPError(
                status_code=response.status_code,
                url=url,
                body=f"Exceeded {_MAX_REDIRECT_HOPS} redirect hops.",
            )
        url = _without_stamp(urljoin(url, location), stamp)

    raise AssertionError("unreachable: loop above always returns or raises")


def _check_truncated(
    headers: typing.Mapping[str, str], bytes_written: int
) -> str | None:
    """Compare bytes actually written against the response's `Content-Length`.

    Truncation is the dominant real-world corruption mode for a large
    streamed download (a dropped connection mid-transfer), and this check
    is O(1) against headers already in hand -- far cheaper than deep-scanning
    the payload, and it catches the failure right where it happened instead
    of leaving it for `validate_payload_or_raise` to discover later.

    Skips the check (returns `None`) rather than false-positive when:
    - `Content-Length` is absent (some hosts don't send one), or
    - the response is `Content-Encoding`-compressed -- the header would be
      the *compressed* size, but `requests` transparently decompresses what
      `iter_content` hands back, so `bytes_written` counts decompressed
      bytes and the two are never comparable, or
    - `Content-Length` isn't a parseable integer.

    Args:
        headers: The response headers.
        bytes_written: Bytes actually written to disk this attempt.

    Returns:
        A human-readable description of the mismatch if truncated, else
        `None`.
    """
    if headers.get("Content-Encoding"):
        return None

    content_length = headers.get("Content-Length")
    if content_length is None:
        return None

    try:
        expected = int(content_length)
    except ValueError:
        return None

    if bytes_written != expected:
        return f"wrote {bytes_written} bytes, expected {expected} (Content-Length)"
    return None


def _get_header_case_insensitively(
    headers: typing.Mapping[str, str], name: str
) -> str | None:
    """Return a response header regardless of how its name was cased."""
    expected = name.casefold()
    for key, value in headers.items():
        if key.casefold() == expected:
            return value
    return None


def _get_bounded_response_body_preview(response: requests.Response) -> str:
    """Return a bounded decoded preview from a streamed response.

    Reading ``response.text`` would buffer the whole response, so this helper
    reads one small chunk. A transport error while reading the optional preview
    returns an empty string.
    """
    try:
        chunk = next(
            response.iter_content(chunk_size=_BULK_DOWNLOAD_ERROR_PREVIEW_BYTES),
            b"",
        )
    except _TRANSIENT_STREAM_EXCEPTIONS:
        # The HTTP status and challenge marker are already known. Preserve
        # that result when the optional diagnostic read fails.
        return ""
    return chunk[:_BULK_DOWNLOAD_ERROR_PREVIEW_BYTES].decode(
        response.encoding or "utf-8", errors="replace"
    )


def _classify_bulk_download_response(
    response: requests.Response, *, url: str, include_body_preview: bool = True
) -> BulkDownloadHTTPError | None:
    """Return an exception for an unusable bulk-download response.

    Classify a Cloudflare challenge before HTTP status because its marker can
    accompany a response with any status.

    `include_body_preview` controls whether an error carries a bounded body
    preview. When `False`, the body is never read and the exception's `body`
    is empty. A caller that never logs the preview pays nothing for a server
    that sends error headers and then stalls the body.
    """
    status_code = response.status_code
    if status_code is None:
        raise RuntimeError("Bulk download response has no HTTP status code.")

    def _preview() -> str:
        return (
            _get_bounded_response_body_preview(response) if include_body_preview else ""
        )

    challenge = _get_header_case_insensitively(response.headers, "cf-mitigated")
    if challenge is not None and challenge.casefold() == "challenge":
        return BulkDownloadChallengeError(
            status_code=status_code,
            url=url,
            body=_preview(),
            cf_ray=_get_header_case_insensitively(response.headers, "cf-ray"),
        )
    if not 200 <= status_code <= 299:
        return BulkDownloadHTTPError(
            status_code=status_code,
            url=url,
            body=_preview(),
            retry_after=_parse_retry_after(
                _get_header_case_insensitively(response.headers, "Retry-After")
            ),
        )
    return None


def _parse_retry_after(value: str | None) -> float | None:
    """Read a ``Retry-After`` header as seconds to wait.

    The header holds either a delay in seconds or an HTTP date. A date in the
    past reads as zero. A missing or unparsable header reads as ``None``.
    """
    if value is None:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max((when - datetime.now(UTC)).total_seconds(), 0.0)


def _throttle_wait(error: BulkDownloadHTTPError) -> float | None:
    """Seconds to wait before retrying *error*, or ``None`` to raise it now."""
    if (
        isinstance(error, BulkDownloadChallengeError)
        or error.status_code not in _THROTTLE_STATUS_CODES
        or error.retry_after is None
        or error.retry_after > _MAX_RETRY_AFTER_SECONDS
    ):
        return None
    return error.retry_after


def _stream_to_file(
    url: str,
    headers: dict,
    path: Path,
    *,
    validate: typing.Callable[[str], None] = _validate_allowed_host,
    rate_limit: bool = True,
    verify: typing.Callable[[int, str], None] | None = None,
    stamp: str | None = None,
) -> Delivery | None:
    """Stream a URL to the given file path and return the response's validator.

    Uses the shared bulk-stream session, browser-like compatibility headers,
    and a 10-second connect / 60-second read timeout. An interactive Cloudflare
    challenge raises ``BulkDownloadChallengeError``.

    The initial URL and every redirect are checked by *validate*, which
    defaults to the OECD host allowlist. This also protects URLs passed
    directly to ``bulk_download_parquet(url=...)``. A mirror fetch passes the
    mirror's own validator.

    Retries truncated transfers and the errors in
    ``_TRANSIENT_STREAM_EXCEPTIONS`` up to
    ``len(_STREAM_RETRY_BACKOFF_SECONDS)`` times with that backoff. A 429 or
    503 response whose ``Retry-After`` asks for at most
    ``_MAX_RETRY_AFTER_SECONDS`` is retried after that wait, within the same
    retry budget. Every other HTTP error and every Cloudflare challenge raises
    after one response, as does a throttling response that is out of retries
    or asks for a longer wait. ``BulkDownloadHTTPError.retry_after`` carries
    the requested wait. ``bulk_download_parquet`` refreshes annotation
    metadata once after a 404 because that status can identify a stale
    annotation. Other HTTP errors and challenges leave the annotation cache
    untouched. Permanent request-format errors, such as ``MissingSchema``,
    also propagate on the first attempt. Each attempt reopens ``path`` with
    ``wb`` and, when *rate_limit* is True, calls ``API_RATE_LIMITER.wait()``,
    which paces requests to OECD. A mirror fetch passes False.

    *verify*, when given, is called once a transfer is complete with the
    number of bytes written and their SHA-256 in lowercase hex, computed
    while the bytes are written. What it raises propagates and is not
    retried.

    *stamp* is added to the address of a file on OECD's bulk-file host, so that
    its edge cache cannot answer with a file OECD has replaced. It defaults to
    the hour (`edge_stamp`). An empty one asks for *url* itself. Logs and errors
    name *url*.

    Returns:
        A `Delivery` with the ``_response_validator`` of the response whose
        bytes were kept and that response's Last-Modified header, so a cache
        records the version and publication date of the bytes it holds.
        ``None`` when the response carried no validator.
    """
    request_headers = {**DEFAULT_HEADERS, **headers}
    session = _get_bulk_stream_session()
    stamp = edge_stamp() if stamp is None else stamp
    max_attempts = len(_STREAM_RETRY_BACKOFF_SECONDS) + 1

    for attempt in range(1, max_attempts + 1):
        logger.info(f"Streaming download from {url} (attempt {attempt}/{max_attempts})")
        if rate_limit:
            API_RATE_LIMITER.wait()
        is_last_attempt = attempt == max_attempts
        wait: float = (
            0 if is_last_attempt else _STREAM_RETRY_BACKOFF_SECONDS[attempt - 1]
        )
        try:
            with _get_with_validated_redirects(
                session,
                url,
                request_headers,
                timeout=(10, 60),
                validate=validate,
                rate_limit=rate_limit,
                stamp=stamp,
            ) as r:
                response_error = _classify_bulk_download_response(r, url=url)
                if response_error is not None:
                    throttle_wait = _throttle_wait(response_error)
                    if throttle_wait is None or is_last_attempt:
                        raise response_error
                    logger.info(
                        f"HTTP {response_error.status_code} from {url}; retrying "
                        f"after the requested {throttle_wait:.0f} s."
                    )
                    wait = throttle_wait
                else:
                    bytes_written = 0
                    digest = hashlib.sha256() if verify is not None else None
                    with path.open("wb") as f:
                        for chunk in r.iter_content(chunk_size=8192):
                            if chunk:
                                f.write(chunk)
                                bytes_written += len(chunk)
                                if digest is not None:
                                    digest.update(chunk)

                    truncation = _check_truncated(r.headers, bytes_written)
                    if truncation is None:
                        if verify is not None and digest is not None:
                            verify(bytes_written, digest.hexdigest())
                        validator = _response_validator(r.headers)
                        if validator is None:
                            return None
                        return Delivery(*validator, r.headers.get("Last-Modified"))
                    if is_last_attempt:
                        raise BulkDownloadHTTPError(
                            status_code=r.status_code,
                            url=url,
                            body=f"Truncated download: {truncation}.",
                        )
                    logger.debug(
                        f"Truncated download from {url} on attempt "
                        f"{attempt}/{max_attempts}: {truncation}; retrying."
                    )
        except _TRANSIENT_STREAM_EXCEPTIONS:
            if is_last_attempt:
                raise
            logger.debug(
                f"Transport error streaming {url} on attempt {attempt}/"
                f"{max_attempts}; retrying."
            )

        time.sleep(wait)


def _write_to_tempfile[T](write: typing.Callable[[Path], T]) -> tuple[Path, T]:
    """Call *write* on a new temporary file and return the file with what *write* returned.

    When *write* raises, the partial temp file is removed so callers don't
    have to track a partial download to clean up.
    """
    fd, name = tempfile.mkstemp()
    os.close(fd)
    path = Path(name)
    try:
        written = write(path)
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    return path, written


def _drain_then_unlink(
    iterable: typing.Iterable[pd.DataFrame], path: Path
) -> typing.Iterator[pd.DataFrame]:
    """Wrap an iterable so the source temp file is deleted on completion or close.

    Cleanup runs on normal exhaustion, on caller-side exceptions during
    iteration, and on generator close (CPython guarantees close() during
    garbage collection of the wrapping generator).
    """
    try:
        yield from iterable
    finally:
        path.unlink(missing_ok=True)


def _wrap_iterator_corruption(
    iterable: typing.Iterable[pd.DataFrame],
    *,
    path: Path,
    manager: typing.Any,  # CacheManager | None — typed loosely to avoid an import cycle here
    url_key: str,
    corrupt_exceptions: tuple[type[Exception], ...],
) -> typing.Iterator[pd.DataFrame]:
    """Wrap a lazy chunk iterator so mid-iteration corruption reaches eviction.

    `as_iterator=True` hands the caller a generator, not already-read data:
    constructing `_iter_frames`/`_iter_csv_chunks`/the bare-parquet
    row-group generator runs none of their body. So the try/except in
    `_consume_bulk_zip`/`_consume_bare_parquet` that wraps *constructing*
    that generator never sees a corruption that only surfaces once the
    caller actually starts pulling chunks -- by the time that happens, the
    try/except has long since returned. This re-homes the same conversion
    (raw exception -> `BulkPayloadCorruptError`, cache entry cleared) around
    the iteration itself, one shared implementation for every lazy path
    (zip-embedded parquet, zip-embedded delimited, bare parquet) rather than
    duplicating it per format.

    Args:
        iterable: The raw per-format generator (`_iter_frames`,
            `_iter_csv_chunks`, or the bare-parquet row-group generator).
        path: The cached or temp file backing `iterable`.
        manager: The `CacheManager` if `use_raw_cache=True`, else `None`.
        url_key: The manifest key to clear on corruption.
        corrupt_exceptions: Exception types that mean "the payload is
            corrupt," specific to the container/format this iterable reads.

    Yields:
        pd.DataFrame: Each chunk from `iterable`, unchanged.

    Raises:
        BulkPayloadCorruptError: If `iterable` raises one of
            `corrupt_exceptions` mid-iteration. The cache entry (or, for
            `use_raw_cache=False`, the file at `path`) is removed first.
    """
    try:
        yield from iterable
    except corrupt_exceptions as e:
        if manager is not None:
            manager.discard(url_key)
        else:
            path.unlink(missing_ok=True)
        raise BulkPayloadCorruptError(
            path, reason=f"{type(e).__name__} raised mid-iteration: {e}"
        ) from e


def _consume_bare_parquet(
    *,
    parquet_path: Path,
    url: str,
    save_to_path: Path | str | None,
    as_iterator: bool,
    use_raw_cache: bool,
    manager: typing.Any,  # CacheManager | None — typed loosely to avoid an import cycle here
    url_key: str,
) -> pd.DataFrame | None | typing.Iterator[pd.DataFrame]:
    """Bare-parquet analog of `_consume_bulk_zip`; same cleanup contract.

    `validate_payload_or_raise` already checked the footer before this runs,
    but footer-only validation is cheap specifically because it does *not*
    walk the file, so mid-file corruption (which a zip CRC walk would catch)
    surfaces here instead, at read time. The parquet analog of
    `zipfile.BadZipFile` is `pyarrow.ArrowInvalid`, with a plain `OSError`
    alongside it for a footer that points at a truncated file.
    """
    try:
        files = _save_or_return_bare_parquet(
            parquet_path=parquet_path,
            url=url,
            save_to_path=save_to_path,
            as_iterator=as_iterator,
        )
    except _BARE_PARQUET_ITERATOR_CORRUPT_EXCEPTIONS as e:
        # Reached by the eager (non-iterator) `pd.read_parquet` read, and by
        # a `pq.ParquetFile` construction failure in the as_iterator setup
        # above, before `_iter_row_groups`'s own try/finally is ever
        # entered. Neither leaves us an object to `.close()`: the open file
        # is referenced only via this except block's traceback for as long
        # as `e` is alive, which POSIX doesn't mind but Windows does.
        # Dropping the traceback releases it before we touch the file.
        e.__traceback__ = None
        if manager is not None:
            manager.discard(url_key)
        else:
            parquet_path.unlink(missing_ok=True)
        raise BulkPayloadCorruptError(
            parquet_path,
            reason=f"{type(e).__name__} raised when reading parquet: {e}",
        ) from e
    except BaseException as e:
        if not use_raw_cache:
            # Same traceback-retention hazard as above, for whatever
            # exception type falls through the corruption-specific branch.
            e.__traceback__ = None
            parquet_path.unlink(missing_ok=True)
        raise

    if as_iterator:
        if files is None:
            if not use_raw_cache:
                parquet_path.unlink(missing_ok=True)
            return None
        # `files` is a lazy generator here (row groups aren't read until
        # iterated), so corruption that the try/except above can't see --
        # it only runs synchronously at construction -- is caught here instead.
        wrapped = _wrap_iterator_corruption(
            files,
            path=parquet_path,
            manager=manager,
            url_key=url_key,
            corrupt_exceptions=_BARE_PARQUET_ITERATOR_CORRUPT_EXCEPTIONS,
        )
        if not use_raw_cache:
            return _drain_then_unlink(wrapped, parquet_path)
        return wrapped

    if not use_raw_cache:
        parquet_path.unlink(missing_ok=True)

    if files:
        combined_df = pd.concat(files, ignore_index=True)
        logger.info("File downloaded / retrieved correctly.")
        return combined_df

    return None


def _consume_bulk_zip(
    *,
    zip_path: Path,
    url: str,
    save_to_path: Path | str | None,
    as_iterator: bool,
    use_raw_cache: bool,
    manager: typing.Any,  # CacheManager | None — typed loosely to avoid an import cycle here
    url_key: str,
    fixed_width: bool = False,
) -> pd.DataFrame | None | typing.Iterator[pd.DataFrame]:
    """Run extraction with cleanup tied to the no-cache temp file lifecycle.

    Dispatches on magic bytes first: `CRS.parquet` / `CRS-reduced.parquet`
    are served bare (`PAR1`), not zipped, unlike every other bulk file. The
    bare-parquet path is delegated to `_consume_bare_parquet`, which mirrors
    this function's cleanup contract exactly.

    For the zip path: three exit paths leak the temp file unless they're
    handled explicitly -- BadZipFile, any other extraction error, and the
    lazy-iterator early return. This helper covers all three.
    """
    with zip_path.open("rb") as f:
        magic = f.read(4)
    if magic == _PARQUET_MAGIC:
        return _consume_bare_parquet(
            parquet_path=zip_path,
            url=url,
            save_to_path=save_to_path,
            as_iterator=as_iterator,
            use_raw_cache=use_raw_cache,
            manager=manager,
            url_key=url_key,
        )

    try:
        files = _save_or_return_parquet_files_from_content(
            response_content=zip_path,
            save_to_path=save_to_path,
            as_iterator=as_iterator,
            fixed_width=fixed_width,
        )
    except zipfile.BadZipFile:
        if manager is not None:
            manager.discard(url_key)
        else:
            zip_path.unlink(missing_ok=True)
        raise BulkPayloadCorruptError(
            zip_path,
            reason="zipfile.BadZipFile raised when reading members",
        )
    except BaseException:
        if not use_raw_cache:
            zip_path.unlink(missing_ok=True)
        raise

    if as_iterator:
        if files is None:
            # save_to_path was provided; files were written to disk and there
            # is no iteration to wrap. Clean up immediately.
            if not use_raw_cache:
                zip_path.unlink(missing_ok=True)
            return None
        # Iterator construction is lazy -- a corrupt member (bad CRC, or
        # invalid parquet/delimited content) surfaces only once the caller
        # actually pulls chunks, which the try/except above can't see.
        wrapped = _wrap_iterator_corruption(
            files,
            path=zip_path,
            manager=manager,
            url_key=url_key,
            corrupt_exceptions=_ZIP_ITERATOR_CORRUPT_EXCEPTIONS,
        )
        # For the no-cache path, defer unlink until the wrapping generator
        # completes or is closed (CPython guarantees close() on garbage
        # collection).
        if not use_raw_cache:
            return _drain_then_unlink(wrapped, zip_path)
        return wrapped

    if not use_raw_cache:
        zip_path.unlink(missing_ok=True)

    if files:
        combined_df = pd.concat(files, ignore_index=True)
        logger.info("File downloaded / retrieved correctly.")
        return combined_df

    return None


@dataclass(frozen=True, slots=True)
class BulkProbe:
    """What `_probe_bulk_file` learnt about a bulk file.

    Attributes:
        validator: ``(token, kind)`` from the file host's ETag, else its
            Last-Modified, or None when the probe got neither.
        refused: True when the host refused the client with a Cloudflare
            challenge, a 403 or a 429 (`_refused`). Only then may the
            bulk-file mirror stand in for the host's token.
        last_modified: The raw ``Last-Modified`` header of the probe's
            response, or None when it carried none or the probe failed.
        label_release: The release id of the annotation label the URL was
            resolved from, as `_resolve_and_probe_bulk_file` read it, or
            None. Used only to warn when the bulk-file mirror's copy is of
            an older release (`warn_if_mirror_lags`).
        stamp: The stamp on the address the probe asked for. The download asks
            for the same one, so both see the same file. None when there was no
            probe, and the download then uses the hour.
    """

    validator: tuple[str, TokenKind] | None
    refused: bool = False
    last_modified: str | None = None
    label_release: str | None = None
    stamp: str | None = None

    @property
    def token(self) -> str | None:
        """The validator's token, or None."""
        return None if self.validator is None else self.validator[0]


def bulk_download_parquet(
    url: str | None = None,
    save_to_path: Path | str | None = None,
    is_txt: bool | None = None,
    *,
    file_id: str | None = None,
    flow_url: str | None = None,
    label: str | None = None,
    latest_flow: float | None = None,
    version: str | None = None,
    as_iterator: bool = False,
    use_raw_cache: bool = True,
    offline: bool = False,
) -> pd.DataFrame | None | typing.Iterator[pd.DataFrame]:
    """Download data from the OECD bulk file download service.

    Certain data files are available as a bulk download. This function
    downloads the file (a zip, or a bare parquet file for CRS.parquet /
    CRS-reduced.parquet) and returns a single DataFrame. The container
    format and, for zips, the member file type (parquet, csv, or txt) are
    both auto-detected.

    Args:
        url: The full URL of the file to download, as resolved by
            `get_bulk_file_url` or `get_bulk_file_url_with_version`.
        save_to_path: The path to save the file to. Optional.
            If not provided, the contents are returned.
        is_txt: Deprecated. File type is now auto-detected.
            This parameter is ignored and will be removed in a future version.
        file_id: Deprecated. OECD bulk-download annotations now carry full
            URLs rather than file IDs, so a value passed here is treated as
            a URL. Kept so existing two-step user code (an ID/URL obtained
            from one of the `get_full_*_id` helpers, then passed here) keeps
            working. Use `url` instead.
        flow_url: The dataflow URL the annotation was resolved from, e.g.
            `CRS_FLOW_URL`. Optional, but required (along with `label`) for
            the stale-annotation recovery below.
        label: The EXT_RESOURCE annotation label `url` was resolved from,
            e.g. `"CRS-Parquet"`. Optional, but required (along with
            `flow_url`) for the stale-annotation recovery below.
        latest_flow: An explicit starting dataflow version to pass through
            to `get_bulk_file_url_with_version` if a re-resolve is needed.
            Optional.
        version: The cache-invalidation token for `url`, as returned by
            `get_bulk_file_url_with_version` (the file host's ETag, else
            Last-Modified). Threaded straight into
            `CacheEntry.version`, so a republish forces a refetch even
            though the resolved URL itself is now permanently stable and
            the cache key, derived from the URL, alone can no longer tell a
            republish apart from a genuine cache hit. `None` (the default)
            means invalidation falls back to the cache's TTL alone -- the
            same behavior as before this parameter existed.
        as_iterator: When ``True`` return an iterator over ``DataFrame``
            chunks instead of a single ``DataFrame``. Useful for large files.
            One chunk per row group for parquet, or per
            `_CSV_ITERATOR_CHUNK_SIZE` rows for the delimited (csv/txt)
            format the annual CRS and CPA bulk files use.
        use_raw_cache: If True (default), the raw payload is cached on disk
            and reused across calls. If False, it is downloaded to a
            temporary directory and deleted after extraction; each call hits
            the network. Integrity validation still runs in both modes.
        offline: If True, make no network request and read the cached copy
            of `url`, or of the `flow_url` and `label` annotation when `url`
            is omitted, whatever its age. A file put in the cache with
            `register_bulk_file` counts as a cached copy. A CRS year file
            has no annotation. Register it with `url=` and read it with
            `bulk_download_parquet(url=..., offline=True)`.

    Returns:
        pd.DataFrame | Iterator[pd.DataFrame] | None

    Raises:
        BulkPayloadCorruptError: If the downloaded payload fails integrity
            validation.
        BulkFileNotCachedError: If `offline` is True and the cache holds no
            copy.
        ValueError: If neither `url` nor the deprecated `file_id` is given
            (outside offline mode, where `flow_url` and `label` can stand in),
            if both are, if `offline` is combined with `use_raw_cache=False`,
            or, online, if ``ODA_READER_BULK_MIRROR`` is not ``off`` or an
            https base URL.
        BulkDownloadChallengeError: If OECD's file host challenges the
            download and the bulk-file mirror cannot serve the file.
        BulkDownloadHTTPError: If the file host answers with a 403 or a 429
            and the mirror cannot serve the file, or with another HTTP error.

    Note:
        If the resolved URL returns 404, the reader re-resolves the dataflow
        annotation once. A Cloudflare challenge, a 403 or a 429 sends the
        reader to the bulk-file mirror. When the mirror cannot serve the file
        the error is raised at once, with no re-resolution. Other HTTP errors
        are also raised at once.
    """
    _reject_url_save_path(save_to_path, name="save_to_path")

    if is_txt is not None:
        warnings.warn(
            "The 'is_txt' parameter is deprecated and will be removed in a future "
            "version. File type (parquet or txt) is now auto-detected.",
            DeprecationWarning,
            stacklevel=2,
        )

    if file_id is not None:
        warnings.warn(
            "The 'file_id' parameter is deprecated: bulk-download annotations "
            "now carry full URLs, not file IDs. The value is treated as a URL. "
            "Pass it as 'url' instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        if url is not None:
            raise ValueError("Pass either 'url' or the deprecated 'file_id', not both.")
        url = file_id

    return _bulk_download_parquet(
        url,
        save_to_path,
        flow_url=flow_url,
        label=label,
        latest_flow=latest_flow,
        as_iterator=as_iterator,
        use_raw_cache=use_raw_cache,
        offline=offline,
        # The caller's token has no recorded kind. Only the token is read.
        probe=BulkProbe(None if version is None else (version, "etag")),
    )


def _bulk_download_parquet(
    url: str | None = None,
    save_to_path: Path | str | None = None,
    *,
    flow_url: str | None = None,
    label: str | None = None,
    latest_flow: float | None = None,
    as_iterator: bool = False,
    use_raw_cache: bool = True,
    offline: bool = False,
    probe: BulkProbe,
    fixed_width: bool = False,
) -> pd.DataFrame | None | typing.Iterator[pd.DataFrame]:
    """Download and read a bulk file. `bulk_download_parquet` documents the rest.

    Args:
        probe: The version probe of `url`. Its token is the cache-invalidation
            version `bulk_download_parquet` calls `version`. When OECD refused
            the probe, the mirror's token may stand in for it and refresh an
            older cached copy.
        fixed_width: As in `_read_delimited`. Not applied to an offline read.
    """
    if offline:
        return _read_cached_bulk_file(
            url=url,
            flow_url=flow_url,
            label=label,
            save_to_path=save_to_path,
            as_iterator=as_iterator,
            use_raw_cache=use_raw_cache,
        )

    if url is None:
        raise ValueError("bulk_download_parquet() requires a 'url' argument.")

    if save_to_path:
        logger.info(f"The file will be saved to {save_to_path}.")
    else:
        logger.info("The file will be returned as a DataFrame.")

    def _fetch(
        target_url: str, target_probe: BulkProbe
    ) -> tuple[typing.Any, Path, str]:
        """Resolve one URL to a validated local path, cached or not."""
        target_url = _encode_url_path(target_url)
        target_key = _bulk_cache_key(target_url)

        if use_raw_cache:
            fetch_manager = bulk_cache_manager()
            fetched_path, _record = _ensure_cached_bulk_file(
                target_url,
                target_probe,
                flow_url=flow_url,
                label=label,
                manager=fetch_manager,
            )
            return fetch_manager, fetched_path, target_key

        target_version = target_probe.token
        base = mirror_base_url()
        try:
            fetched_path, fetched = _write_to_tempfile(
                lambda path: _fetch_bulk_file(
                    target_url, path, base=base, stamp=target_probe.stamp
                )
            )
        except BulkDownloadChallengeError as e:
            _complete_challenge_error(e, flow_url, label, target_probe)
            raise
        if (
            isinstance(fetched, Delivery)
            and fetched.source == "mirror"
            and target_version not in (None, fetched.version)
        ):
            logger.warning(
                f"The bulk-file mirror's copy of {target_url} is version "
                f"{fetched.version}, not the {target_version} OECD announced; the "
                "mirror has not caught up yet."
            )
        if (
            isinstance(fetched, Delivery)
            and fetched.source == "mirror"
            and target_probe.refused
            and base is not None
            and (m := _mirror_file(target_url, base=base)) is not None
        ):
            # No token to compare, so the annotation's release is the check.
            warn_if_mirror_lags(m, target_probe.label_release, url=target_url)
        validate_payload_or_raise(fetched_path)
        return None, fetched_path, target_key

    try:
        manager, payload_path, url_key = _fetch(url, probe)
    except BulkDownloadHTTPError as e:
        if e.status_code != 404 or flow_url is None or label is None:
            raise
        logger.info(
            f"{url} returned HTTP {e.status_code}; re-resolving with the "
            "annotation cache bypassed and retrying once."
        )
        url, probe = _resolve_and_probe_bulk_file(
            flow_url, label, latest_flow, bypass_annotation_cache=True
        )
        manager, payload_path, url_key = _fetch(url, probe)

    return _consume_bulk_zip(
        zip_path=payload_path,
        url=url,
        save_to_path=save_to_path,
        as_iterator=as_iterator,
        use_raw_cache=use_raw_cache,
        manager=manager,
        url_key=url_key,
        fixed_width=fixed_width,
    )


def _complete_challenge_error(
    error: BulkDownloadChallengeError,
    flow_url: str | None,
    label: str | None,
    probe: BulkProbe,
) -> None:
    """Complete the link and the `register_bulk_file` call a challenge error prints.

    The dataset lets offline reads find the file, and the version token lets
    online reads keep it until OECD republishes. With a token, the link is the
    address the token came from. The edge cache could answer the plain one with
    an older file, which would then be registered under the newer token. Without
    a token, `register_bulk_file` asks the plain address for one.
    """
    error.dataset = _bulk_dataset_name(flow_url, label)
    error.version = probe.token
    if probe.token is not None:
        error.browser_url = _address_past_edge(error.url, probe.stamp or edge_stamp())


def _ensure_cached_bulk_file(
    url: str,
    probe: BulkProbe,
    *,
    flow_url: str | None,
    label: str | None,
    manager: CacheManager,
    release: str | None = None,
    refresh: bool = False,
) -> tuple[Path, dict[str, typing.Any]]:
    """Serve *url* from *manager*'s cache, downloading it when missing or stale.

    Unless ``ODA_READER_BULK_MIRROR`` is ``off``, the bulk-file mirror
    stands in for OECD after OECD's file host refuses a request with a
    Cloudflare challenge, a 403 or a 429, in two places:

    - When OECD refused the version *probe*, the mirror's token for *url*
      becomes the version the cache is checked against, if
      `mirror_token_stands` for the cached record. An older cached copy is
      then downloaded again. When the copy served came from the mirror
      (`served_from_mirror`), a warning is logged if its release is older
      than the annotation's (`warn_if_mirror_lags`).
    - When OECD refuses the download, `_fetch_bulk_file` decides whether the
      mirror's copy may replace the cached one.

    Before either decision, a cached copy the size of the mirror's that
    carries neither the mirror's token nor a content hash is hashed once and
    its hash recorded, so a copy holding the mirror's bytes is recognised
    whatever its token (`_identified_record`).

    A probe that fails for any other reason leaves the mirror alone.

    The edge cache of OECD's file host can answer with a file up to an hour
    old, after the mirror or a refresh delivered a newer one. Unless *refresh*
    is True, a cached copy stays for a day after its download while the probe
    or the download offers an older file (`offers_older_file`).

    Args:
        url: The resolved bulk-file URL.
        probe: The version probe of *url*. Its token, if any, is the
            version the cache is checked against, and its stamp is the one
            the download uses.
        flow_url: The dataflow URL *url* was resolved from.
        label: The annotation label *url* was resolved from.
        manager: The bulk cache to use.
        release: The annotation label's readable release id. The record
            takes the release of the bytes delivered, as `_fetch_bulk_file`
            names it. When None, no release is recorded, and *probe*'s
            ``label_release`` is still used for the lag warning.
        refresh: If True, download even when a current copy is cached.

    Returns:
        ``(path, record)`` of the cached payload.

    Raises:
        BulkDownloadHTTPError: OECD's refusal, when the mirror cannot serve
            the file, with a note saying why (see `_fetch_bulk_file`). A
            `BulkDownloadChallengeError` has ``dataset``, ``version`` and
            ``browser_url`` filled in. Nothing is cached then.
        BulkPayloadCorruptError: If the downloaded payload fails validation.
        ValueError: If ``ODA_READER_BULK_MIRROR`` is not ``off`` or an https
            base URL.
    """
    url = _encode_url_path(url)
    key = _bulk_cache_key(url)
    extension = Path(urlsplit(url).path).suffix or ".zip"
    version = announced = probe.token
    base = mirror_base_url()
    annotation_release = release if release is not None else probe.label_release

    # With OECD's probe refused, the mirror's entry, if any, may stand in.
    m = (
        _mirror_file(url, base=base)
        if base is not None and probe.refused and version is None
        else None
    )
    stands_in = m is not None and _mirror_token_stands_in(manager, key, m)
    if m is not None and stands_in:
        version = m.token

    entry = CacheEntry(
        key=key,
        filename=f"{key}{extension}",
        fetcher=lambda path: _fetch_bulk_file(
            url,
            path,
            base=base,
            announced=announced,
            cache=(manager, key),
            release=release,
            refresh=refresh,
            stamp=probe.stamp,
        ),
        version=version,
        last_modified=probe.last_modified,
        version_source="mirror" if stands_in else "host",
        url=url,
        flow_url=flow_url,
        label=label,
        # The annotation's release names only the token OECD's probe
        # announced, so a cache hit on the mirror's token records none.
        release=None if stands_in else release,
    )
    try:
        path, record = manager.ensure_record(entry, refresh=refresh)
    except BulkDownloadChallengeError as e:
        _complete_challenge_error(e, flow_url, label, probe)
        raise
    # Only bytes the mirror delivered can lag OECD. Bytes OECD delivered
    # despite its refused probe are its own, whatever their token.
    if m is not None and served_from_mirror(record, m):
        warn_if_mirror_lags(m, annotation_release, url=url)
    return path, record


# The statuses with which OECD's bulk-file host refuses a client, beside a
# Cloudflare challenge. `_stream_to_file` raises a 429 once its retries are
# spent or the host asks for a longer wait than it will make.
_REFUSED_STATUS_CODES = (403, 429)


def _refused(error: BulkDownloadHTTPError) -> bool:
    """Whether OECD's file host refused this client, so the mirror may stand in."""
    return (
        isinstance(error, BulkDownloadChallengeError)
        or error.status_code in _REFUSED_STATUS_CODES
    )


def _fetch_bulk_file(
    url: str,
    path: Path,
    *,
    base: str | None,
    announced: str | None = None,
    cache: tuple[CacheManager, str] | None = None,
    release: str | None = None,
    refresh: bool = False,
    stamp: str | None = None,
) -> Delivery | Kept | None:
    """Stream bulk file *url* into *path*, from the mirror if OECD refuses it.

    When OECD's file host refuses the download (`_refused`) and the mirror
    at *base* lists *url*, the mirror's copy is written to *path* instead.

    With *cache*, a ``(manager, key)`` pair, the mirror's copy is used only
    if `mirror_may_replace` holds for the record under *key* at that moment.
    When that record claims the mirror's copy by token or hash, the cached
    file is hashed. If it has the mirror's size and SHA-256, it is linked
    into *path* and nothing is downloaded, with a warning that names the
    time the mirror last saw OECD serve it. When OECD announced a newer
    version, the mirror has nothing newer to give, so the cached copy is
    kept and the warning names both versions. The record keeps its own
    version, source, TTL and release (`Kept`), as `_mirror_token_stands_in`
    has it, unless OECD announced the mirror's token, which the record then
    takes (`_kept_record`). A cached file that does not match, such as a
    damaged one, is replaced by a verified download of the mirror's copy.
    Without a cache, any copy the mirror holds will do.

    With *cache*, bytes from OECD that are older than the cached copy
    (`offers_older_file`) are discarded and that copy is kept, unless
    *refresh* is True or the cached file is damaged. The record keeps its
    download time and takes the discarded token as ``discarded_version``, so
    the next call that offers that token downloads nothing.

    Args:
        url: The percent-encoded OECD URL.
        path: Where to write the bytes.
        base: The mirror's base URL, or None when the mirror is off.
        announced: The version OECD announced for *url*, or None.
        cache: The cache and key the bytes are for, or None for a read that
            caches nothing.
        release: The annotation label's release id, or None to record no
            release. It names the bytes only when they carry *announced*,
            the token OECD's probe confirmed.
        refresh: If True, take OECD's bytes whatever their date.
        stamp: The stamp for OECD's address, as in `_stream_to_file`.

    Returns:
        A `Delivery` for the bytes written, ``None`` for an OECD download
        that carried no validator, or `Kept` for the cached copy kept. Bytes
        from OECD carry their response's Last-Modified header. Bytes from the
        mirror carry its token, its SHA-256, source ``"mirror"`` and the
        Last-Modified header OECD served them with, as the manifest records
        it. The delivery's ``release`` is *release* for bytes carrying
        *announced*, else the manifest's ``label_release`` for the mirror's
        bytes, else None (`_delivered_release`).

    Raises:
        BulkDownloadHTTPError: Any error OECD answered with. A refusal the
            mirror could not stand in for carries a note saying why: the
            manifest is unreadable or lacks *url*, its copy may be older
            than the cached one, or its download failed.
    """
    try:
        validator = _stream_to_file(url, {"Accept-Encoding": "gzip"}, path, stamp=stamp)
    except BulkDownloadHTTPError as refusal:
        if base is None or not _refused(refusal):
            raise
        m = _mirror_copy(refusal, url=url, base=base)
        fetched = Delivery(
            m.token,
            m.token_kind,
            m.last_modified,
            source="mirror",
            content_hash=f"sha256:{m.sha256}",
            release=_delivered_release(
                m.token, announced=announced, release=release, mirrored=m
            ),
        )
        if cache is not None:
            found = _identified_record(*cache, m)
            record = None if found is None else found[1]
            if not mirror_may_replace(record, m, announced):
                refusal.add_note(
                    f"The bulk-file mirror's copy (version {m.token}, last seen "
                    f"on OECD at {m.checked_at:%Y-%m-%d %H:%M} UTC) may be older "
                    "than the cached copy, so it was not used."
                )
                raise
            if (
                found is not None
                and holds_mirror_copy(found[1], m)
                and _holds_mirror_bytes(*found, m)
            ):
                _link_or_copy(found[0], path)
                seen = f"{m.checked_at:%Y-%m-%d %H:%M} UTC"
                if announced not in (None, m.token):
                    logger.warning(
                        f"OECD refused the download of {url}, which it announces "
                        f"as version {announced}. The cached copy is the bulk-file "
                        f"mirror's version {m.token}, last seen on OECD at {seen}, "
                        "so it was kept; the mirror has not caught up yet."
                    )
                else:
                    logger.warning(
                        f"OECD refused the download of {url}; the cached copy is "
                        f"the bulk-file mirror's version {m.token}, last seen on "
                        f"OECD at {seen}, so it was kept."
                    )
                kept = _kept_record(found[1], m, announced, release)
                # The kept file is *path*, a link to or copy of the checked one.
                return Kept({**kept, **_hash_stamp(path)})
        _download_from_mirror(refusal, m, path, base=base)
        return fetched
    if isinstance(validator, Delivery) and cache is not None and not refresh:
        manager, key = cache
        newer = _newer_cached_copy(manager, key, validator)
        if newer is not None:
            cached_path, record = newer
            logger.info(
                f"OECD served version {validator.version} of {url}, an older file "
                "than the cached copy; keeping the cached copy."
            )
            _link_or_copy(cached_path, path)
            return Kept(
                {**record, "discarded_version": validator.version},
                restart_age=False,
            )
    if validator is None or release is None:
        return validator
    return replace(
        validator,
        release=_delivered_release(
            validator.version, announced=announced, release=release
        ),
    )


def _newer_cached_copy(
    manager: CacheManager, key: str, delivered: Delivery
) -> tuple[Path, dict[str, typing.Any]] | None:
    """The sound file cached under *key* and its record, if newer than *delivered*.

    `offers_older_file` decides. A damaged file does not count, so a download
    can replace it.
    """
    found = manager.find_record(key=key)
    if found is None or not offers_older_file(
        found[2], delivered.version, delivered.last_modified
    ):
        return None
    _key, path, record = found
    try:
        validate_payload_or_raise(path)
    except (BulkPayloadCorruptError, FileNotFoundError):
        return None
    return path, record


def _delivered_release(
    version: str | None,
    *,
    announced: str | None,
    release: str | None,
    mirrored: MirrorFile | None = None,
) -> str | None:
    """The release id of bytes delivered under *version*.

    The annotation's *release* names the bytes when OECD's probe announced
    their token. Otherwise the mirror's bytes take the release the manifest
    recorded for them, and OECD's bytes take none, since no probe confirmed
    what they are. A caller that passes no *release* records none.
    """
    if release is None:
        return None
    if version is not None and version == announced:
        return release
    return None if mirrored is None else mirrored.label_release


def _holds_mirror_bytes(
    path: Path, record: typing.Mapping[str, typing.Any], m: MirrorFile
) -> bool:
    """Whether the file at *path*, described by *record*, has *m*'s size and SHA-256.

    The file is hashed unless *record* holds a hash taken of it
    (`_file_content_hash`). A file another process removed does not hold
    *m*'s bytes.
    """
    try:
        return (
            path.stat().st_size == m.size
            and _file_content_hash(path, record) == f"sha256:{m.sha256}"
        )
    except FileNotFoundError:
        return False


def _file_content_hash(path: Path, record: typing.Mapping[str, typing.Any]) -> str:
    """The ``sha256:<hex>`` digest of the file at *path*, which *record* describes.

    *record*'s ``content_hash`` is taken as the digest while the file's size
    and modification time still equal the ``hashed_size`` and
    ``hashed_mtime_ns`` recorded beside it (`_hash_stamp`), so a cached CRS
    file of about 1 GB is read once rather than on every read. Otherwise the
    file is hashed.

    Raises:
        FileNotFoundError: If the file is gone.
    """
    content_hash = record.get("content_hash")
    if content_hash is not None and all(
        record.get(field) == value for field, value in _hash_stamp(path).items()
    ):
        return content_hash
    return f"sha256:{file_sha256(path)}"


def _hash_stamp(path: Path) -> dict[str, int]:
    """The record fields that tie a ``content_hash`` to the file at *path* now.

    Raises:
        FileNotFoundError: If the file is gone.
    """
    stat = path.stat()
    return {"hashed_size": stat.st_size, "hashed_mtime_ns": stat.st_mtime_ns}


def _kept_record(
    record: typing.Mapping[str, typing.Any],
    m: MirrorFile,
    announced: str | None,
    release: str | None,
) -> dict[str, typing.Any]:
    """The record of a cached copy whose bytes are checked to be *m*'s.

    Its source, TTL and release stay as they were. It records *m*'s
    SHA-256, and takes *m*'s Last-Modified date when it has none, unless it
    was registered. When OECD announced *m*'s token, the record takes that
    token and, if the caller records one, the annotation's *release*.
    """
    kept = {**record, "content_hash": f"sha256:{m.sha256}"}
    if announced == m.token:
        kept.update(version=m.token, version_kind=m.token_kind)
        if release is not None:
            kept["release"] = release
    if record.get("source") != "registered" and not record.get("last_modified"):
        kept["last_modified"] = m.last_modified
    return kept


def _mirror_token_stands_in(manager: CacheManager, key: str, m: MirrorFile) -> bool:
    """Whether *m*'s token stands as the version of the file cached under *key*.

    `mirror_token_stands` decides, on the record `_identified_record`
    returns, so a cached copy of *m*'s bytes keeps its own token. When
    OECD then refuses the download too, `_fetch_bulk_file` keeps that copy
    and its record as they are. ``scan`` and ``release`` both decide here
    after a refused version probe, so they report the same token for the
    same file.
    """
    found = _identified_record(manager, key, m)
    return mirror_token_stands(None if found is None else found[1], m)


def _identified_record(
    manager: CacheManager, key: str, m: MirrorFile
) -> tuple[Path, dict[str, typing.Any]] | None:
    """The cached payload under *key* and its record, hashed when it could be *m*.

    A record that carries neither *m*'s token nor a content hash, and whose
    file is *m*'s size, has its file hashed once and the hash recorded with
    the file's size and modification time (`_hash_stamp`), so
    `holds_mirror_copy` decides on the record alone and `_holds_mirror_bytes`
    need not hash the file again. A file of another size
    cannot hold *m*'s bytes and is not read.

    Outside the cache lock another process can remove the file after its
    record is read. That counts as no cached file.

    Returns:
        ``(path, record)``, or None when *key* has no cached file.
    """
    found = manager.find_record(key=key)
    if found is None:
        return None
    _key, path, record = found
    if record.get("version") == m.token or record.get("content_hash") is not None:
        return path, record
    try:
        if path.stat().st_size != m.size:
            return path, record
        stamp = _hash_stamp(path)
        content_hash = _file_content_hash(path, record)
    except FileNotFoundError:
        return None
    manager.set_content_hash(key, content_hash, payload_id=_payload_id(record), **stamp)
    return path, {**record, "content_hash": content_hash, **stamp}


def _link_or_copy(source: Path, dest: Path) -> None:
    """Hard-link *source* to *dest*, or copy it where the filesystem refuses links."""
    dest.unlink(missing_ok=True)
    try:
        os.link(source, dest)
    except OSError:
        shutil.copyfile(source, dest)


def _mirror_file(url: str, *, base: str) -> MirrorFile | None:
    """The mirror manifest's entry for *url*, or None if it has none or is unreadable."""
    manifest = fetch_manifest(base=base)
    return None if manifest is None else manifest.files.get(_encode_url_path(url))


def _mirror_copy(refusal: BulkDownloadHTTPError, *, url: str, base: str) -> MirrorFile:
    """The mirror's entry for refused *url*, or *refusal* re-raised with a note.

    Raises:
        BulkDownloadHTTPError: *refusal*, when the manifest is unreadable or
            lists no copy of *url*.
    """
    manifest = fetch_manifest(base=base)
    if manifest is None:
        refusal.add_note(
            f"The bulk-file mirror's manifest {manifest_url(base=base)} could not "
            "be read, so the mirror was not used."
        )
        raise refusal
    m = manifest.files.get(_encode_url_path(url))
    if m is None:
        refusal.add_note(f"The bulk-file mirror at {base} has no copy of {url}.")
        raise refusal
    return m


def _download_from_mirror(
    refusal: BulkDownloadHTTPError, m: MirrorFile, path: Path, *, base: str
) -> None:
    """Stream *m* from the mirror at *base* into *path*, checking it on the way.

    The size and SHA-256 are checked against *m* as the bytes are written.
    The mirror is not OECD, so the download does not wait on OECD's rate
    limiter.

    Raises:
        BulkDownloadHTTPError: *refusal*, with a note, when the mirror
            download fails for any reason (an HTTP error such as 404, a
            transport error, a redirect off the mirror, or a size or SHA-256
            mismatch). A mirror 404 is raised as OECD's refusal because bulk
            readers answer a 404 by re-resolving OECD's annotation.
    """
    try:
        _stream_to_file(
            object_url(m, base=base),
            {"Accept-Encoding": "gzip"},
            path,
            validate=mirror_url_validator(base=base),
            rate_limit=False,
            verify=lambda size, sha256: verify_mirror_copy(m, size=size, sha256=sha256),
        )
    except (MirrorIntegrityError, OSError, ValueError) as e:
        reason = (
            _describe_bulk_download_error(e)
            if isinstance(e, BulkDownloadHTTPError)
            else str(e)
        )
        refusal.add_note(
            f"The bulk-file mirror at {base} could not serve its copy "
            f"(version {m.token}): {reason}"
        )
        raise refusal from e
    logger.warning(
        f"OECD refused the download ({_describe_bulk_download_error(refusal)}), "
        f"so {m.object} (version {m.token}, last seen on OECD at "
        f"{m.checked_at:%Y-%m-%d %H:%M} UTC) was fetched from the bulk-file "
        f"mirror at {base} instead."
    )


def _read_cached_bulk_file(
    *,
    url: str | None,
    flow_url: str | None,
    label: str | None,
    save_to_path: Path | str | None,
    as_iterator: bool,
    use_raw_cache: bool,
) -> pd.DataFrame | None | typing.Iterator[pd.DataFrame]:
    """`bulk_download_parquet(offline=True)`: read a cached copy, no network."""
    if not use_raw_cache:
        raise ValueError("offline=True reads the cache; drop use_raw_cache=False.")
    if url is None and (flow_url is None or label is None):
        raise ValueError("offline=True needs a 'url', or a 'flow_url' and 'label'.")

    manager = bulk_cache_manager()
    found = manager.find_entry(
        key=_bulk_cache_key(url) if url else None,
        flow_url=flow_url,
        label=label,
    )
    if found is None:
        raise BulkFileNotCachedError(
            dataset=_bulk_dataset_name(flow_url, label), url=url
        )

    url_key, payload_path, cached_url = found
    logger.info(f"Reading {payload_path.name} from the bulk cache (offline).")
    return _consume_bulk_zip(
        zip_path=payload_path,
        url=url or cached_url or payload_path.name,
        save_to_path=save_to_path,
        as_iterator=as_iterator,
        use_raw_cache=True,
        manager=manager,
        url_key=url_key,
    )


def register_bulk_file(
    path: Path | str,
    *,
    dataset: str | None = None,
    url: str | None = None,
    version: str | None = None,
) -> Path:
    """Put a bulk file downloaded outside oda-reader into the bulk cache.

    Use this when OECD's Cloudflare front end challenges a bulk download
    (`BulkDownloadChallengeError`). Download the file in a browser from the
    link the error prints, then run the call it prints, which passes the `url`
    and `version` of that file. The entry is stored under the key a download of
    `url` would use and never expires.

    With `dataset`, the matching bulk reader (for example `bulk_download_crs`
    for `"crs"`) reads the file with `offline=True` and no network request.
    An online read still resolves the URL and probes the file host's version
    token. It serves the registered file when that token equals `version`,
    or when the probe fails (as it does behind a challenge). A different
    token means OECD has republished, so the reader downloads the new file.

    The file is copied, so `path` can be deleted afterwards. The copy is
    validated as a zip or bare parquet payload before it enters the cache.

    Args:
        path: The downloaded file. `~` is expanded.
        dataset: One of the names in `BULK_DATASETS`: `"crs"`,
            `"crs-reduced"`, `"dac1"`, `"dac2a"`, `"dac2b"` or
            `"multisystem"`.
        url: The URL the file was downloaded from: the error's ``url``, or its
            ``browser_url``, whose ``refresh`` parameter is left out of the
            entry. When omitted, it is resolved from `dataset`'s dataflow
            annotation, which needs a request to OECD's SDMX API.
        version: The file host's version token (ETag, else Last-Modified)
            for the downloaded file. `BulkDownloadChallengeError` prints it
            when the reader could read it. When omitted, the token is read
            now from the address in `url`, and recorded as `None` if that
            fails. OECD's edge cache can hold different files at ``url`` and
            ``browser_url``, so without a `version` pass the one the browser
            opened.

    Returns:
        Path: The cached copy.

    Raises:
        ValueError: If neither `dataset` nor `url` is given, if `dataset` is
            not a known name, or if `url` is not an OECD HTTPS URL.
        FileNotFoundError: If `path` does not exist.
        BulkPayloadCorruptError: If the file is not a valid zip or parquet
            payload.

    Example:
        >>> import oda_reader
        >>> oda_reader.register_bulk_file(
        ...     "~/Downloads/CRS.parquet",
        ...     dataset="crs",
        ...     url="<url from the error>",
        ...     version="<version from the error>",
        ... )
        >>> crs = oda_reader.bulk_download_crs()
    """
    if dataset is None and url is None:
        raise ValueError("register_bulk_file() needs a 'dataset' or a 'url'.")

    flow_url = label = None
    if dataset is not None:
        if dataset not in BULK_DATASETS:
            known = ", ".join(repr(name) for name in BULK_DATASETS)
            raise ValueError(f"Unknown dataset {dataset!r}. Use one of {known}.")
        flow_url, label = BULK_DATASETS[dataset]

    stamp = ""
    if url is not None:
        url, stamp = _split_stamp(_finalize_resolved_url(url))
    else:
        assert flow_url is not None and label is not None
        url = _resolve_bulk_file_url(flow_url, label)

    if version is None:
        version = _fetch_revalidation_token(url, stamp=stamp)

    key = _bulk_cache_key(url)
    extension = Path(urlsplit(url).path).suffix or ".zip"
    return bulk_cache_manager().register(
        Path(path).expanduser(),
        key=key,
        filename=f"{key}{extension}",
        url=url,
        version=version,
        flow_url=flow_url,
        label=label,
    )


def _download_aiddata_response() -> bytes:
    """Download AidData response (HTTP cached).

    Returns:
        bytes: The response content
    """
    logger.info("Downloading AidData. This may take a while...")
    headers = {"Accept-Encoding": "gzip"}
    status, response, _from_cache = _get_response_content(
        AIDDATA_DOWNLOAD_URL, headers=headers
    )
    if status > 299:
        # _get_response_content is typed to always return bytes for
        # `response`, so this never needs a str() fallback.
        body = response.decode("utf-8", errors="replace")
        raise BulkDownloadHTTPError(
            status_code=status, url=AIDDATA_DOWNLOAD_URL, body=body
        )
    return response


def bulk_download_aiddata(
    save_to_path: Path | str | None = None,
) -> pd.DataFrame | None:
    """
    Download data from the AidData website, extract the Excel file,
    and return as a DataFrame or save it to disk.

    Args:
        save_to_path (Path | str | None): The path to save the file to.

    Returns:
        pd.DataFrame | None: DataFrame if not saving, else None.
    """
    _reject_url_save_path(save_to_path, name="save_to_path")

    if save_to_path:
        logger.info(f"The file will be saved to {save_to_path}.")
    else:
        logger.info("The file will be returned as a DataFrame.")

    response = _download_aiddata_response()

    file = _save_or_return_excel_files_from_content(
        response_content=response,
        save_to_path=save_to_path,
    )

    if file is not None:
        logger.info("File downloaded / retrieved correctly.")
        return file

    return None


def _extract_dataflow_id_from_flow_url(flow_url: str) -> str | None:
    """Extract the dataflow ID from a bulk-download flow URL.

    Flow URLs follow the pattern::

        https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/<DATAFLOW_ID>/

    Args:
        flow_url: A URL string such as
            ``https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/DSD_CRS@DF_CRS/``.

    Returns:
        The dataflow identifier (e.g. ``"DSD_CRS@DF_CRS"``) if found,
        ``None`` otherwise.
    """
    match = re.search(r"OECD\.DCD\.FSD/([^/]+)/?$", flow_url)
    return match.group(1) if match else None


def get_bulk_file_id(
    flow_url: str,
    search_string: str,
    latest_flow: float | None = None,
) -> str:
    """Deprecated: OECD bulk-download annotations no longer carry file IDs.

    The dataflow XML used to hold ``LABEL|<GUID>`` annotations; it now holds
    ``LABEL|<full URL>``. There is no ID left here to extract, so this
    always raises rather than returning something that looks plausible but
    can't be used to build a download URL.

    Args:
        flow_url: Unused; kept for signature compatibility.
        search_string: Unused; kept for signature compatibility.
        latest_flow: Unused; kept for signature compatibility.

    Raises:
        RuntimeError: Always. Points the caller at `get_bulk_file_url`.
    """
    # Intentionally unused: the signature is kept call-compatible so
    # existing positional/keyword callers hit this clear RuntimeError
    # instead of a TypeError.
    _ = (flow_url, search_string, latest_flow)
    raise RuntimeError(
        "get_bulk_file_id() no longer resolves anything usable: OECD "
        "bulk-download annotations now carry full URLs instead of file IDs. "
        "Use get_bulk_file_url(flow_url, label, latest_flow) instead."
    )


def _parse_ext_resources(xml: str) -> dict[str, str]:
    """Map annotation label -> URL for every ``LABEL|URL`` annotation text.

    Scans every English (``xml:lang="en"``) ``AnnotationText`` in the
    dataflow XML for the ``LABEL|URL`` pattern OECD uses for bulk-download
    links, regardless of which ``AnnotationType`` it sits under. The French
    mirror alongside each one is ignored by construction (only ``en`` is
    matched), so it can never collide with or overwrite an English entry.

    Any ``-vYYYYMMDD`` (or same-day-republish ``-vYYYYMMDD-N``) suffix on
    the label is stripped before it becomes a dict key, so callers can look
    up a resource by its stable label regardless of when OECD last
    republished it.

    Args:
        xml: Raw dataflow XML text.

    Returns:
        dict[str, str]: Suffix-stripped label -> URL.
    """
    return {
        label: url
        for label, (url, _release) in _parse_ext_resource_entries(xml).items()
    }


def _parse_ext_resource_entries(xml: str) -> dict[str, tuple[str, str | None]]:
    """Like `_parse_ext_resources`, and keep each label's release id.

    Returns:
        dict[str, tuple[str, str | None]]: Suffix-stripped label -> (URL,
            the stripped ``vYYYYMMDD`` or ``vYYYYMMDD-N`` suffix, or ``None``
            for a label without one).
    """
    resources: dict[str, tuple[str, str | None]] = {}
    for match in _ANNOTATION_TEXT_RE.finditer(xml):
        text = unescape(match.group(1))
        label, sep, url = text.partition("|")
        if not sep:
            continue
        label = label.strip()
        suffix = _LABEL_VERSION_SUFFIX_RE.search(label)
        stripped_label = label[: suffix.start()] if suffix else label
        resources[stripped_label] = (url.strip(), suffix.group(1) if suffix else None)
    return resources


# URLs `_probe_bulk_file` has already warned about once in this
# process. A host that blocks the probe fails the same way on every
# resolution, so only the first failure per URL is worth a warning.
# Later ones log at debug instead.
_WARNED_REVALIDATION_URLS: set[str] = set()


def _warn_revalidation_failure(url: str, reason: str) -> None:
    """Warn once per URL per process that a revalidation token is unavailable."""
    if url in _WARNED_REVALIDATION_URLS:
        logger.debug(f"Revalidation token still unavailable for {url}: {reason}")
        return
    _WARNED_REVALIDATION_URLS.add(url)
    logger.warning(f"Revalidation token unavailable for {url}: {reason}")


def _describe_bulk_download_error(error: BulkDownloadHTTPError) -> str:
    """Describe *error* for a log message without its response body preview.

    `BulkDownloadHTTPError.__str__` embeds a bounded body preview, useful
    in a traceback but out of place in a warning on the best-effort
    revalidation path, where it could carry arbitrary response content.
    This drops the preview and keeps the status and Cloudflare details.
    """
    if isinstance(error, BulkDownloadChallengeError) and error.cf_ray:
        return f"HTTP {error.status_code} Cloudflare challenge (Ray ID {error.cf_ray})"
    if isinstance(error, BulkDownloadChallengeError):
        return f"HTTP {error.status_code} Cloudflare challenge"
    return f"HTTP {error.status_code}"


def _fetch_revalidation_token(url: str, *, stamp: str = "") -> str | None:
    """Return the version token the host gives at *url* with *stamp*, or `None`.

    `register_bulk_file` records it for a file downloaded from that address in a
    browser. The edge cache may have answered the browser with an older file, so
    the token must come from the same address. A reader then finds OECD's newer
    token and downloads the new file. An empty *stamp* asks for *url* itself.
    """
    return _probe_bulk_file(url, stamp=stamp).token


def _response_validator(
    headers: typing.Mapping[str, str],
) -> tuple[str, TokenKind] | None:
    """The file host's version token in *headers*, the ETag else Last-Modified."""
    if etag := headers.get("ETag"):
        return etag, "etag"
    if last_modified := headers.get("Last-Modified"):
        return last_modified, "last_modified"
    return None


def _fetch_revalidation_validator(
    url: str,
) -> tuple[str, TokenKind] | None:
    """Return the validator half of `_probe_bulk_file`, or `None`."""
    return _probe_bulk_file(url).validator


def _probe_bulk_file(url: str, *, stamp: str | None = None) -> BulkProbe:
    """Ranged-GET *url* for a lightweight cache-invalidation token (ETag, else Last-Modified).

    Every resolved bulk URL is probed, because the file host is the only
    source that changes whenever the file does. An annotation label's
    `-vYYYYMMDD` suffix can stay put while OECD rewrites the file behind a
    permanently-stable URL, and DAC1, DAC2A and DAC2B labels carry no
    suffix at all.

    Issues a single-byte `Range: bytes=0-0` GET through the same
    redirect-validating, challenge-classifying seam `_stream_to_file` uses
    (`_get_with_validated_redirects` / `_classify_bulk_download_response`).
    webfs-dcd.oecd.org's Cloudflare front end scores a HEAD request as
    anomalous and answers with an uncontestable 403. A ranged GET clears
    the same challenge like any other request. Accepts 206 (the expected
    response) and 200 (the server ignoring the Range header). Either way
    the body is never read, and the response is closed as soon as its
    headers are classified.

    Best-effort: a Cloudflare challenge, any status other than 200 or 206, a
    transport/redirect/host error, or a 200/206 response carrying neither
    header all leave the validator `None`, leaving the 90-day TTL to
    invalidate the cache. This never blocks the download,
    only how eagerly a stale cache entry gets refetched. The first such
    failure for a given URL in this process logs a warning naming the HTTP
    status or Cloudflare Ray ID. Later failures for the same URL log at debug.

    Subject to the same process-wide rate limiter as every other request
    this package makes (`_stream_to_file`, `_http_primitives`'s helpers).

    Args:
        url: The already-resolved, allowlist-checked bulk-download URL.
        stamp: As in `_stream_to_file`. The probe returned carries it, for the
            download to use.

    Returns:
        A `BulkProbe` whose validator is `(token, "etag")` for an `ETag`
        header, else `(token, "last_modified")` for a `Last-Modified` header,
        else `None`, whose `refused` flag is set only when the host refused
        the client (`_refused`), and whose `last_modified` is the response's
        raw Last-Modified header when it carried a validator.
    """
    headers = {**DEFAULT_HEADERS, "Range": "bytes=0-0"}
    stamp = edge_stamp() if stamp is None else stamp
    no_token = BulkProbe(None, stamp=stamp)
    try:
        _validate_allowed_host(url)
        API_RATE_LIMITER.wait()
        with _get_with_validated_redirects(
            _get_bulk_stream_session(), url, headers, timeout=(10, 30), stamp=stamp
        ) as response:
            error = _classify_bulk_download_response(
                response, url=url, include_body_preview=False
            )
            if error is not None:
                _warn_revalidation_failure(url, _describe_bulk_download_error(error))
                return replace(no_token, refused=_refused(error))

            if response.status_code not in (200, 206):
                _warn_revalidation_failure(
                    url, f"HTTP {response.status_code} (expected 200 or 206)"
                )
                return no_token

            if response.status_code == 200:
                logger.debug(
                    f"Revalidation ranged GET for {url} got 200; "
                    "server ignored the Range header."
                )
            if validator := _response_validator(response.headers):
                return BulkProbe(
                    validator,
                    last_modified=response.headers.get("Last-Modified"),
                    stamp=stamp,
                )
            _warn_revalidation_failure(
                url,
                f"HTTP {response.status_code} carried neither ETag nor Last-Modified",
            )
            return no_token
    except (
        ValueError,
        LookupError,
        BulkDownloadHTTPError,
        requests.exceptions.RequestException,
    ) as e:
        message = (
            _describe_bulk_download_error(e)
            if isinstance(e, BulkDownloadHTTPError)
            else str(e)
        )
        _warn_revalidation_failure(url, message)
        return no_token


def _finalize_resolved_url(url: str) -> str:
    """Percent-encode the path and enforce the OECD-host allowlist.

    Percent-encoding covers filenames with spaces (e.g. ``"CRS 2024
    data.zip"``); ``%`` stays in the safe set so an already-encoded URL is
    never double-encoded into ``%2520``.

    The dataflow XML this URL comes from is a trusted OECD source, but it's
    remote input that becomes a request target the moment it's resolved --
    the allowlist is what keeps a malformed or compromised annotation from
    becoming an SSRF vector.

    Args:
        url: The raw URL extracted from an annotation.

    Returns:
        str: The percent-encoded URL.

    Raises:
        ValueError: If the URL's scheme isn't ``https`` or its host doesn't
            end in one of `_ALLOWED_URL_HOST_SUFFIXES`.
    """
    resolved = _encode_url_path(url)
    _validate_allowed_host(resolved)
    return resolved


def _encode_url_path(url: str) -> str:
    """Percent-encode *url*'s path, leaving ``%`` alone so encoding is idempotent."""
    parsed = urlsplit(url)
    return urlunsplit(parsed._replace(path=quote(parsed.path, safe="/%")))


def _bulk_cache_key(url: str) -> str:
    """Return the bulk cache key for *url*: the sha1 of its percent-encoded form.

    A URL with spaces in its path and its ``%20`` form share one key, so a
    file registered, downloaded or read under either form is the same entry.
    """
    return hashlib.sha1(_encode_url_path(url).encode()).hexdigest()


def _bulk_dataset_name(flow_url: str | None, label: str | None) -> str | None:
    """Return the `BULK_DATASETS` name for a dataflow annotation, if it has one."""
    for name, annotation in BULK_DATASETS.items():
        if annotation == (flow_url, label):
            return name
    return None


def get_bulk_file_url(
    flow_url: str,
    label: str,
    latest_flow: float | None = None,
    *,
    bypass_annotation_cache: bool = False,
) -> str:
    """Resolve the bulk-download URL for an EXT_RESOURCE annotation label.

    A thin wrapper over `get_bulk_file_url_with_version` that discards the
    version token, kept for backward compatibility with existing callers
    (including the documented two-step ``url = get_bulk_file_url(...)``
    pattern) that only want the URL. Callers that feed the result into
    `bulk_download_parquet` for caching should prefer
    `get_bulk_file_url_with_version` instead, so a republish under a
    stable URL actually invalidates the cache -- see that function's
    docstring.

    Args:
        flow_url: The base URL of the dataflow (without a version suffix),
            e.g. ``https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/DSD_CRS@DF_CRS/``.
        label: The annotation label to look up, without its ``-vYYYYMMDD``
            suffix, e.g. ``"CRS-Parquet"``.
        latest_flow: An explicit starting version to try. If ``None`` the
            version is discovered automatically.
        bypass_annotation_cache: If ``True``, bypass the cached dataflow
            listing, which is otherwise up to a day old, and overwrite it
            with a fresh response.

    Returns:
        str: The resolved, percent-encoded, allowlist-checked URL.

    Raises:
        RuntimeError: If no URL for *label* can be found even after version
            discovery and scan.
        ValueError: If the resolved URL fails the host allowlist check.
    """
    url, _version = get_bulk_file_url_with_version(
        flow_url, label, latest_flow, bypass_annotation_cache=bypass_annotation_cache
    )
    return url


def get_bulk_file_url_with_version(
    flow_url: str,
    label: str,
    latest_flow: float | None = None,
    *,
    bypass_annotation_cache: bool = False,
) -> tuple[str, str | None]:
    """Resolve an EXT_RESOURCE annotation label to (url, cache-invalidation token).

    OECD dataflow XML carries a ``common:Annotation`` per bulk file, each
    with an English ``AnnotationText`` of the form ``LABEL|URL``. Some
    labels carry a ``-vYYYYMMDD`` publication-date suffix; lookup here is
    an exact match against the label with that suffix stripped -- not a
    substring match, which is what previously let
    ``"CRS-Parquet"`` match inside ``"CRS-reduced-parquet"``.

    Because the URLs themselves are now permanently stable (``CRS.parquet``
    never changes, unlike the old GUID URLs that rotated on every
    republish), a bulk-file cache keyed on the URL alone can no longer tell
    a republish apart from a genuine cache hit -- the request wouldn't even
    be made. The returned token exists to close that gap when threaded into
    `CacheEntry.version` (see `bulk_download_parquet`'s `version` param):

    - The token is the resolved URL's `ETag`, else `Last-Modified`, read by
      a `_probe_bulk_file` one-byte ranged GET. Any rewrite of the
      file changes it, including one under an unchanged label date.
    - If that probe fails, the token is `None`. The cache then skips the
      version comparison and keeps the stored token, so a cached copy stays
      usable until the 90-day TTL.

    The version to query is determined as follows:

    1. If *latest_flow* is provided, try that version first, unless
       *bypass_annotation_cache* is set: then the newer of *latest_flow* and
       the discovered version goes first and the other is the fallback, since
       an old version may still answer with a retired file.
    2. If it fails (non-2xx, or the label isn't found), or *latest_flow* is
       ``None``, read the newest listing with
       :func:`~oda_reader.download.version_discovery.read_latest_listing`. Its
       text holds the annotations, so no second request is made.
    3. If that fails or lacks the label, fall back to a decrement scan from 2.0.

    Args:
        flow_url: The base URL of the dataflow (without a version suffix),
            e.g. ``https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/DSD_CRS@DF_CRS/``.
        label: The annotation label to look up, without its ``-vYYYYMMDD``
            suffix, e.g. ``"CRS-Parquet"``.
        latest_flow: An explicit starting version to try. If ``None`` the
            version is discovered automatically.
        bypass_annotation_cache: If ``True``, bypass the cached dataflow
            listing, which is otherwise up to a day old, and overwrite it
            with a fresh response. The version token is then that of OECD's
            own copy of the file, past the edge cache.
            Used by `bulk_download_parquet`'s stale-annotation recovery,
            for the narrower case that recovery covers (a retired dataflow
            version, or a renamed/moved file -- not routine republishing,
            which `version` already protects against before any request is
            made): the cached XML would otherwise keep serving a dead URL
            until it naturally expires.

    Returns:
        tuple[str, str | None]: The resolved, percent-encoded,
            allowlist-checked URL, and its cache-invalidation token (or
            `None` if none could be determined).

    Raises:
        RuntimeError: If no URL for *label* can be found even after version
            discovery and scan.
        ValueError: If the resolved URL fails the host allowlist check.
    """
    url, probe = _resolve_and_probe_bulk_file(
        flow_url, label, latest_flow, bypass_annotation_cache=bypass_annotation_cache
    )
    return url, probe.token


def _resolve_and_probe_bulk_file(
    flow_url: str,
    label: str,
    latest_flow: float | None = None,
    *,
    bypass_annotation_cache: bool = False,
) -> tuple[str, BulkProbe]:
    """Resolve an annotation label to its URL and probe that URL's version.

    As `get_bulk_file_url_with_version`, which wraps it, but returns the
    whole `BulkProbe`, so a bulk reader can tell `bulk_download_parquet`
    whether OECD refused the probe. The probe carries the label's release
    id as `BulkProbe.label_release`. With *bypass_annotation_cache* the probe,
    and the download that follows it, reach OECD's own copy of the file.

    Raises:
        RuntimeError: If no URL for *label* can be found even after version
            discovery and scan.
        ValueError: If the resolved URL fails the host allowlist check.
    """
    url, label_release = _resolve_bulk_file(
        flow_url, label, latest_flow, bypass_annotation_cache=bypass_annotation_cache
    )
    probe = _probe_bulk_file(
        url, stamp=edge_stamp(to_the_second=bypass_annotation_cache)
    )
    return url, replace(probe, label_release=label_release)


def _resolve_bulk_file_url(
    flow_url: str,
    label: str,
    latest_flow: float | None = None,
    *,
    bypass_annotation_cache: bool = False,
) -> str:
    """Resolve an EXT_RESOURCE annotation label to its finalized URL.

    Follows the version order `get_bulk_file_url_with_version` documents and
    makes no request to the file host itself.

    Raises:
        RuntimeError: If no URL for *label* can be found even after version
            discovery and scan.
        ValueError: If the resolved URL fails the host allowlist check.
    """
    url, _release = _resolve_bulk_file(
        flow_url, label, latest_flow, bypass_annotation_cache=bypass_annotation_cache
    )
    return url


def _resolve_bulk_file(
    flow_url: str,
    label: str,
    latest_flow: float | str | None = None,
    *,
    bypass_annotation_cache: bool = False,
) -> tuple[str, str | None]:
    """Resolve an annotation label to its finalized URL and its label's release id.

    As `_resolve_bulk_file_url`, which wraps it. *latest_flow* may also be a
    version string such as ``"1.10"``, which a float cannot hold.

    Returns:
        tuple[str, str | None]: The URL, and the ``vYYYYMMDD`` suffix the
            annotation label carried (``None`` when it carried none).
    """
    headers = {"Accept-Encoding": "gzip"}

    dataflow_id = _extract_dataflow_id_from_flow_url(flow_url)

    # The newest listing's text by its version, once `_discover` has read it.
    listings: dict[str, str] = {}

    def _try_version(version: float | int | str) -> tuple[str, str | None] | None:
        """Attempt to resolve *label* to a URL for a given dataflow version."""
        response = listings.get(str(version))
        if response is None:
            status, response, _ = _get_response_text(
                f"{flow_url}{version}",
                headers=headers,
                force_refresh=bypass_annotation_cache,
            )
            if status > 299:
                return None
        return _parse_ext_resource_entries(response).get(label)

    def _finalize(result: tuple[str, str | None]) -> tuple[str, str | None]:
        url, release = result
        return _finalize_resolved_url(url), release

    def _discover() -> str | None:
        if dataflow_id is None:
            return None
        try:
            listing = read_latest_listing(dataflow_id, refresh=bypass_annotation_cache)
        except (ConnectionError, ValueError):
            logger.info("Version discovery failed; falling back to version scan.")
            return None
        listings[listing.version] = listing.text
        return listing.version

    def _candidates() -> typing.Iterator[str]:
        """The versions to try, in order. Discovery runs only when reached."""
        explicit = None if latest_flow is None else str(latest_flow)
        if not bypass_annotation_cache:
            if explicit is not None:
                yield explicit
            if (discovered := _discover()) is not None:
                yield discovered
            return
        # A bypass means the caller's URL went stale. An older version may
        # still answer 200 with the retired file, so the newer goes first.
        # The discovered version can be the older one when OECD does not confirm
        # it (`read_latest_listing`).
        known = {v for v in (explicit, _discover()) if v is not None}
        yield from sorted(known, key=_version_numbers, reverse=True)

    for version in _candidates():
        result = _try_version(version)
        if result is not None:
            return _finalize(result)

    # --- Step 3: fall back to a decrement scan from 2.0 ---
    start = latest_flow if isinstance(latest_flow, int | float) else 2.0
    for i in range(10):
        scan_version = round(start - i * 0.1, 1)
        if scan_version <= 0:
            break
        result = _try_version(scan_version)
        if result is not None:
            return _finalize(result)

    raise RuntimeError(
        f"Bulk download URL for label '{label}' could not be found "
        f"in dataflow '{flow_url}' after version discovery and scan."
    )
