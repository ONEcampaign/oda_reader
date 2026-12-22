"""
This oda_reader package is a simple python wrapper for the OECD explorer API,
specifically designed to work with OECD DAC data.

DAC-area codelists are available via ``oda_reader.codelists``, which is not
re-exported here and must be imported explicitly (see the docs). That
package also provides ``reconcile``, which merges a fresh codelist snapshot
against a previous table with never-delete lineage semantics.
"""

import sys
import warnings
from collections.abc import Callable
from importlib.metadata import PackageNotFoundError, version
from typing import Any

from oda_reader._cache import (
    bulk_cache_manager,
    cache_dir,  # Deprecated alias
    dataframe_cache,
    enforce_cache_limits,
    get_cache_dir,
    reset_cache_dir,
)
from oda_reader._cache.config import set_cache_dir as _impl_set_cache_dir
from oda_reader._cache.legacy import clear_cache as _impl_clear_cache
from oda_reader._cache.legacy import disable_cache as _impl_disable_cache
from oda_reader._cache.legacy import enable_cache as _impl_enable_cache
from oda_reader._logging import install_legacy_logger_name
from oda_reader._tables import (
    BulkFileInfo,
    ReleaseInfo,
    ScannedTable,
    TableLease,
    cache_info,
    label_release,
    lease,
    release,
    release_info,
    scan,
)
from oda_reader.aiddata import download_aiddata
from oda_reader.common import (
    API_RATE_LIMITER,
    clear_http_cache,
    disable_http_cache,
    enable_http_cache,
    get_http_cache_info,
)
from oda_reader.cpa import download_cpa, download_cpa_file
from oda_reader.crdf import download_crdf, download_crdf_file, list_crdf_files
from oda_reader.crs import bulk_download_crs, download_crs, download_crs_file
from oda_reader.dac1 import bulk_download_dac1, download_dac1
from oda_reader.dac2a import bulk_download_dac2a, download_dac2a
from oda_reader.dac2b import bulk_download_dac2b, download_dac2b
from oda_reader.download.download_tools import register_bulk_file
from oda_reader.download.query_builder import QueryBuilder
from oda_reader.download.version_discovery import clear_version_cache

# NOTE: oda_reader.codelists is deliberately NOT imported here. It performs
# network extraction and pulls pandas eagerly; `import oda_reader` and every
# convert_* call must stay network-free. Callers import it explicitly:
#     from oda_reader.codelists import fetch_codelists  # noqa: ERA001
from oda_reader.exceptions import (
    BulkDownloadChallengeError,
    BulkDownloadHTTPError,
    BulkFileNotCachedError,
    BulkPayloadCorruptError,
    CodelistError,
    CodelistFetchError,
    CodelistShapeError,
    CodelistSourceError,
    CodelistValidationError,
    CRDFSchemaError,
)
from oda_reader.multisystem import bulk_download_multisystem, download_multisystem
from oda_reader.tools import get_available_filters

install_legacy_logger_name()

# Each shim emits a one-time-per-session DeprecationWarning when oda_data 2.x
# or earlier is also imported (umbrella users should migrate to
# oda_data.cache.*). Standalone oda_reader users and oda_data 3 users see no
# warning.
_WARNED_SHIMS: set[str] = set()


def _oda_data_before_3_imported() -> bool:
    """True when oda_data is imported and its installed version is below 3.

    An imported oda_data with no installed distribution counts as below 3.
    """
    if "oda_data" not in sys.modules:
        return False
    try:
        installed = version("oda_data")
    except PackageNotFoundError:
        return True
    major = installed.split(".", 1)[0]
    return not (major.isdigit() and int(major) >= 3)


def _warn_once_if_oda_data_imported(name: str, replacement: str) -> None:
    if name in _WARNED_SHIMS or not _oda_data_before_3_imported():
        return
    warnings.warn(
        f"oda_reader.{name} is deprecated for users who also import oda_data; "
        f"use {replacement} for the umbrella API. This shim is preserved for "
        "standalone oda_reader users through 1.x and removed in 2.0.",
        DeprecationWarning,
        stacklevel=3,
    )
    _WARNED_SHIMS.add(name)


def _make_deprecation_shim(
    name: str, replacement: str, impl: Callable[..., Any], one_liner: str
) -> Callable[..., Any]:
    def shim(*args: Any, **kwargs: Any) -> Any:
        _warn_once_if_oda_data_imported(name, replacement)
        return impl(*args, **kwargs)

    shim.__name__ = name
    shim.__qualname__ = name
    shim.__doc__ = (
        f"{one_liner} Deprecated under the oda_data umbrella; use {replacement}."
    )
    return shim


clear_cache = _make_deprecation_shim(
    "clear_cache",
    "oda_data.cache.clear('all')",
    _impl_clear_cache,
    "Clear the cache directory.",
)
set_cache_dir = _make_deprecation_shim(
    "set_cache_dir",
    "oda_data.set_cache_root() or the ODA_DATA_CACHE_DIR env var",
    _impl_set_cache_dir,
    "Set a custom cache directory path.",
)
enable_cache = _make_deprecation_shim(
    "enable_cache",
    "oda_data.cache.enable_cache('all')",
    _impl_enable_cache,
    "Enable caching globally.",
)
disable_cache = _make_deprecation_shim(
    "disable_cache",
    "oda_data.cache.disable_cache('all')",
    _impl_disable_cache,
    "Disable caching globally.",
)


__all__ = [
    # Boundary contract
    "BulkPayloadCorruptError",
    "BulkDownloadHTTPError",
    "BulkDownloadChallengeError",
    "BulkFileNotCachedError",
    "CodelistError",
    "CodelistFetchError",
    "CodelistSourceError",
    "CodelistShapeError",
    "CodelistValidationError",
    "CRDFSchemaError",
    # Data download
    "QueryBuilder",
    "download_dac1",
    "bulk_download_dac1",
    "download_dac2a",
    "bulk_download_dac2a",
    "download_dac2b",
    "bulk_download_dac2b",
    "download_multisystem",
    "bulk_download_multisystem",
    "download_crs",
    "bulk_download_crs",
    "download_crs_file",
    "download_cpa",
    "download_cpa_file",
    "download_aiddata",
    "download_crdf",
    "download_crdf_file",
    "list_crdf_files",
    "get_available_filters",
    # Local Parquet tables
    "scan",
    "lease",
    "release",
    "label_release",
    "release_info",
    "ReleaseInfo",
    "ScannedTable",
    "TableLease",
    # Cache configuration
    "get_cache_dir",
    "set_cache_dir",
    "reset_cache_dir",
    # HTTP cache management
    "enable_http_cache",
    "disable_http_cache",
    "clear_http_cache",
    "get_http_cache_info",
    # Version discovery cache
    "clear_version_cache",
    # DataFrame and bulk cache managers
    "cache_info",
    "BulkFileInfo",
    "dataframe_cache",
    "bulk_cache_manager",
    "register_bulk_file",
    # Rate limiting
    "API_RATE_LIMITER",
    # Legacy (backward compatibility - deprecated for oda_data users)
    "enable_cache",
    "disable_cache",
    "clear_cache",
    "enforce_cache_limits",
    "cache_dir",
]
