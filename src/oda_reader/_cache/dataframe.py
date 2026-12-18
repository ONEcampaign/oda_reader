"""DataFrame caching layer for processed query results.

This module provides a second-tier cache on top of HTTP caching. It caches
the final processed DataFrames with cache keys that include preprocessing
parameters (pre_process, dotstat_codes), solving the correctness issue where
different preprocessing options would return cached data incorrectly.

Architecture:
- HTTP cache (requests-cache): Caches raw API responses
- DataFrame cache (this module): Caches processed DataFrames

This two-tier approach prevents cache explosion while maintaining correctness.
"""

import contextlib
import hashlib
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

import pandas as pd

from oda_reader._cache.config import (
    _HOSTNAME,
    get_dataframe_cache_dir,
    register_cache_dir_change_listener,
)

logger = logging.getLogger(__name__)

# An entry is read again from the API after a week, as the HTTP cache does.
_MAX_AGE_SECONDS = 604800


def _make_cache_key(
    dataflow_id: str,
    dataflow_version: str,
    url: str,
    pre_process: bool,
    dotstat_codes: bool,
    **kwargs: Any,
) -> str:
    """Generate a deterministic cache key for a DataFrame query.

    The key includes all parameters that affect the final DataFrame:
    - dataflow_id and version
    - URL (includes filters and time period)
    - pre_process flag
    - dotstat_codes flag
    - Any other kwargs

    Args:
        dataflow_id: The dataflow identifier
        dataflow_version: The dataflow version
        url: The API URL (includes filters)
        pre_process: Whether preprocessing was applied
        dotstat_codes: Whether dotstat code conversion was applied
        **kwargs: Additional parameters

    Returns:
        str: A hash-based cache key
    """
    # Build a dict of all parameters that affect the result
    params = {
        "dataflow_id": dataflow_id,
        "dataflow_version": dataflow_version,
        "url": url,
        "pre_process": pre_process,
        "dotstat_codes": dotstat_codes,
        **kwargs,
    }

    # default=str so non-JSON-serializable kwargs (Path, datetime, ...) hash
    # by their str() rather than crashing inside the cache layer.
    params_json = json.dumps(params, sort_keys=True, default=str)

    # 16 hex chars = 64 bits of namespace; ample for any realistic workload.
    return hashlib.sha256(params_json.encode()).hexdigest()[:16]


def _is_expired(cache_file: Path) -> bool:
    return time.time() - cache_file.stat().st_mtime > _MAX_AGE_SECONDS


class DataFrameCache:
    """Simple file-based cache for processed DataFrames.

    Uses parquet files for efficient storage and fast loading.
    """

    def __init__(self, cache_dir: Path | None = None) -> None:
        """Initialize DataFrame cache.

        Args:
            cache_dir: Directory for cache storage. If None, uses get_dataframe_cache_dir().
        """
        self.cache_dir = cache_dir or get_dataframe_cache_dir()
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._enabled = True

    def get(
        self,
        dataflow_id: str,
        dataflow_version: str,
        url: str,
        pre_process: bool,
        dotstat_codes: bool,
        **kwargs: Any,
    ) -> pd.DataFrame | None:
        """Get a cached DataFrame if it exists and is at most seven days old.

        Args:
            dataflow_id: The dataflow identifier
            dataflow_version: The dataflow version
            url: The API URL
            pre_process: Whether preprocessing was applied
            dotstat_codes: Whether dotstat code conversion was applied
            **kwargs: Additional parameters

        Returns:
            DataFrame if cached, None otherwise
        """
        if not self._enabled:
            return None

        cache_key = _make_cache_key(
            dataflow_id=dataflow_id,
            dataflow_version=dataflow_version,
            url=url,
            pre_process=pre_process,
            dotstat_codes=dotstat_codes,
            **kwargs,
        )

        cache_file = self.cache_dir / f"{cache_key}.parquet"

        try:
            if _is_expired(cache_file):
                return None
            logger.info(f"Loading DataFrame from cache (key: {cache_key})")
            return pd.read_parquet(cache_file)
        except FileNotFoundError:
            # Never cached, or deleted by another process since it expired.
            return None
        except Exception as e:
            logger.warning(f"Failed to load cached DataFrame: {e}")
            # If corrupted, delete it
            cache_file.unlink(missing_ok=True)
            return None

    def set(
        self,
        df: pd.DataFrame,
        dataflow_id: str,
        dataflow_version: str,
        url: str,
        pre_process: bool,
        dotstat_codes: bool,
        **kwargs: Any,
    ) -> None:
        """Cache a processed DataFrame and delete the entries that have expired.

        Args:
            df: The DataFrame to cache
            dataflow_id: The dataflow identifier
            dataflow_version: The dataflow version
            url: The API URL
            pre_process: Whether preprocessing was applied
            dotstat_codes: Whether dotstat code conversion was applied
            **kwargs: Additional parameters
        """
        if not self._enabled:
            return

        cache_key = _make_cache_key(
            dataflow_id=dataflow_id,
            dataflow_version=dataflow_version,
            url=url,
            pre_process=pre_process,
            dotstat_codes=dotstat_codes,
            **kwargs,
        )

        cache_file = self.cache_dir / f"{cache_key}.parquet"

        # Cache writes are best-effort: a full disk or unwritable cache dir
        # must not turn a successful download into a user-visible failure.
        # We still write atomically (tmp + rename) so a crash mid-write can't
        # leave a half-baked parquet at the destination.
        tmp_path = Path(f"{cache_file}.tmp-{_HOSTNAME}-{os.getpid()}")
        try:
            df.to_parquet(tmp_path)
            tmp_path.replace(cache_file)
            logger.info(f"Cached DataFrame (key: {cache_key})")
        except Exception as e:
            tmp_path.unlink(missing_ok=True)
            logger.warning(f"Failed to cache DataFrame: {e}")

        for entry in self.cache_dir.glob("*.parquet"):
            with contextlib.suppress(OSError):
                if _is_expired(entry):
                    entry.unlink(missing_ok=True)

    def clear(self) -> None:
        """Clear all cached DataFrames."""
        for cache_file in self.cache_dir.glob("*.parquet"):
            cache_file.unlink(missing_ok=True)
        logger.info("DataFrame cache cleared")

    def stats(self) -> dict[str, Any]:
        """Get cache statistics.

        Returns:
            Dict with total_entries and total_size_mb
        """
        cache_files = list(self.cache_dir.glob("*.parquet"))
        total_size = sum(f.stat().st_size for f in cache_files if f.exists())

        return {
            "total_entries": len(cache_files),
            "total_size_mb": total_size / (1024 * 1024),
        }

    def enable(self) -> None:
        """Enable DataFrame caching."""
        self._enabled = True

    def disable(self) -> None:
        """Disable DataFrame caching."""
        self._enabled = False


_DATAFRAME_CACHE: DataFrameCache | None = None


def dataframe_cache() -> DataFrameCache:
    """Get the global DataFrame cache singleton.

    Returns:
        DataFrameCache: The global cache instance
    """
    global _DATAFRAME_CACHE
    if _DATAFRAME_CACHE is None:
        _DATAFRAME_CACHE = DataFrameCache()
    return _DATAFRAME_CACHE


def _reset_dataframe_cache() -> None:
    """Reset the singleton so the next access rebuilds against the current cache dir."""
    global _DATAFRAME_CACHE
    _DATAFRAME_CACHE = None


register_cache_dir_change_listener(_reset_dataframe_cache)
