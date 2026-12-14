import re
from pathlib import Path

import pandas as pd

from oda_reader._cache import cache_info
from oda_reader.common import _is_url_path
from oda_reader.download.download_tools import (
    bulk_download_aiddata,
)
from oda_reader.schemas.schema_tools import (
    convert_dtypes,
    preprocess,
    read_schema_translation,
)


def filter_years(
    df: pd.DataFrame,
    start_year: int | None = None,
    end_year: int | None = None,
) -> pd.DataFrame:
    """Filters a dataframe by year range. If the provided time range is not a subset of the available years, it returns
    the entire dataframe.
    Args:
        df: the DataFrame to filter
        start_year: the range of years to filter by, inclusive. If None, no filtering is applied.
        end_year: the range of years to filter by, inclusive. If None, no filtering is applied.

    Returns:
        df: the filtered DataFrame
    """

    available_years = set(df["Commitment Year"].dropna().unique())

    if start_year and (start_year not in available_years):
        raise ValueError(
            f"Provided start year {start_year} is not available in the data. "
            f"Available years are: {available_years}"
        )
    if end_year and (end_year not in available_years):
        raise ValueError(
            f"Provided end year {end_year} is not available in the data. "
            f"Available years are: {available_years}"
        )

    if start_year:
        df = df.loc[lambda d: d["Commitment Year"] >= start_year]
    if end_year:
        df = df.loc[lambda d: d["Commitment Year"] <= end_year]

    return df.reset_index(drop=True)


_INTACT_URL_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]+://")


def _check_save_path(save_to_path: Path | str | None) -> None:
    """Raise ValueError before any download if *save_to_path* cannot be written.

    An intact URL string (``scheme://...``) passes to pandas. A ``Path`` collapses
    ``//`` to ``/``, which pandas no longer reads as a URL, so a collapsed form
    is rejected. A local path needs a parent directory and must not be a directory.
    """
    if not save_to_path:
        return
    if _is_url_path(save_to_path):
        if isinstance(save_to_path, str) and _INTACT_URL_RE.match(save_to_path):
            return
        raise ValueError(
            "save_to_path looks like a URL that lost its '//'; pass the URL as a "
            f"str: {str(save_to_path)!r}."
        )
    local = Path(save_to_path).expanduser()
    if local.is_dir():
        raise ValueError(f"save_to_path is a directory: {str(save_to_path)!r}.")
    if not local.parent.is_dir():
        raise ValueError(
            f"The directory of save_to_path does not exist: {str(save_to_path)!r}."
        )


@cache_info
def download_aiddata(
    save_to_path: Path | str | None = None,
    start_year: int | None = None,
    end_year: int | None = None,
    pre_process: bool = True,
) -> pd.DataFrame | None:
    """
    Download the AidData from the website.

    Args:
        save_to_path (Path | str): Parquet file to save the data to, local or a URL
            that pandas can write (such as ``gs://bucket/x.parquet``). The parent
            directory of a local path must exist.
        start_year (int): The start year of the data to return. This will filter based on commitment year. Optional
        end_year (int): The end year of the data to return. This will filter base on commitment year. Optional
        pre_process (bool): Whether to preprocess the data. Defaults to True.
    Returns:
        pd.DataFrame: The adiData data.

    Raises:
        ValueError: If `save_to_path` is a URL that a `Path` or a single-slash string
            has collapsed (such as ``s3:/bucket/x``), a directory, or a local path
            whose parent is not a directory.

    """

    _check_save_path(save_to_path)

    # Get data
    df = bulk_download_aiddata()

    # Filter years, if needed
    df = filter_years(df=df, start_year=start_year, end_year=end_year)

    # get scheme for dtypes and column names
    schema = read_schema_translation(version="aidData")

    # Convert dtypes
    df = convert_dtypes(df, schema=schema)

    # rename/remove columns, convert bool columns
    if pre_process:
        df = preprocess(df, schema)

    # remove columns where all rows are NaN
    df = df.dropna(axis=1, how="all")

    if save_to_path:
        df.to_parquet(save_to_path)
        return None

    return df
