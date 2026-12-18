import logging
import typing
from math import isclose
from pathlib import Path

import pandas as pd

from oda_reader._cache import cache_info
from oda_reader.common import _reject_url_save_path
from oda_reader.download.download_tools import (
    _CSV_ITERATOR_CHUNK_SIZE,
    CPA_FLOW_URL,
    _atomic_write,
    _bulk_download_parquet,
    _resolve_and_probe_bulk_file,
    download,
)

logger = logging.getLogger(__name__)

DATAFLOW_ID: str = "DSD_CPA@DF_CRS_CPA"

# CPA filter structure (dimension order mirrors CRS):
# donor, recipient, sector, measure, channel,
# modality, flow_type, price_base, md_dim, md_id, unit_measure,
# time_period


_USD_COLUMNS = [
    "USD_Commitment",
    "USD_Commitment_Defl",
    "USD_Extended",
    "USD_Extended_Defl",
]
_COMMITMENT_PARTS_IN_MILLIONS = [
    "Amount_Tied_USD_million",
    "Amount_Untied_USD_million",
    "Amount_Partially_Untied_USD_million",
]


def _to_millions(data: pd.DataFrame) -> pd.DataFrame:
    """Convert the USD columns of a CPA file to millions of US dollars.

    The OECD publishes them in thousands. The unit is read from each file, since
    a commitment equals the sum of its tied, untied and partially untied amounts,
    which are in millions.

    Raises:
        ValueError: If the commitments are in neither thousands nor millions.
    """
    parts = data[_COMMITMENT_PARTS_IN_MILLIONS].sum(axis="columns")
    units_per_million = (data["USD_Commitment"] / parts)[parts != 0].median()
    if isclose(units_per_million, 1, rel_tol=0.01):
        return data
    if not isclose(units_per_million, 1000, rel_tol=0.01):
        raise ValueError(
            "The CPA file's USD columns are in neither thousands nor millions of "
            f"dollars: a commitment is {units_per_million} times its tied and "
            "untied amounts in millions."
        )
    return data.assign(**{column: data[column] / 1000 for column in _USD_COLUMNS})


def download_cpa_file(
    year: int | str,
    save_to_path: Path | str | None = None,
    *,
    as_iterator: bool = False,
    use_raw_cache: bool = True,
) -> pd.DataFrame | None | typing.Iterator[pd.DataFrame]:
    """
    Download a year of CPA (Country Programmable Aid) data from the bulk download service.

    The OECD publishes one file per year, from 2010 on. `download_cpa` reads the
    API, which holds fewer years but can hold newer data for them, since the
    OECD updates the two separately.

    The USD columns are in millions of US dollars, as in `download_cpa` and the
    CRS files. The OECD publishes these files in thousands.

    Args:
        year: The year of CPA data to download.
        save_to_path: The folder to save the file to, as `crscpa_<year>_data.parquet`.
            Optional. If not provided, a DataFrame is returned.
        as_iterator: If ``True`` yields ``DataFrame`` chunks instead of a single ``DataFrame``.
        use_raw_cache: If False, the raw zip is downloaded to a temporary directory and
            deleted after extraction. Each call hits the network. Validation still runs.

    Returns:
        pd.DataFrame | Iterator[pd.DataFrame] | None

    Raises:
        RuntimeError: If the OECD lists no CPA file for `year`.
        ValueError: If the file's USD columns are in an unknown unit, or a record
            does not have the number of fields the header names. The OECD has
            published CPA files with extra delimiters inside their records, which
            move the later fields to the wrong columns.
        BulkDownloadChallengeError: If the OECD's file host challenges the
            download. Register a browser download with `register_bulk_file`, then
            call this function again. `bulk_download_parquet` returns the file as
            published, in thousands and without the check of its records.

    """

    _reject_url_save_path(save_to_path, name="save_to_path")

    label = f"CRS CPA {year} (dotStat format)"
    url, probe = _resolve_and_probe_bulk_file(flow_url=CPA_FLOW_URL, label=label)
    data = _to_millions(
        _bulk_download_parquet(
            url=url,
            use_raw_cache=use_raw_cache,
            flow_url=CPA_FLOW_URL,
            label=label,
            probe=probe,
            fixed_width=True,
        )
    )

    if as_iterator:
        return (
            data.iloc[start : start + _CSV_ITERATOR_CHUNK_SIZE].reset_index(drop=True)
            for start in range(0, len(data), _CSV_ITERATOR_CHUNK_SIZE)
        )
    if save_to_path:
        folder = Path(save_to_path).expanduser().resolve()
        folder.mkdir(parents=True, exist_ok=True)
        _atomic_write(folder / f"crscpa_{year}_data.parquet", data.to_parquet)
        return None
    return data


@cache_info
def download_cpa(
    start_year: int | None = None,
    end_year: int | None = None,
    filters: dict | None = None,
    pre_process: bool = True,
    dotstat_codes: bool = True,
    dataflow_version: str | None = None,
) -> pd.DataFrame:
    """
    Download the CPA (Country Programmable Aid) data from the API.

    CPA is sourced directly from the OECD (`DSD_CPA@DF_CRS_CPA`), activity-level,
    and uses the same schema as CRS. Defaults to project-level microdata (`MD_DIM=DD`).

    Args:
        start_year (int): The start year of the data to download. Optional
        end_year (int): The end year of the data to download. Optional
        filters (dict): Optional filters to pass to the download.
        pre_process (bool): Whether to preprocess the data. Defaults to True. Preprocessing makes it comply with the .stat schema.
        dotstat_codes (bool): Whether to convert the donor codes to the .stat schema.
        dataflow_version (str | None): The dataflow version to read. Defaults to the latest version with data.

    Note:
        CPA has no grant-equivalent dataflow, so ``as_grant_equivalent`` is not
        available (unlike ``download_crs``).

    Returns:
        pd.DataFrame: The CPA data.

    """

    logger.info("Downloading CPA data. This may take a while — the OECD API is slow.")

    if filters is None:
        filters = {}

    if filters.get("microdata") is False:
        warning_message = "\nYou have requested aggregates.\n"
        warnings = [w for w in ("channel", "modality") if w not in filters]

        if warnings:
            warning_message += "\n".join(
                f"Unless you specify {w}: '_T', the data will contain duplicates."
                for w in warnings
            )

        logger.warning(warning_message)

    df = download(
        version="cpa",
        dataflow_id=DATAFLOW_ID,
        dataflow_version=dataflow_version,
        start_year=start_year,
        end_year=end_year,
        filters=filters,
        pre_process=pre_process,
        dotstat_codes=dotstat_codes,
    )

    df = df.dropna(axis=1, how="all")

    return df
