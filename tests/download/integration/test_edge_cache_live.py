"""Live checks that the OECD answers at the addresses ODA Reader builds.

The OECD's caches answer by address. These tests fail when the OECD refuses or
ignores the stamp that makes an address new, so a copy from the cache is served
as current. About eight requests in all.
"""

import io
import logging
import random

import pandas as pd
import pytest
import requests

from oda_reader._http_primitives import DEFAULT_HEADERS
from oda_reader.download.download_tools import (
    BULK_DATASETS,
    _address_past_edge,
    _probe_bulk_file,
    get_bulk_file_url,
)
from oda_reader.download.query_builder import QueryBuilder
from oda_reader.download.version_discovery import (
    find_newest_constraint,
    read_latest_listing,
)

pytestmark = pytest.mark.integration

_MAX_AGE_SECONDS = 60


def _random_time() -> str:
    """A time of day, so that the address has no copy in the OECD's cache."""
    rng = random.SystemRandom()
    return f"{rng.randrange(24):02d}:{rng.randrange(60):02d}:{rng.randrange(60):02d}"


@pytest.mark.parametrize(
    ("dataflow_id", "dataset"),
    [("DSD_CRS@DF_CRS", "crs"), ("DSD_DAC1@DF_DAC1", "dac1")],
)
def test_structure_lookups_are_confirmed(
    dataflow_id: str, dataset: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A stamped lookup is answered by the OECD, with the bulk label in it."""
    constraint = find_newest_constraint(dataflow_id, force_refresh=True)
    assert constraint.confirmed, constraint.problem

    label = BULK_DATASETS[dataset][1]
    with caplog.at_level(logging.WARNING):
        listing = read_latest_listing(dataflow_id, refresh=True)
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert label in listing.text


def test_bulk_file_address_reaches_the_origin() -> None:
    """A stamped bulk-file address gets a validator and a fresh answer."""
    flow_url, label = BULK_DATASETS["dac1"]
    url = get_bulk_file_url(flow_url, label)

    stamp = "".join(str(random.SystemRandom().randrange(10)) for _ in range(14))
    probe = _probe_bulk_file(url, stamp=stamp)
    if probe.refused:
        pytest.skip("The OECD's file host refused this client.")
    assert probe.validator is not None

    response = requests.get(
        _address_past_edge(url, stamp),
        headers={**DEFAULT_HEADERS, "Range": "bytes=0-0"},
        stream=True,
        timeout=(10, 30),
    )
    try:
        if response.status_code in (403, 429):
            pytest.skip("The OECD's file host refused this client.")
        assert response.status_code in (200, 206)
        assert int(response.headers.get("Age", "0") or 0) <= _MAX_AGE_SECONDS
    finally:
        response.close()


def _read_rows(url: str) -> pd.DataFrame:
    response = requests.get(url, headers=DEFAULT_HEADERS, timeout=(10, 120))
    response.raise_for_status()
    df = pd.read_csv(io.StringIO(response.text), dtype=str)
    return df.sort_values(list(df.columns)).reset_index(drop=True)


def test_data_end_with_a_time_of_day_returns_the_year() -> None:
    """A year's end with a time of day cuts no row of the year and adds none."""

    def query(end: str) -> str:
        builder = QueryBuilder("DSD_CRS@DF_CRS")
        builder.set_filter(builder.build_crs_filter(donor="IRL", recipient="KEN"))
        return builder.set_time_period(start=2023, end=end).build_query()

    first = _read_rows(query(f"2023-12-31T{_random_time()}"))
    second = _read_rows(query(f"2024-12-31T{_random_time()}"))

    assert len(first) > 0
    assert set(first["TIME_PERIOD"]) == {"2023"}
    second = second[second["TIME_PERIOD"] == "2023"].reset_index(drop=True)
    pd.testing.assert_frame_equal(first, second)
