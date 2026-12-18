"""Integration tests for CPA dataset."""

import pytest

from oda_reader import download_cpa, download_cpa_file, enable_http_cache


@pytest.mark.integration
@pytest.mark.slow
class TestCPAIntegration:
    """End-to-end tests for CPA with real API."""

    def test_cpa_basic_query(self):
        """Test CPA raw API query returns project-level data."""
        enable_http_cache()

        # Small query: Ireland's CPA data for 2022. The US takes the OECD minutes.
        # CPA defaults to microdata=True (MD_DIM=DD, project-level).
        # Using pre_process=False and dotstat_codes=False to test raw API output.
        df = download_cpa(
            start_year=2022,
            end_year=2022,
            filters={"donor": "IRL"},
            pre_process=False,
            dotstat_codes=False,
        )

        assert df is not None
        assert len(df) > 0
        # Raw API columns
        assert "TIME_PERIOD" in df.columns
        assert "OBS_VALUE" in df.columns

    def test_cpa_file_matches_the_api(self):
        """Each 2023 activity of one donor in one recipient agrees, in millions.

        The 2023 file is one the OECD has published with extra delimiters, which
        put activity IDs under other columns and left some totals unchanged.
        """
        api = download_cpa(
            start_year=2023,
            end_year=2023,
            filters={"donor": "IRL", "recipient": "MWI"},
            pre_process=False,
            dotstat_codes=False,
        )
        file = download_cpa_file(2023)

        api_rows = api.query("FLOW_TYPE == 'D' and PRICE_BASE == 'V'")
        file_rows = file.query("DEDonorCode == 'IRL' and DERecipientCode == 'MWI'")
        api_totals = api_rows.groupby(api_rows["OECD_ID"].astype(str))[
            "OBS_VALUE"
        ].sum()
        file_totals = file_rows.groupby(file_rows["OECD_ID"].astype(str))[
            "USD_Extended"
        ].sum()
        assert api_totals.sum() > 0
        assert file_totals.to_dict() == pytest.approx(api_totals.to_dict(), abs=1e-5)

    @pytest.mark.slow
    def test_cpa_processed_query(self):
        """Test CPA processed query applies schema translation and dotstat codes."""
        enable_http_cache()

        # Processed path: pre_process=True, dotstat_codes=True (defaults).
        df = download_cpa(
            start_year=2022,
            end_year=2022,
            filters={"donor": "IRL"},
        )

        assert df is not None
        assert len(df) > 0
