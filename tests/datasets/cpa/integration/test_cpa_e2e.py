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
        """One donor's 2023 disbursements to one recipient agree, in millions."""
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
        assert file_rows["USD_Extended"].sum() == pytest.approx(
            api_rows["OBS_VALUE"].sum(), rel=1e-3
        )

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
