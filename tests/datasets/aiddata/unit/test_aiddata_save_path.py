from pathlib import Path

import pytest

from oda_reader import aiddata, cpa, crs, dac1, dac2a, dac2b, multisystem


def _no_fetch(*args, **kwargs):
    raise AssertionError("fetched before the save path was checked")


@pytest.fixture
def no_fetch(monkeypatch):
    monkeypatch.setattr(aiddata, "bulk_download_aiddata", _no_fetch)


@pytest.mark.parametrize(
    "save_to_path",
    [
        Path("s3://bucket/out.parquet"),
        "s3:/bucket/out.parquet",
        "s3:\\bucket\\out.parquet",
    ],
    ids=["path", "one_slash", "backslash"],
)
def test_collapsed_url_is_rejected_before_fetch(save_to_path, no_fetch):
    with pytest.raises(ValueError):
        aiddata.download_aiddata(save_to_path=save_to_path)


def test_intact_url_string_passes_the_check(no_fetch):
    aiddata._check_save_path("s3://bucket/out.parquet")


def test_directory_output_is_rejected_before_fetch(tmp_path, no_fetch):
    with pytest.raises(ValueError):
        aiddata.download_aiddata(save_to_path=tmp_path)


def test_file_as_parent_is_rejected_before_fetch(tmp_path, no_fetch):
    parent = tmp_path / "file"
    parent.write_text("x")
    with pytest.raises(ValueError):
        aiddata.download_aiddata(save_to_path=parent / "out.parquet")


@pytest.mark.parametrize(
    ("module", "name", "args"),
    [
        (cpa, "download_cpa_file", (2022,)),
        (crs, "download_crs_file", (2022,)),
        (crs, "bulk_download_crs", ()),
        (dac1, "bulk_download_dac1", ()),
        (dac2a, "bulk_download_dac2a", ()),
        (dac2b, "bulk_download_dac2b", ()),
        (multisystem, "bulk_download_multisystem", ()),
    ],
)
def test_public_bulk_functions_reject_url_before_resolving(
    module, name, args, monkeypatch
):
    monkeypatch.setattr(module, "_resolve_and_probe_bulk_file", _no_fetch)
    monkeypatch.setattr(module, "_bulk_download_parquet", _no_fetch)
    with pytest.raises(ValueError):
        getattr(module, name)(*args, save_to_path="gs://bucket/x")
