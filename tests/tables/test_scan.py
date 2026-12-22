"""Tests for `scan`, `lease`, `release`, `label_release` and `cache_info`.

The bulk files are recorded zip fixtures.
"""

import dataclasses
import hashlib
import json
import logging
import shutil
import socket
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest import mock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

import oda_reader
from oda_reader import (
    BulkFileInfo,
    BulkFileNotCachedError,
    ReleaseInfo,
    cache_info,
    label_release,
    lease,
    register_bulk_file,
    release,
    release_info,
    scan,
)
from oda_reader._cache.config import get_cache_dir
from oda_reader._cache.manager import (
    ISO_FORMAT,
    CacheManager,
    Delivery,
    _payload_id,
    bulk_cache_manager,
)
from oda_reader._http_primitives import edge_stamp
from oda_reader.download import download_tools
from oda_reader.download.download_tools import BulkProbe, _parse_ext_resource_entries
from oda_reader.download.mirror import (
    MIRROR_ENV_VAR,
    MirrorFile,
    MirrorManifest,
    object_url,
)
from oda_reader.exceptions import BulkDownloadChallengeError
from oda_reader.schemas.bulk_columns import (
    MULTISYSTEM_COLUMNS,
    converted_columns,
)

_FIXTURES = Path(__file__).parents[1] / "fixtures"
_BASE = "https://webfs-dcd.oecd.org/files/dotStat"
_URLS = {
    "dac1": f"{_BASE}/DSD_DAC1/Table1_Data.zip",
    "dac2a": f"{_BASE}/DSD_DAC2/Table2a_Data.zip",
    "dac2b": f"{_BASE}/DSD_DAC2/Table2b_Data.zip",
    "multisystem": f"{_BASE}/DSD_MULTI/MultiSystem%20entire%20dataset.zip",
    "crs": f"{_BASE}/DSD_CRS/CRS.parquet",
}
_ZIPS = {
    "dac1": _FIXTURES / "bulk" / "Table1_Data.zip",
    "dac2a": _FIXTURES / "bulk" / "Table2a_Data.zip",
    # DAC2B's bulk CSV has the same header as DAC2A's.
    "dac2b": _FIXTURES / "bulk" / "Table2a_Data.zip",
    "multisystem": _FIXTURES / "bulk" / "MultiSystem entire dataset.zip",
}
_CRS_FRAME = pd.DataFrame({"donor_code": [1, 2], "usd_disbursement": [1.5, 2.5]})
_MIRROR_BASE = "https://mirror.example.org/oecd/"

# The converted columns for each dataset, in file order. oda-data builds its
# views on these names, so a change here is a breaking change.
_DOTSTAT_TYPES = {
    "donor_code": pa.int32(),
    "donor_name": pa.string(),
    "recipient_code": pa.int32(),
    "recipient_name": pa.string(),
    "part_code": pa.int32(),
    "part_name": pa.string(),
    "aidtype_code": pa.int32(),
    "aid_type": pa.string(),
    "flows_code": pa.int32(),
    "fund_flows": pa.string(),
    "amounttype_code": pa.string(),
    "data_type_code": pa.string(),
    "amount_type": pa.string(),
    "year": pa.int32(),
    "value": pa.float64(),
    "flags": pa.string(),
}
_PINNED_COLUMNS = {
    "dac1": (
        "donor_code",
        "donor_name",
        "part_code",
        "part_name",
        "aidtype_code",
        "aid_type",
        "flows_code",
        "fund_flows",
        "amounttype_code",
        "amount_type",
        "year",
        "value",
        "flags",
    ),
    "dac2a": (
        "recipient_code",
        "recipient_name",
        "donor_code",
        "donor_name",
        "part_code",
        "part_name",
        "aidtype_code",
        "aid_type",
        "data_type_code",
        "amount_type",
        "year",
        "value",
        "flags",
    ),
    "multisystem": (
        "year",
        "donor_code",
        "donor_name",
        "agency_name",
        "amount",
        "flow_type",
        "amount_type",
        "aid_to_or_thru",
        "channel_code",
        "channel_name",
        "channel_reported_name",
        "channel_category_code",
        "channel_category_name",
        "recipient_code",
        "recipient_name",
        "purpose_code",
        "purpose_name",
        "short_description",
        "gender",
        "environment",
        "ftc",
        "pba",
        "investment_project",
        "biodiversity",
        "climate_mitigation",
        "climate_adaptation",
        "desertification",
        "region_name",
        "incomegroup_name",
        "flow_code",
        "flow_name",
        "aid_t",
        "aid_t_name",
        "sector_code",
        "sector_name",
        "geography",
        "project_title",
        "long_description",
        "crs_id",
        "project_number",
    ),
}
_PINNED_COLUMNS["dac2b"] = _PINNED_COLUMNS["dac2a"]
# The first data row of each fixture, for the pinned Multisystem fields and
# the DAC tables' codes and amounts.
_FIRST_ROWS = {
    "dac1": {
        "donor_code": 20011,
        "donor_name": "DAC EU Members, Total",
        "part_code": 1,
        "aidtype_code": 12110,
        "flows_code": 1160,
        "amounttype_code": "A",
        "year": 2019,
        "value": 172.09,
        "flags": None,
    },
    "dac2a": {
        "recipient_code": 880,
        "recipient_name": "Samoa",
        "donor_code": 20001,
        "aidtype_code": 106,
        "data_type_code": "D",
        "year": 2014,
        "value": 30.531704,
    },
    "multisystem": {
        "year": 2011,
        "donor_code": 801,
        "donor_name": "Australia",
        "agency_name": "Australian Government",
        "channel_code": 40999,
        "recipient_code": 625,
        "purpose_code": 72040,
        "flow_type": "Commitments",
        "amount_type": "Constant prices",
        "aid_to_or_thru": "Contributions through",
        "amount": 5.382258,
        "short_description": None,
        "gender": 0,
        "ftc": None,
    },
}


class FakeHost:
    """Stands in for OECD: annotation lookup, version probe and file download."""

    def __init__(self, mocker, crs_parquet: Path) -> None:
        self.tokens = {dataset: f"etag-{dataset}-1" for dataset in _URLS}
        # The token a download delivers, when it differs from the probe's.
        self.delivered: dict[str, str | None] = {}
        # The Last-Modified header a probe's or a download's response carries.
        self.last_modified: str | None = None
        # The release id each annotation label carries; DAC labels carry none.
        self.label_releases = {"crs": "v20260803", "multisystem": "v20261006-1"}
        self.urls = dict(_URLS)
        self.payloads = {**_ZIPS, "crs": crs_parquet}
        # Datasets whose probe and download OECD challenges, and the
        # mirror's objects.
        self.challenged: set[str] = set()
        self.mirror_objects: dict[str, Path] = {}
        self.resolve = mocker.patch(
            "oda_reader._tables._resolve_bulk_file", side_effect=self._resolve
        )
        self.probe = mocker.patch(
            "oda_reader._tables._probe_bulk_file", side_effect=self._probe
        )
        self.download = mocker.patch(
            "oda_reader.download.download_tools._stream_to_file",
            side_effect=self._download,
        )

    def _dataset(self, url: str) -> str:
        return next(name for name, known in self.urls.items() if known == url)

    def _resolve(self, flow_url, label, latest_flow=None, **_kwargs):
        dataset = next(
            name
            for name, annotation in oda_reader.download.download_tools.BULK_DATASETS.items()
            if annotation == (flow_url, label)
        )
        return self.urls[dataset], self.label_releases.get(dataset)

    def _probe(self, url, *, stamp):
        dataset = self._dataset(url)
        if dataset in self.challenged:
            return BulkProbe(None, refused=True)
        token = self.tokens[dataset]
        return BulkProbe(
            None if token is None else (token, "etag"),
            last_modified=self.last_modified,
            stamp=stamp,
        )

    def _download(self, url, headers, path, validate=None, verify=None, **_kwargs):
        if url in self.mirror_objects:
            shutil.copyfile(self.mirror_objects[url], path)
            if verify is not None:
                verify(
                    path.stat().st_size, hashlib.sha256(path.read_bytes()).hexdigest()
                )
            # R2's own validator and upload time, which must not be recorded.
            return Delivery('"r2-etag"', "etag", "Mon, 02 Nov 2026 05:31:00 GMT")
        dataset = self._dataset(url)
        if dataset in self.challenged:
            raise BulkDownloadChallengeError(
                status_code=403, url=url, body="", cf_ray="ray-1"
            )
        shutil.copyfile(self.payloads[dataset], path)
        token = self.delivered.get(dataset, self.tokens[dataset])
        return None if token is None else Delivery(token, "etag", self.last_modified)


@pytest.fixture
def crs_parquet(tmp_path):
    path = tmp_path / "CRS.parquet"
    _CRS_FRAME.to_parquet(path)
    return path


@pytest.fixture
def host(mocker, crs_parquet):
    return FakeHost(mocker, crs_parquet)


@pytest.fixture
def mirror_copy(mocker, monkeypatch, host):
    """The DAC1 fixture zip on a fake mirror, last confirmed on OECD a day ago."""
    monkeypatch.setenv(MIRROR_ENV_VAR, _MIRROR_BASE)
    payload = _ZIPS["dac1"]
    sha = hashlib.sha256(payload.read_bytes()).hexdigest()
    entry = MirrorFile(
        token="etag-dac1-mirror",
        token_kind="etag",
        label_release=None,
        object=f"oecd/dac1/{sha}.zip",
        size=payload.stat().st_size,
        sha256=sha,
        checked_at=datetime.now(UTC) - timedelta(days=1),
        last_modified="Thu, 08 Oct 2026 09:15:00 GMT",
    )
    manifest = MirrorManifest(
        generated_at=entry.checked_at,
        attribution="OECD",
        files={_URLS["dac1"]: entry},
    )
    mocker.patch(
        "oda_reader.download.download_tools.fetch_manifest", return_value=manifest
    )
    host.mirror_objects[object_url(entry, base=_MIRROR_BASE)] = payload
    return entry


@pytest.fixture
def no_sockets(mocker):
    refuse = OSError("sockets blocked in test")
    return {
        "getaddrinfo": mocker.patch("socket.getaddrinfo", side_effect=refuse),
        "connect": mocker.patch.object(socket.socket, "connect", side_effect=refuse),
    }


def _age_records(*, days: float) -> None:
    """Move every bulk cache record's download time *days* into the past."""
    manifest_path = bulk_cache_manager().manifest_path
    manifest = json.loads(manifest_path.read_text())
    for record in manifest.values():
        downloaded = datetime.strptime(record["downloaded_at"], ISO_FORMAT)
        record["downloaded_at"] = (downloaded - timedelta(days=days)).strftime(
            ISO_FORMAT
        )
    manifest_path.write_text(json.dumps(manifest))


def _assert_no_network(no_sockets):
    no_sockets["getaddrinfo"].assert_not_called()
    no_sockets["connect"].assert_not_called()


@pytest.mark.unit
class TestConvertedColumns:
    @pytest.mark.parametrize("dataset", ["dac1", "dac2a", "dac2b", "multisystem"])
    def test_columns_are_pinned(self, host, dataset):
        table = scan(dataset)

        assert table.columns == _PINNED_COLUMNS[dataset]
        assert tuple(pq.read_schema(table.path).names) == table.columns
        folded = [name.casefold() for name in table.columns]
        assert len(set(folded)) == len(folded)

    @pytest.mark.parametrize("dataset", ["dac1", "dac2a", "dac2b"])
    def test_dotstat_types(self, host, dataset):
        schema = pq.read_schema(scan(dataset).path)

        assert {f.name: f.type for f in schema} == {
            name: _DOTSTAT_TYPES[name] for name in _PINNED_COLUMNS[dataset]
        }

    def test_multisystem_types(self, host):
        schema = pq.read_schema(scan("multisystem").path)

        expected = {
            column.name: column.type
            for column in MULTISYSTEM_COLUMNS.values()
            if column is not None
        }
        assert {f.name: f.type for f in schema} == expected

    @pytest.mark.parametrize("dataset", ["dac1", "dac2a", "multisystem"])
    def test_values_survive_conversion(self, host, dataset):
        table = pq.read_table(scan(dataset).path)

        assert table.num_rows == 5
        first = table.slice(0, 1).to_pylist()[0]
        expected = _FIRST_ROWS[dataset]
        assert {name: first[name] for name in expected} == pytest.approx(expected)

    def test_unknown_header_becomes_a_snake_case_string(self):
        columns = converted_columns(
            ["DonorCode", "NewMarker Flag"], MULTISYSTEM_COLUMNS
        )

        assert [c.name for c in columns.values()] == ["donor_code", "new_marker_flag"]
        assert columns["NewMarker Flag"].type == pa.string()

    def test_case_insensitive_collision_raises(self):
        with pytest.raises(ValueError, match="both convert to"):
            converted_columns(["DonorCode", "Donor Code"], MULTISYSTEM_COLUMNS)

    def test_row_groups_hold_a_fixed_row_count(self, host, mocker):
        mocker.patch("oda_reader._tables._ROW_GROUP_ROWS", 2)

        metadata = pq.ParquetFile(scan("dac1").path).metadata

        sizes = [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)]
        assert sizes == [2, 2, 1]
        assert metadata.row_group(0).column(0).statistics.has_min_max


@pytest.mark.unit
class TestScan:
    def test_crs_is_a_hard_link_to_the_cached_file(self, host):
        table = scan("crs")

        [info] = cache_info()
        assert table.path != info.path
        assert table.path.samefile(info.path)
        assert table.release == "etag-crs-1"
        assert table.label_release == "v20260803"
        assert table.columns == ("donor_code", "usd_disbursement")
        pd.testing.assert_frame_equal(pd.read_parquet(table.path), _CRS_FRAME)

    def test_crs_downloaded_earlier_gains_its_label_release_on_a_matching_token(
        self, host, crs_parquet
    ):
        register_bulk_file(
            crs_parquet, dataset="crs", url=_URLS["crs"], version="etag-crs-1"
        )

        table = scan("crs")

        assert table.release == "etag-crs-1"
        assert table.label_release == "v20260803"
        assert table.published is None
        host.download.assert_not_called()

    def test_crs_refetched_under_the_same_label_gets_a_new_token(self, host):
        first = scan("crs")

        host.tokens["crs"] = "etag-crs-2"
        second = scan("crs")

        assert host.download.call_count == 2
        assert second.label_release == first.label_release == "v20260803"
        assert second.release == "etag-crs-2"
        assert second.path != first.path

    def test_same_token_reuses_the_conversion(self, host, mocker):
        spy = mocker.spy(oda_reader._tables, "_write_parquet")

        first = scan("dac1")
        mtime = first.path.stat().st_mtime_ns
        second = scan("dac1")

        assert second == first
        assert second.release == "etag-dac1-1"
        assert second.path.stat().st_mtime_ns == mtime
        assert spy.call_count == 1
        assert host.download.call_count == 1

    @pytest.mark.parametrize("delivered", ["etag-dac1-B", None])
    def test_release_is_the_token_the_download_delivered(self, host, caplog, delivered):
        """A file republished between the probe and the download is labelled B."""
        host.tokens["dac1"] = "etag-dac1-A"
        host.delivered["dac1"] = delivered
        host.payloads = {**host.payloads, "dac1": _ZIPS["dac2a"]}

        table = scan("dac1")

        digest = hashlib.sha256(_ZIPS["dac2a"].read_bytes()).hexdigest()
        assert table.release == (delivered or f"sha256:{digest}")
        assert release("dac1", offline=True) == table.release
        assert "etag-dac1-A" in caplog.text

    @pytest.mark.parametrize(
        "dataset", ["dac1", "dac2a", "dac2b", "crs", "multisystem"]
    )
    def test_published_is_the_last_modified_date_of_the_delivering_response(
        self, host, dataset
    ):
        host.last_modified = "Tue, 07 Jul 2026 23:30:00 GMT"

        table = scan(dataset)

        assert table.published == date(2026, 7, 7)
        assert [info.published for info in cache_info()] == [date(2026, 7, 7)]

    def test_published_is_none_for_a_record_without_last_modified(self, host):
        host.last_modified = "Tue, 07 Jul 2026 23:30:00 GMT"
        scan("dac1")
        manifest_path = bulk_cache_manager().manifest_path
        manifest = json.loads(manifest_path.read_text())
        for record in manifest.values():
            del record["last_modified"]
        manifest_path.write_text(json.dumps(manifest))

        table = scan("dac1")

        assert table.published is None
        assert cache_info()[0].published is None
        assert host.download.call_count == 1

    def test_crs_label_release_needs_the_delivered_token_to_match_the_probe(self, host):
        host.delivered["crs"] = "etag-crs-B"

        table = scan("crs")

        assert table.release == "etag-crs-B"
        assert table.label_release is None

    def test_new_token_downloads_and_reconverts(self, host, mocker):
        spy = mocker.spy(oda_reader._tables, "_write_parquet")
        first = scan("dac2a")

        host.tokens["dac2a"] = "etag-dac2a-2"
        second = scan("dac2a")

        assert second.release == "etag-dac2a-2"
        assert second.path != first.path
        assert spy.call_count == 2
        assert host.download.call_count == 2

    @pytest.mark.parametrize("dataset", ["dac1", "crs"])
    def test_a_returned_path_keeps_its_bytes_after_a_new_release(
        self, host, tmp_path, dataset
    ):
        first = scan(dataset)
        before = pq.read_table(first.path)

        new_crs = tmp_path / "CRS-2.parquet"
        _CRS_FRAME.assign(usd_disbursement=[9.0, 9.0]).to_parquet(new_crs)
        host.payloads = {**host.payloads, "crs": new_crs, "dac1": _ZIPS["dac2a"]}
        host.tokens[dataset] = f"etag-{dataset}-2"
        second = scan(dataset)

        assert not pq.read_table(second.path).equals(before)
        assert pq.read_table(first.path).equals(before)

    @pytest.mark.parametrize("dataset", ["dac2a", "crs"])
    def test_files_before_the_previous_release_are_removed(self, host, dataset):
        paths = []
        for n in (1, 2, 3):
            host.tokens[dataset] = f"etag-{dataset}-{n}"
            paths.append(scan(dataset).path)

        assert [path.exists() for path in paths] == [False, True, True]

    @pytest.mark.parametrize("days", [90 + 1 / 24, 90 - 1 / 24])
    def test_stale_says_whether_an_online_read_refetches(self, host, days):
        scan("dac1")
        _age_records(days=days)

        [info] = cache_info()
        scan("dac1")

        assert info.stale == (host.download.call_count == 2)

    def test_a_release_that_cannot_be_removed_stays(self, host):
        paths = []
        for n in (1, 2):
            host.tokens["dac2a"] = f"etag-dac2a-{n}"
            paths.append(scan("dac2a").path)
        unlink = Path.unlink

        def unlink_but_first(path, missing_ok=False):
            if path == paths[0]:
                raise OSError("read-only file system")
            unlink(path, missing_ok=missing_ok)

        host.tokens["dac2a"] = "etag-dac2a-3"
        with mock.patch.object(Path, "unlink", unlink_but_first):
            paths.append(scan("dac2a").path)

        assert [path.exists() for path in paths] == [True, True, True]

    @pytest.mark.parametrize("dataset", ["dac2a", "crs"])
    def test_the_previous_release_survives_expiry_after_a_url_change(
        self, host, dataset
    ):
        first = scan(dataset)
        _age_records(days=91)
        host.urls[dataset] = host.urls[dataset].replace("/files/", "/files/v2/")
        host.tokens[dataset] = f"etag-{dataset}-2"
        second = scan(dataset)

        CacheManager(bulk_cache_manager().base_dir)

        assert first.path.exists()
        assert second.path.exists()

    @pytest.mark.parametrize("dataset", ["dac2a", "crs"])
    def test_releases_before_the_previous_one_go_whatever_their_url(
        self, host, dataset
    ):
        first = scan(dataset)
        _age_records(days=91)
        host.urls[dataset] = host.urls[dataset].replace("/files/", "/files/v2/")
        paths = [first.path]
        for n in (2, 3):
            host.tokens[dataset] = f"etag-{dataset}-{n}"
            paths.append(scan(dataset).path)

        assert [path.exists() for path in paths] == [False, True, True]
        CacheManager(bulk_cache_manager().base_dir)
        # The first URL's record holds no kept release, so expiry removes it.
        assert [info.release for info in cache_info()] == [f"etag-{dataset}-3"]

    @pytest.mark.parametrize("dataset", ["dac2a", "crs"])
    def test_a_leased_file_survives_newer_releases_until_closed(self, host, dataset):
        with lease(dataset) as held:
            before = pq.read_table(held.table.path)
            for n in (2, 3, 4):
                host.tokens[dataset] = f"etag-{dataset}-{n}"
                scan(dataset)

            assert pq.read_table(held.table.path).equals(before)

        host.tokens[dataset] = f"etag-{dataset}-5"
        scan(dataset)

        assert not held.table.path.exists()
        assert list(bulk_cache_manager().base_dir.glob(".*.lease")) == []

    @pytest.mark.parametrize("dataset", ["dac2a", "crs"])
    def test_a_leased_file_survives_newer_releases_at_a_new_url(self, host, dataset):
        held = lease(dataset)
        before = pq.read_table(held.table.path)
        host.urls[dataset] = host.urls[dataset].replace("/files/", "/files/v2/")
        for n in (2, 3, 4):
            host.tokens[dataset] = f"etag-{dataset}-{n}"
            scan(dataset)
            _age_records(days=91)
            CacheManager(bulk_cache_manager().base_dir)

        assert pq.read_table(held.table.path).equals(before)

        held.close()
        host.tokens[dataset] = f"etag-{dataset}-5"
        scan(dataset)

        assert not held.table.path.exists()

    def test_a_kept_crs_link_to_a_corrupt_payload_is_made_again(self, host, tmp_path):
        held = lease("crs")
        manager = bulk_cache_manager()
        [record] = manager.list_records()
        manager.discard(record["key"])
        held.close()
        fresh = tmp_path / "CRS-fresh.parquet"
        _CRS_FRAME.assign(usd_disbursement=[9.0, 9.0]).to_parquet(fresh)
        host.payloads = {**host.payloads, "crs": fresh}

        table = scan("crs")

        assert table.path == held.table.path
        assert pq.read_table(table.path).equals(pq.read_table(fresh))
        assert list(manager.base_dir.glob(".*.stale")) == []

    def test_a_dead_readers_lease_does_not_keep_its_file(self, host):
        first = scan("dac1").path
        # A lease file nobody locks is what a reader that died leaves behind.
        dead = first.with_name(f".{first.stem}.dead.lease")
        dead.touch()
        for n in (2, 3):
            host.tokens["dac1"] = f"etag-dac1-{n}"
            scan("dac1")

        assert not first.exists()
        assert not dead.exists()

    @pytest.mark.parametrize("read", [scan, lease])
    def test_failed_conversion_leaves_no_file(self, host, mocker, read):
        def write_then_fail(z, dest, columns):
            dest.write_bytes(b"PAR1 half-written")
            raise OSError("disk full")

        mocker.patch("oda_reader._tables._write_parquet", side_effect=write_then_fail)
        with pytest.raises(OSError, match="disk full"):
            read("dac1")

        bulk_dir = bulk_cache_manager().base_dir
        assert list(bulk_dir.glob("*.parquet")) == []
        assert list(bulk_dir.glob("*.tmp-*")) == []
        assert list(bulk_dir.glob(".*.lease")) == []

        mocker.stopall()
        FakeHost(mocker, host.payloads["crs"])
        assert pq.read_table(scan("dac1").path).num_rows == 5

    @pytest.mark.parametrize(
        ("dataset", "columns"), [("dac1", MULTISYSTEM_COLUMNS), ("crs", None)]
    )
    @pytest.mark.parametrize("clear", [None, "all", "key"])
    def test_refuses_a_payload_replaced_after_its_record_was_read(
        self, host, dataset, columns, clear
    ):
        """A refetch replaces the payload, also after a clear restarts ``seq``."""
        scan(dataset)
        manager = bulk_cache_manager()
        key = cache_info()[0].path.stem
        found = manager.find_record(key=key)
        assert found is not None
        held = found[2]

        if clear is not None:
            manager.clear(None if clear == "all" else key)
        host.tokens[dataset] = f"etag-{dataset}-2"
        scan(dataset)

        with pytest.raises(RuntimeError, match="replaced"):
            oda_reader._tables._table_file(manager, key, held, "another-token", columns)

    def test_content_hash_is_not_recorded_on_a_replaced_payload(self, host):
        scan("dac1")
        manager = bulk_cache_manager()
        key = cache_info()[0].path.stem
        found = manager.find_record(key=key)
        assert found is not None
        held = found[2]

        manager.clear()
        scan("dac1")

        assert not manager.set_content_hash(
            key, "sha256:held", payload_id=_payload_id(held)
        )

    def test_records_written_before_payload_ids_are_still_served(self, host):
        """A legacy record without ``payload_id`` is identified by seq and time."""
        scan("dac1")
        manager = bulk_cache_manager()
        manifest = json.loads(manager.manifest_path.read_text())
        [record] = manifest.values()
        del record["payload_id"]
        manager.manifest_path.write_text(json.dumps(manifest))
        for derived in manager.base_dir.glob("*.parquet"):
            derived.unlink()

        table = scan("dac1", offline=True)

        assert pq.read_table(table.path).num_rows == 5

    def test_conversion_cleared_midway_leaves_no_file(self, host, mocker):
        write = oda_reader._tables._write_parquet

        def clear_then_write(z, dest, columns):
            bulk_cache_manager().clear()
            write(z, dest, columns)

        mocker.patch("oda_reader._tables._write_parquet", side_effect=clear_then_write)
        with pytest.raises(RuntimeError, match="removed"):
            scan("dac1")

        assert list(bulk_cache_manager().base_dir.glob("*.parquet")) == []

    def test_conversion_cleared_midway_keeps_a_zip_held_open(self, host, mocker):
        """Windows refuses to delete the zip the conversion holds open."""
        write = oda_reader._tables._write_parquet
        unlink = Path.unlink

        def refuse(winerror):
            def unlink_but_zip(path, missing_ok=False):
                if path.suffix == ".zip":
                    error = PermissionError(13, "Permission denied", str(path))
                    error.winerror = winerror
                    raise error
                unlink(path, missing_ok=missing_ok)

            return mock.patch.object(Path, "unlink", unlink_but_zip)

        def clear_then_write(z, dest, columns):
            with refuse(winerror=32):
                bulk_cache_manager().clear()
            write(z, dest, columns)

        patched = mocker.patch(
            "oda_reader._tables._write_parquet", side_effect=clear_then_write
        )
        with pytest.raises(RuntimeError, match="removed"):
            scan("dac1")
        mocker.stop(patched)

        manager = bulk_cache_manager()
        assert manager.list_records() == []
        assert len(list(manager.base_dir.glob("*.zip"))) == 1
        assert list(manager.base_dir.glob("*.parquet")) == []
        assert pq.read_table(scan("dac1").path).num_rows == 5
        with refuse(winerror=None), pytest.raises(PermissionError):
            manager.clear()

    def test_challenged_download_reads_the_mirror_copy(self, host, mirror_copy):
        host.tokens["dac1"] = None
        host.challenged.add("dac1")

        table = scan("dac1")

        assert table.release == mirror_copy.token
        # OECD's publish date, as the manifest records it.
        assert table.published == date(2026, 10, 8)
        [info] = cache_info()
        assert (info.release, info.source) == (mirror_copy.token, "mirror")
        assert info.published == date(2026, 10, 8)

    @pytest.mark.parametrize("source", ["registered", "download"])
    def test_refused_refresh_of_the_mirror_bytes_keeps_the_copy(
        self, host, mirror_copy, mocker, source
    ):
        """A copy already holding the mirror's bytes keeps its token and Parquet."""
        if source == "registered":
            mocker.patch(
                "oda_reader.download.download_tools._fetch_revalidation_token",
                return_value=None,
            )
            register_bulk_file(_ZIPS["dac1"], dataset="dac1", url=_URLS["dac1"])
            first = scan("dac1", offline=True)
        else:
            first = scan("dac1")
        host.challenged.add("dac1")
        spy = mocker.spy(oda_reader._tables, "_write_parquet")

        table = scan("dac1", refresh=True)

        assert (table.release, table.path) == (first.release, first.path)
        spy.assert_not_called()
        [info] = cache_info()
        assert (info.release, info.source) == (first.release, source)
        assert release("dac1") == first.release
        assert host.download.call_count == (1 if source == "registered" else 2)

    def test_cache_dir_scopes_the_call(self, host, tmp_path):
        root = get_cache_dir()
        scoped = tmp_path / "scoped"

        table = scan("multisystem", cache_dir=scoped)

        assert table.path.is_relative_to(scoped)
        assert get_cache_dir() == root
        assert cache_info() == []
        assert [info.dataset for info in cache_info(cache_dir=scoped)] == [
            "multisystem"
        ]
        assert release("multisystem", cache_dir=scoped, offline=True) == table.release

    def test_offline_cold_cache_raises(self, no_sockets):
        with pytest.raises(BulkFileNotCachedError) as exc_info:
            scan("dac2a", offline=True)

        assert exc_info.value.dataset == "dac2a"
        _assert_no_network(no_sockets)

    def test_offline_reads_a_registered_file_without_network(self, no_sockets):
        register_bulk_file(
            _ZIPS["multisystem"],
            dataset="multisystem",
            url=_URLS["multisystem"],
            version="etag-registered",
        )

        table = scan("multisystem", offline=True)

        assert table.release == "etag-registered"
        assert pq.read_table(table.path).num_rows == 5
        _assert_no_network(no_sockets)

    def test_clearing_the_bulk_file_removes_its_conversion(self, host):
        table = scan("dac1")

        bulk_cache_manager().clear()

        assert not table.path.exists()

    @pytest.mark.parametrize(
        ("dataset", "kwargs"),
        [("crs-reduced", {}), ("crs", {"refresh": True, "offline": True})],
    )
    def test_bad_arguments_raise(self, dataset, kwargs):
        with pytest.raises(ValueError):
            scan(dataset, **kwargs)


@pytest.mark.unit
class TestRelease:
    def test_older_file_from_the_host_is_not_a_new_release(self, host):
        """An edge cache answers with the file OECD replaced."""
        host.tokens["crs"] = "etag-crs-2"
        host.last_modified = "Fri, 18 Dec 2026 17:44:00 GMT"
        host.label_releases["crs"] = "v20261218"
        scan("crs")
        host.tokens["crs"] = "etag-crs-1"
        host.last_modified = "Thu, 08 Oct 2026 09:15:00 GMT"
        host.label_releases["crs"] = "v20261006"

        assert release("crs") == "etag-crs-2"
        # As scan(refresh=True) would download the file the host offers.
        assert release("crs", refresh=True) == "etag-crs-1"
        table = scan("crs")

        assert (table.release, table.label_release) == ("etag-crs-2", "v20261218")
        assert table.published == date(2026, 12, 18)
        host.download.assert_called_once()

    def test_online_crs_is_the_host_token(self, host):
        assert release("crs") == "etag-crs-1"
        host.download.assert_not_called()

    @pytest.mark.parametrize("version", [None, "etag-registered"])
    def test_registered_crs_agrees_with_scan_when_the_probe_fails(
        self, host, crs_parquet, version
    ):
        register_bulk_file(
            crs_parquet, dataset="crs", url=_URLS["crs"], version=version
        )
        host.tokens["crs"] = None

        table = scan("crs")

        assert release("crs") == table.release
        assert release("crs", offline=True) == table.release
        assert table.label_release is None
        host.download.assert_not_called()

    def test_online_dac1_is_the_host_token(self, host):
        assert release("dac1") == "etag-dac1-1"
        host.download.assert_not_called()

    def test_online_dac2b_is_the_host_token(self, host):
        assert release("dac2b") == "etag-dac2b-1"
        host.download.assert_not_called()

    def test_online_without_a_host_token_uses_the_cached_copy(self, host):
        scan("dac1")
        host.tokens["dac1"] = None

        assert release("dac1") == "etag-dac1-1"

    @pytest.mark.parametrize(
        ("cache", "expected"),
        [
            (None, "etag-dac1-mirror"),
            ("downloaded-before-check", "etag-dac1-mirror"),
            ("downloaded-after-check", "etag-dac1-1"),
            ("mirror-bytes-downloaded-before-check", "etag-dac1-1"),
            ("registered-before-check", "etag-registered"),
            (
                "registered-mirror-bytes",
                f"sha256:{hashlib.sha256(_ZIPS['dac1'].read_bytes()).hexdigest()}",
            ),
            ("Mon, 05 Oct 2026 08:00:00 GMT", "etag-dac1-mirror"),
            ("Fri, 09 Oct 2026 08:00:00 GMT", "etag-dac1-1"),
        ],
        ids=[
            "no-copy",
            "copy-older-than-check",
            "copy-newer-than-check",
            "mirror-bytes-older-than-check",
            "registered-older-than-check",
            "registered-mirror-bytes",
            # OECD's dates, against the mirror copy's 8 October: the
            # older copy was downloaded after the check, the newer before.
            "upstream-older-than-mirror",
            "upstream-newer-than-mirror",
        ],
    )
    def test_online_without_a_host_token_asks_the_mirror(
        self, host, mirror_copy, mocker, cache, expected
    ):
        if cache == "registered-mirror-bytes":
            mocker.patch(
                "oda_reader.download.download_tools._fetch_revalidation_token",
                return_value=None,
            )
            register_bulk_file(_ZIPS["dac1"], dataset="dac1", url=_URLS["dac1"])
            scan("dac1", offline=True)  # records the content hash
        elif cache == "registered-before-check":
            # Bytes other than the mirror's, registered before its check.
            register_bulk_file(
                _ZIPS["dac2a"], dataset="dac1", url=_URLS["dac1"], version=expected
            )
            _age_records(days=2)
        elif cache is not None and cache.endswith("GMT"):
            host.payloads = {**host.payloads, "dac1": _ZIPS["dac2a"]}
            host.last_modified = cache
            scan("dac1")
            _age_records(days=0 if cache.startswith("Mon") else 2)
        elif cache is not None:
            if cache == "downloaded-before-check":
                # Bytes other than the mirror's, so only its token can match.
                host.payloads = {**host.payloads, "dac1": _ZIPS["dac2a"]}
            scan("dac1")
            _age_records(days=0 if cache == "downloaded-after-check" else 2)
        host.challenged.add("dac1")

        token = release("dac1")

        assert token == expected
        assert scan("dac1").release == token

    def test_challenged_release_agrees_with_scan_after_a_url_change(
        self, host, mirror_copy
    ):
        scan("dac1")  # a copy newer than the mirror's, at the retired URL
        new_url = host.urls["dac1"].replace("/files/", "/files/v2/")
        host.urls["dac1"] = new_url
        download_tools.fetch_manifest.return_value.files[new_url] = mirror_copy
        host.challenged.add("dac1")

        token = release("dac1")

        assert token == mirror_copy.token
        assert scan("dac1").release == token

    @pytest.mark.parametrize("cached_by", [None, "mirror", "oecd"])
    @pytest.mark.parametrize(
        ("mirrored", "warns"), [("v20261006", True), ("v20261106", False)]
    )
    def test_challenged_release_warns_when_the_mirror_lags_the_annotation(
        self, host, mirror_copy, caplog, mirrored, warns, cached_by
    ):
        host.label_releases["dac1"] = "v20261106"
        download_tools.fetch_manifest.return_value.files[_URLS["dac1"]] = (
            dataclasses.replace(mirror_copy, label_release=mirrored)
        )
        if cached_by == "oecd":
            # OECD's own copy of the file the mirror holds, which cannot lag.
            host.tokens["dac1"] = mirror_copy.token
            scan("dac1")
            warns = False
        host.challenged.add("dac1")
        if cached_by == "mirror":
            scan("dac1")
        caplog.clear()

        with caplog.at_level(logging.WARNING, logger="oda_reader.download.mirror"):
            token = release("dac1")

        assert token == mirror_copy.token
        lag_warnings = [
            r for r in caplog.records if r.name == "oda_reader.download.mirror"
        ]
        assert len(lag_warnings) == warns

    def test_unchallenged_probe_failure_leaves_the_mirror_alone(
        self, host, mirror_copy
    ):
        scan("dac1")
        _age_records(days=2)
        host.tokens["dac1"] = None

        assert release("dac1") == "etag-dac1-1"
        assert scan("dac1").release == "etag-dac1-1"
        download_tools.fetch_manifest.assert_not_called()

    def test_online_without_a_host_token_or_a_copy_raises(self, host):
        host.tokens["dac1"] = None

        with pytest.raises(BulkFileNotCachedError):
            release("dac1")

    @pytest.mark.parametrize("challenged", [False, True])
    def test_copy_removed_while_release_reads_it(
        self, host, mirror_copy, mocker, challenged
    ):
        """Another process clears the file after its record is read."""
        mocker.patch(
            "oda_reader.download.download_tools._fetch_revalidation_token",
            return_value=None,
        )
        register_bulk_file(_ZIPS["dac1"], dataset="dac1", url=_URLS["dac1"])
        host.tokens["dac1"] = None
        if challenged:
            host.challenged.add("dac1")
        find_record = CacheManager.find_record

        def find_then_clear(manager, **kwargs):
            found = find_record(manager, **kwargs)
            if found is not None:
                found[1].unlink()
            return found

        mocker.patch.object(CacheManager, "find_record", find_then_clear)

        if challenged:
            assert release("dac1") == mirror_copy.token
        else:
            with pytest.raises(BulkFileNotCachedError):
                release("dac1")

    def test_file_without_a_token_is_hashed_once(self, mocker):
        mocker.patch(
            "oda_reader.download.download_tools._fetch_revalidation_token",
            return_value=None,
        )
        register_bulk_file(_ZIPS["dac1"], dataset="dac1", url=_URLS["dac1"])
        digest = hashlib.sha256(_ZIPS["dac1"].read_bytes()).hexdigest()

        assert release("dac1", offline=True) == f"sha256:{digest}"
        assert scan("dac1", offline=True).release == f"sha256:{digest}"
        assert cache_info()[0].release == f"sha256:{digest}"

    def test_offline_cold_cache_raises(self, no_sockets):
        with pytest.raises(BulkFileNotCachedError):
            release("crs", offline=True)
        _assert_no_network(no_sockets)


@pytest.mark.unit
class TestReleaseInfo:
    @pytest.mark.parametrize(
        ("header", "last_modified"),
        [
            ("Mon, 05 Oct 2026 08:00:00 GMT", datetime(2026, 10, 5, 8, tzinfo=UTC)),
            ("yesterday", None),
            (None, None),
        ],
    )
    @pytest.mark.parametrize("dataset", ["dac1", "crs"])
    def test_describes_the_file_oecd_publishes(
        self, host, dataset, header, last_modified
    ):
        host.last_modified = header

        assert release_info(dataset) == ReleaseInfo(
            url=_URLS[dataset],
            release=f"etag-{dataset}-1",
            label_release=host.label_releases.get(dataset),
            last_modified=last_modified,
            source="oecd",
        )
        host.download.assert_not_called()

    def test_the_label_can_change_before_the_file(self, host):
        """OECD's label announces a release apart from the file it serves."""
        host.last_modified = "Tue, 06 Oct 2026 08:00:00 GMT"
        before = release_info("crs")
        host.label_releases["crs"] = "v20261106"

        assert release_info("crs") == dataclasses.replace(
            before, label_release="v20261106"
        )

    def test_describes_the_mirrors_copy_when_oecd_refuses(
        self, host, mirror_copy, caplog
    ):
        """The copy keeps its own release id, beside a newer one on the label."""
        host.label_releases["dac1"] = "v20261106"
        download_tools.fetch_manifest.return_value.files[_URLS["dac1"]] = (
            dataclasses.replace(mirror_copy, label_release="v20261006")
        )
        host.challenged.add("dac1")

        with caplog.at_level(logging.WARNING, logger="oda_reader.download.mirror"):
            info = release_info("dac1")

        assert info == ReleaseInfo(
            url=_URLS["dac1"],
            release=mirror_copy.token,
            label_release="v20261006",
            last_modified=datetime(2026, 10, 8, 9, 15, tzinfo=UTC),
            source="mirror",
        )
        assert [r.name for r in caplog.records] == ["oda_reader.download.mirror"]
        host.download.assert_not_called()

    @pytest.mark.parametrize("refused", [False, True])
    def test_ignores_a_newer_cached_copy(self, host, mirror_copy, refused):
        host.last_modified = "Fri, 09 Oct 2026 08:00:00 GMT"
        scan("dac1")
        if refused:
            host.challenged.add("dac1")
        else:
            host.tokens["dac1"] = "etag-dac1-0"
            host.last_modified = "Mon, 05 Oct 2026 08:00:00 GMT"

        assert release("dac1") == "etag-dac1-1"
        assert release_info("dac1").release == (
            mirror_copy.token if refused else "etag-dac1-0"
        )

    def test_probe_failure_without_a_refusal_raises(self, host, mirror_copy):
        host.tokens["dac1"] = None

        with pytest.raises(ConnectionError):
            release_info("dac1")
        download_tools.fetch_manifest.assert_not_called()

    @pytest.mark.parametrize("mirror", ["off", "unreadable", "no copy"])
    def test_refusal_without_a_mirror_copy_raises(
        self, host, mirror_copy, monkeypatch, mirror
    ):
        if mirror == "off":
            monkeypatch.setenv(MIRROR_ENV_VAR, "off")
        elif mirror == "unreadable":
            download_tools.fetch_manifest.return_value = None
        else:
            download_tools.fetch_manifest.return_value.files.clear()
        host.challenged.add("dac1")

        with pytest.raises(ConnectionError):
            release_info("dac1")

    @pytest.mark.parametrize(
        "failure",
        [
            requests.exceptions.ReadTimeout(),
            requests.exceptions.ConnectionError(),
            RuntimeError(),
        ],
        ids=["timeout", "no connection", "no url"],
    )
    def test_annotations_that_give_no_url_raise(self, host, failure):
        host.resolve.side_effect = failure

        with pytest.raises(ConnectionError):
            release_info("dac1")

    def test_reads_past_the_caches(self, host):
        release_info("crs")

        assert host.resolve.call_args.kwargs["bypass_annotation_cache"] is True
        # A stamp to the second is this call's own; one to the hour is shared.
        stamp = host.probe.call_args.kwargs["stamp"]
        assert len(stamp) == len(edge_stamp(to_the_second=True))

    def test_unknown_dataset_raises(self, host):
        with pytest.raises(ValueError):
            release_info("crs-reduced")
        host.resolve.assert_not_called()


@pytest.mark.unit
class TestLabelRelease:
    @pytest.mark.parametrize(
        "dataset", ["dac1", "dac2a", "dac2b", "crs", "multisystem"]
    )
    def test_is_the_annotation_labels_id_without_a_host_request(self, host, dataset):
        assert label_release(dataset) == host.label_releases.get(dataset)
        host.probe.assert_not_called()
        host.download.assert_not_called()

    @pytest.mark.parametrize("refresh", [False, True])
    def test_refresh_bypasses_the_cached_annotations(self, host, refresh):
        label_release("crs", refresh=refresh)

        assert host.resolve.call_args.kwargs["bypass_annotation_cache"] is refresh

    def test_unknown_dataset_raises(self, host):
        with pytest.raises(ValueError):
            label_release("crs-reduced")
        host.resolve.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize("dataset", ["dac2a", "crs", "multisystem"])
def test_cache_info_lists_bulk_files(host, dataset):
    table = scan(dataset)

    [info] = cache_info()

    assert info.dataset == dataset
    assert info.release == table.release
    assert info.label_release == table.label_release == host.label_releases.get(dataset)
    assert info.downloaded == table.downloaded
    assert info.size_bytes == host.payloads[dataset].stat().st_size
    # A CRS hard link shares the cached file's disk space.
    assert info.derived_bytes == (0 if dataset == "crs" else table.path.stat().st_size)
    assert info.stale is False
    assert info.source == "download"


@pytest.mark.unit
def test_bulk_file_info_takes_its_1_16_arguments():
    info = BulkFileInfo(
        "crs", "etag-1", None, datetime.now(UTC), 10, 0, False, Path("CRS.parquet")
    )

    assert info.source == "download"


@pytest.mark.unit
def test_annotation_labels_keep_their_release_id():
    xml = (_FIXTURES / "dataflow" / "dataflow_crs.xml").read_text()
    dac1_xml = (_FIXTURES / "dataflow" / "dataflow_dac1.xml").read_text()

    entries = _parse_ext_resource_entries(xml)

    assert entries["CRS-Parquet"] == (_URLS["crs"], "v20260803")
    assert (
        _parse_ext_resource_entries(dac1_xml)["DAC1 full dataset (dotStat format)"][1]
        is None
    )
