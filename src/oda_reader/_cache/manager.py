"""File-based cache manager for bulk downloads.

Inspired by pydeflate's cache design, this module provides a robust caching system
for large, monolithic datasets (bulk CRS, Multisystem, AidData downloads).
"""

import json
import logging
import os
import shutil
import tempfile
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import KW_ONLY, dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Literal

from filelock import FileLock

from oda_reader._cache.config import (
    _HOSTNAME,
    get_bulk_cache_dir,
    register_cache_dir_change_listener,
)
from oda_reader._cache.lease import lease_guard, leased
from oda_reader.exceptions import validate_payload_or_raise

logger = logging.getLogger(__name__)

ISO_FORMAT = "%Y-%m-%dT%H:%M:%S%z"
_TMP_MAX_AGE_SECONDS = 86_400  # 24 hours
_SNAPSHOT_PREFIX = ".snapshot-"
# How long after its download a cached copy stands against an older file from
# its host (`offers_older_file`). Bulk readers ask OECD's host for an address that
# changes every hour, so its edge cache can answer with a file about an hour old.
# An older file still offered after a day is one the host put back.
_OLDER_FILE_DAYS = 1

# Where a cached payload came from: its own host, the bulk-file mirror, or
# a local file put in with `CacheManager.register`.
type RecordSource = Literal["download", "mirror", "registered"]


@dataclass(frozen=True)
class Kept:
    """A fetcher's answer that the payload cached under its key is already current.

    The fetcher writes that payload's bytes to its path, and
    ``ensure_record`` stores *record* with its version, source, content
    hash, TTL, release and payload id, restarting its download time unless
    *restart_age* is False.

    Attributes:
        record: The manifest record of the cached payload, read under the
            cache lock, with any field the fetcher learned about its bytes.
        restart_age: Whether the payload counts as downloaded now.
    """

    record: Mapping[str, Any]
    restart_age: bool = True


@dataclass(frozen=True, slots=True)
class Delivery:
    """What a `CacheEntry` fetcher delivered.

    ``version`` and ``version_kind`` hold the ``(token, kind)`` pair that a
    fetcher may also return on its own. ``source``, ``content_hash`` and
    ``release`` are keyword-only, so a positional third argument can only be
    ``last_modified``.

    Attributes:
        version: The version token of the bytes written (an ETag, else a
            Last-Modified date), or ``None`` when the response carried
            neither.
        version_kind: The validator ``version`` holds, ``"etag"`` or
            ``"last_modified"``.
        last_modified: The raw ``Last-Modified`` header of the response that
            delivered the bytes, or ``None`` when it carried none.
        source: ``"download"`` for bytes from the file's own host,
            ``"mirror"`` for bytes from the bulk-file mirror.
        content_hash: The ``sha256:<hex>`` digest of the bytes, when the
            fetcher knows it, or ``None``.
        release: The readable release id of the bytes, such as
            ``"v20261006"``, when the fetcher knows it, or ``None``. The
            record stores it as its ``release``.
    """

    version: str | None
    version_kind: str | None
    last_modified: str | None = None
    _: KW_ONLY
    source: Literal["download", "mirror"] = "download"
    content_hash: str | None = None
    release: str | None = None


@dataclass(frozen=True)
class CacheEntry:
    """Immutable descriptor for a cacheable bulk dataset.

    Attributes:
        key: Unique identifier (e.g., "crs_full", "aiddata")
        filename: Storage filename (e.g., "crs_full.parquet", "aiddata.parquet")
        fetcher: Callable that downloads and writes data to a given path and
            returns a `Delivery` naming the validator the bytes came with,
            their Last-Modified header and their source, a plain
            ``(token, kind)`` validator for a download from the file's own
            host, ``None`` for such a download that carried no validator, or
            `Kept` when the cached payload is already current. The record
            stores the validator, so its version names the bytes it
            describes.
        ttl_days: Time-to-live in days (default: 90)
        version: Optional version token read before the download, such as a
            revalidation probe's. It decides whether a cached copy is stale.
            The record stores the validator the fetcher delivered.
        version_kind: Optional name of the validator ``version`` holds, such
            as ``"etag"`` or ``"last_modified"``
        version_source: Where ``version`` came from: ``"host"`` for the file
            host's own announcement, ``"mirror"`` for the bulk-file mirror's
            token standing in after the host refused its version request. A
            fetch that delivers another version logs a warning only for
            ``"host"``, since only the host announced its version.
        last_modified: Optional raw ``Last-Modified`` header the host sent
            with ``version``, set against the cached copy's date by
            `offers_older_file`.
        url: Optional source URL, recorded in the manifest
        flow_url: Optional dataflow URL the bulk reader resolved ``url``
            from, recorded so ``find_entry`` can match it offline
        label: Optional EXT_RESOURCE annotation label within ``flow_url``
        release: Optional readable release id for the payload, such as the
            ``v20260803`` date OECD appends to a CRS annotation label. A
            cache hit records it when the cached version equals
            ``version``, so it never describes a payload the version check
            could not confirm. A fetch records the `Delivery`'s ``release``,
            since the fetcher knows which bytes it delivered.
    """

    key: str
    filename: str
    fetcher: Callable[[Path], Delivery | Kept | tuple[str, str] | None]
    ttl_days: int = 90
    version: str | None = None
    version_kind: str | None = None
    version_source: Literal["host", "mirror"] = "host"
    last_modified: str | None = None
    url: str | None = None
    flow_url: str | None = None
    label: str | None = None
    release: str | None = None


class CacheManager:
    """Manages cached bulk files with a JSON manifest.

    Provides:
    - Atomic writes (temp file + rename, host+pid suffix for NFS safety)
    - Cross-process locking (FileLock)
    - TTL-based expiration
    - Version-based invalidation
    - Startup deletion of expired entries a newer copy of the dataset replaces
    - Observable cache state (list_records, stats)
    - Startup sweep of stale tmp files and snapshots

    Storage layout:
        {base_dir}/
        ├── manifest.json       # Metadata tracking
        ├── .cache.lock         # FileLock for coordination
        ├── .snapshot-*/        # Private read snapshots, removed after each read
        ├── {key}.zip           # Cached datasets
        └── {key}-*.parquet     # Files derived from a cached dataset, removed with it
    """

    def __init__(self, base_dir: Path | None = None) -> None:
        """Initialize cache manager.

        Args:
            base_dir: Directory for cache storage. If None, uses get_bulk_cache_dir().
        """
        self.base_dir = base_dir or get_bulk_cache_dir()
        self.base_dir.mkdir(parents=True, exist_ok=True)

        self.manifest_path = self.base_dir / "manifest.json"
        self.lock_path = self.base_dir / ".cache.lock"
        self._lock = FileLock(str(self.lock_path), timeout=1200)

        # Best-effort startup maintenance. If another process holds the lock
        # (e.g., mid-fetch), skip — it'll run on the next clean startup.
        try:
            with self._lock.acquire(timeout=0):
                self._sweep_stale_tmp_files()
                self._evict_expired()
        except Exception as e:
            logger.debug(f"Skipping startup cache maintenance: {e}")

    def ensure(self, entry: CacheEntry, refresh: bool = False) -> Path:
        """Ensure cached file exists, fetching if necessary.

        On a cache-miss or refresh, the download is written to a temporary
        file and validated with ``validate_payload_or_raise``, which
        dispatches on magic bytes: a zip integrity walk (``is_zipfile`` +
        ``testzip``) for a zip payload, or a footer-magic and metadata check
        for a bare parquet payload. Only a payload that passes replaces the
        cached file and its manifest record. On a cache-hit the manifest
        record is trusted (no walk on every call).

        Args:
            entry: CacheEntry describing the dataset.
            refresh: If True, bypass cache and fetch fresh data.

        Returns:
            Path: Path to the cached file. On cache-miss / refetch the file is
                guaranteed to have passed ``validate_payload_or_raise`` for its
                detected type. On cache-hit the manifest record is trusted.

        Raises:
            BulkPayloadCorruptError: If a freshly downloaded file fails
                integrity validation. Any previously cached file and its
                manifest record are left in place.
        """
        path, _ = self.ensure_record(entry, refresh=refresh)
        return path

    def ensure_record(
        self, entry: CacheEntry, *, refresh: bool = False
    ) -> tuple[Path, dict[str, Any]]:
        """Like ``ensure``, and also return the manifest record of the file served.

        The record describes the payload at the returned path, so a cache hit
        reports the version stored with that payload, not ``entry.version``,
        and a fetch records the version, source and release the fetcher
        returned for the bytes it wrote. A fetcher that returns `Kept` stores the
        record it returns, with a new download time unless it says otherwise. A
        fetch that delivers a version other than ``entry.version`` logs a warning
        when the host announced that version (``entry.version_source``). A hit
        fills in any of ``url``, ``flow_url`` and ``label`` the record
        lacks from ``entry``, so a record written before those were recorded
        becomes findable by ``find_entry``.

        Returns:
            ``(path, record)``, read under one lock acquisition.
        """
        with self._lock:
            manifest = self._load_manifest()
            record = manifest.get(entry.key)
            path = self.base_dir / entry.filename

            if (
                not refresh
                and record is not None
                and path.exists()
                and not self._is_stale(record, entry)
            ):
                logger.info(f"Loading {entry.key} from cache")
                missing = {
                    field: value
                    for field in ("url", "flow_url", "label")
                    if record.get(field) is None
                    and (value := getattr(entry, field)) is not None
                }
                release = _confirmed_release(entry, record.get("version"))
                if release not in (None, record.get("release")):
                    missing["release"] = entry.release
                if missing:
                    record.update(missing)
                    self._save_manifest(manifest)
                return path, record

            logger.info(f"Fetching {entry.key} (refresh={refresh})")
            # Validate only on fetch - trusting the manifest on hit avoids a
            # 10-30 s CRC walk per call on cached 976 MB zips.
            fetched = self._install(path, entry.fetcher)
            now = datetime.now(UTC).strftime(ISO_FORMAT)
            if isinstance(fetched, Kept):
                record = {
                    **fetched.record,
                    "filename": entry.filename,
                    "payload_id": _payload_id(fetched.record),
                }
                if fetched.restart_age:
                    record["downloaded_at"] = now
                manifest[entry.key] = record
                self._save_manifest(manifest)
                return path, record

            delivered = _delivery_fields(fetched)
            version = delivered["version"]
            if (
                entry.version is not None
                and version != entry.version
                and entry.version_source == "mirror"
            ):
                logger.info(
                    f"{entry.key}: the download carried version {version!r}; the "
                    f"bulk-file mirror holds {entry.version!r}."
                )
            elif entry.version is not None and version != entry.version:
                origin = (
                    "the bulk-file mirror's copy"
                    if delivered["source"] == "mirror"
                    else "the download"
                )
                logger.warning(
                    f"{entry.key}: {origin} carried version {version!r}, not "
                    f"the {entry.version!r} the host announced before it. "
                    "Recording the version of the bytes kept."
                )

            record = {
                "filename": entry.filename,
                "seq": _next_seq(manifest),
                "payload_id": uuid.uuid4().hex,
                "downloaded_at": now,
                "ttl_days": entry.ttl_days,
                **delivered,
                "url": entry.url,
                "flow_url": entry.flow_url,
                "label": entry.label,
            }
            manifest[entry.key] = record
            self._save_manifest(manifest)

            return path, record

    @contextmanager
    def snapshot(
        self, entry: CacheEntry, *, refresh: bool = False
    ) -> Iterator[tuple[Path, dict[str, Any]]]:
        """Resolve *entry* as ``ensure_record`` does and yield a private copy of it.

        Under the cache lock, the cached payload is hard-linked into a private
        temporary directory inside the cache, or copied there where the
        filesystem refuses the link. Another process can then replace the
        cached file while the caller reads, and the snapshot still holds the
        bytes the record describes. The directory is removed on exit, and the
        startup sweep removes any a crashed process left behind.

        Args:
            entry: CacheEntry describing the dataset.
            refresh: If True, bypass cache and fetch fresh data.

        Yields:
            ``(snapshot_path, record)``: the private copy, named like the
            cached file, and the manifest record of the payload it holds.

        Raises:
            BulkPayloadCorruptError: As ``ensure``.
        """
        snapshot_dir = Path(
            tempfile.mkdtemp(prefix=_SNAPSHOT_PREFIX, dir=self.base_dir)
        )
        try:
            with self._lock:
                path, record = self.ensure_record(entry, refresh=refresh)
                snapshot_path = snapshot_dir / path.name
                try:
                    os.link(path, snapshot_path)
                except OSError:
                    shutil.copyfile(path, snapshot_path)
            yield snapshot_path, record
        finally:
            shutil.rmtree(snapshot_dir, ignore_errors=True)

    def register(
        self,
        source: Path,
        *,
        key: str,
        filename: str,
        url: str,
        version: str | None = None,
        flow_url: str | None = None,
        label: str | None = None,
    ) -> Path:
        """Copy a local file into the cache as ``key``, replacing any entry there.

        The copy is validated with ``validate_payload_or_raise`` before it
        replaces the cached file, so a bad payload leaves both ``source`` and
        any existing entry untouched.

        A registered entry has no TTL, so the expiry sweep never deletes it. It
        is replaced only by another registration, by an ``ensure`` that fetches
        the same key (after a version change or with ``refresh``), or by
        ``clear``.

        Args:
            source: The file to copy in. It is never modified.
            key: The manifest key, ``_bulk_cache_key(url)`` for bulk files.
            filename: The storage filename inside the cache directory.
            url: The URL the file was downloaded from.
            version: The cache-invalidation token to store. A later
                ``ensure`` with a different non-``None`` version refetches.
            flow_url: The dataflow URL the bulk reader resolves ``url`` from.
            label: The EXT_RESOURCE annotation label within ``flow_url``.

        Returns:
            Path: Path to the cached copy.

        Raises:
            BulkPayloadCorruptError: If the copy fails integrity validation.
        """
        with self._lock:
            path = self.base_dir / filename
            self._install(path, lambda tmp_path: shutil.copyfile(source, tmp_path))

            manifest = self._load_manifest()
            manifest[key] = {
                "filename": filename,
                "seq": _next_seq(manifest),
                "payload_id": uuid.uuid4().hex,
                "downloaded_at": datetime.now(UTC).strftime(ISO_FORMAT),
                "ttl_days": None,
                "version": version,
                "source": "registered",
                "url": url,
                "flow_url": flow_url,
                "label": label,
            }
            self._save_manifest(manifest)

        logger.info(f"Registered {source} as {key}")
        return path

    def find_entry(
        self,
        *,
        key: str | None = None,
        flow_url: str | None = None,
        label: str | None = None,
    ) -> tuple[str, Path, str | None] | None:
        """Find a cached file by key or by dataflow annotation, whatever its age.

        Offline reads use it to find a cached copy of any age.

        Args:
            key: The manifest key to match. When given, it alone decides
                the match and ``flow_url`` and ``label`` are ignored.
            flow_url: The dataflow URL to match, together with ``label``.
            label: The annotation label to match, together with ``flow_url``.

        Returns:
            ``(key, path, url)`` of the entry ``find_record`` finds, or
            ``None``. ``url`` is ``None`` for an entry stored before URLs
            were recorded.
        """
        found = self.find_record(key=key, flow_url=flow_url, label=label)
        if found is None:
            return None
        entry_key, path, record = found
        return entry_key, path, record.get("url")

    def find_record(
        self,
        *,
        key: str | None = None,
        flow_url: str | None = None,
        label: str | None = None,
    ) -> tuple[str, Path, dict[str, Any]] | None:
        """Like ``find_entry``, and return the entry's manifest record.

        Args:
            key: The manifest key to match. When given, it alone decides
                the match and ``flow_url`` and ``label`` are ignored.
            flow_url: The dataflow URL to match, together with ``label``.
            label: The annotation label to match, together with ``flow_url``.

        Returns:
            ``(key, path, record)`` of the entry stored under ``key`` when a
            key is given, else of the last stored entry (see ``_recency``)
            matching ``flow_url`` and ``label``. ``None`` when no such
            entry's file exists.
        """
        with self._lock:
            manifest = self._load_manifest()

        def matches_request(entry_key: str, record: dict) -> bool:
            if key is not None:
                return entry_key == key
            return (
                flow_url is not None
                and record.get("flow_url") == flow_url
                and record.get("label") == label
            )

        matches = [
            (entry_key, record)
            for entry_key, record in manifest.items()
            if matches_request(entry_key, record)
            and (self.base_dir / record["filename"]).exists()
        ]
        if not matches:
            return None
        # A single match needs no ranking, so an unreadable download date on it
        # does no harm.
        entry_key, record = (
            matches[0]
            if len(matches) == 1
            else max(matches, key=lambda m: _recency(m[1]))
        )
        return entry_key, self.base_dir / record["filename"], record

    def set_content_hash(
        self,
        key: str,
        content_hash: str,
        *,
        payload_id: str,
        hashed_size: int | None = None,
        hashed_mtime_ns: int | None = None,
    ) -> bool:
        """Record *content_hash* on the entry ``key``, if it still holds ``payload_id``.

        Args:
            key: The manifest key.
            content_hash: The ``sha256:<hex>`` digest of the payload.
            payload_id: The ``_payload_id`` of the record the caller hashed
                the payload of. A different id means the payload was
                replaced in the meantime, and nothing is written.
            hashed_size: The payload file's size in bytes when it was hashed.
            hashed_mtime_ns: The payload file's ``st_mtime_ns`` when it was
                hashed. While the file's size and modification time still
                match, a reader may trust *content_hash* without hashing the
                file again. Fields left None are removed from the record.

        Returns:
            True if the hash was recorded.
        """
        with self._lock:
            manifest = self._load_manifest()
            record = manifest.get(key)
            if record is None or _payload_id(record) != payload_id:
                return False
            record["content_hash"] = content_hash
            stamp = {"hashed_size": hashed_size, "hashed_mtime_ns": hashed_mtime_ns}
            for field, value in stamp.items():
                if value is None:
                    record.pop(field, None)
                else:
                    record[field] = value
            self._save_manifest(manifest)
            return True

    def link_payload(self, key: str, dest: Path, *, payload_id: str) -> bool:
        """Hard-link the payload of entry ``key`` to *dest*, if it still holds ``payload_id``.

        The check and the link run under the cache lock, so *dest* holds the
        bytes of the record with ``payload_id``. A later refetch replaces the cached
        file with a new inode and leaves *dest* as it was. Where the
        filesystem refuses the link, the payload is copied. *dest* appears
        complete or not at all.

        Args:
            key: The manifest key.
            dest: The new name for the payload, inside the cache directory.
            payload_id: The ``_payload_id`` of the record the caller expects
                the payload of.

        Returns:
            True if *dest* was written; False if the entry is gone or holds
            another payload.
        """
        tmp_path = Path(f"{dest}.tmp-{_HOSTNAME}-{os.getpid()}")
        with self._lock:
            record = self._load_manifest().get(key)
            if record is None or _payload_id(record) != payload_id:
                return False
            path = self.base_dir / record["filename"]
            try:
                try:
                    os.link(path, tmp_path)
                except OSError:
                    shutil.copyfile(path, tmp_path)
                tmp_path.replace(dest)
            finally:
                tmp_path.unlink(missing_ok=True)
            return True

    def remove_older_releases(self, key: str, keep: Path) -> None:
        """Delete the dataset's derived files except *keep* and the newest other one.

        A dataset's releases are the ``{key}-*.parquet`` files derived from
        every record of the same ``flow_url`` and ``label``, whatever URL
        each was downloaded from. The newest other file, by modification
        time, is the previous release's, which a reader that scanned before
        *keep* was made may still hold open. A record without a dataset
        counts only its own derived files. A file a `lease` holds stays
        until its lease is closed and a later prune finds it.

        Args:
            key: The manifest key of the payload *keep* was derived from.
            keep: The derived file just written.
        """
        with self._lock:
            manifest = self._load_manifest()
            record = manifest.get(key)
            if record is None:
                return
            others = [
                path for path in self._release_files(manifest, record) if path != keep
            ]
            with lease_guard(self.base_dir):
                for old in others[1:]:
                    if leased(old):
                        continue
                    # A file that cannot be deleted now, such as one another
                    # process holds open on Windows, stays until next time.
                    try:
                        old.unlink(missing_ok=True)
                    except OSError as e:
                        logger.warning(f"Could not delete older release {old}: {e}")
                    else:
                        stale_marker(old).unlink(missing_ok=True)

    def clear(self, key: str | None = None) -> None:
        """Clear cached data.

        A file another process holds open on Windows cannot be deleted. It
        stays on disk, with a warning, and its record goes all the same, so a
        scan converting it raises. The next download of the same URL replaces
        the payload, and the next conversion of its dataset removes the
        derived files ``remove_older_releases`` does not keep.

        Clearing is explicit, so it also deletes Parquet files a `lease` holds.

        Args:
            key: If provided, clear only this entry. If None, clear all.
        """
        with self._lock:
            manifest = self._load_manifest()

            if key is None:
                for record in manifest.values():
                    _warn_held_open(self._remove_payload(record["filename"]))
                manifest.clear()
                logger.info("Cleared all bulk cache entries")
            elif key in manifest:
                _warn_held_open(self._remove_payload(manifest[key]["filename"]))
                del manifest[key]
                logger.info(f"Cleared cache entry: {key}")
            else:
                logger.warning(f"Cache key not found: {key}")

            self._save_manifest(manifest)

    def discard(self, key: str) -> None:
        """Drop a corrupt payload and its record, keeping derived files a `lease` holds.

        This is the automatic counterpart of ``clear(key)``. A kept file loses
        its record and is marked stale, since a CRS file is a hard link to the
        corrupt payload. The next scan of the same release replaces a stale
        file with one made from a fresh download, and a prune removes it
        after its lease is closed.

        Args:
            key: The manifest key of the corrupt payload.
        """
        with self._lock:
            manifest = self._load_manifest()
            record = manifest.pop(key, None)
            if record is None:
                return
            with lease_guard(self.base_dir):
                held_open = self._remove_payload(record["filename"], keep_leased=True)
            _warn_held_open(held_open)
            self._save_manifest(manifest)
            logger.info(f"Discarded corrupt cache entry: {key}")

    def list_records(self) -> list[dict[str, Any]]:
        """List all cached entries with metadata.

        Returns:
            List of dicts containing cache record information.
        """
        with self._lock:
            manifest = self._load_manifest()
            records = []

            for key, record in manifest.items():
                file_path = self.base_dir / record["filename"]
                size_mb = 0.0
                if file_path.exists():
                    size_mb = file_path.stat().st_size / (1024 * 1024)

                downloaded = datetime.strptime(record["downloaded_at"], ISO_FORMAT)
                age = datetime.now(UTC) - downloaded

                records.append(
                    {
                        "key": key,
                        "filename": record["filename"],
                        "downloaded_at": record["downloaded_at"],
                        "age_days": age.days + age.seconds / 86400,
                        "ttl_days": record["ttl_days"],
                        "version": record.get("version"),
                        "source": record.get("source", "download"),
                        "url": record.get("url"),
                        "flow_url": record.get("flow_url"),
                        "label": record.get("label"),
                        "release": record.get("release"),
                        "last_modified": record.get("last_modified"),
                        "content_hash": record.get("content_hash"),
                        "size_mb": size_mb,
                        "is_stale": not _is_registered(record)
                        and _past_ttl(downloaded, record["ttl_days"]),
                    }
                )

            return records

    def stats(self) -> dict[str, Any]:
        """Get cache statistics.

        Returns:
            Dict with total_entries, total_size_mb, stale_entries.
        """
        records = self.list_records()
        total_size = sum(r["size_mb"] for r in records)
        stale_count = sum(1 for r in records if r["is_stale"])

        return {
            "total_entries": len(records),
            "total_size_mb": total_size,
            "stale_entries": stale_count,
        }

    def _remove_payload(
        self, filename: str, *, keep_leased: bool = False
    ) -> list[Path]:
        """Delete a cached payload and the ``{key}-*.parquet`` files derived from it.

        Args:
            filename: The payload's file name in the cache directory.
            keep_leased: If True, keep derived files a `lease` holds. Hold the
                lease guard.

        Returns:
            The files left on disk because another process on Windows holds
            them open.
        """
        path = self.base_dir / filename
        held_open = []
        derived = []
        for file in derived_files(path):
            if keep_leased and leased(file):
                stale_marker(file).touch()
            else:
                derived.append(file)
        for file in [*derived, path]:
            try:
                file.unlink(missing_ok=True)
            except OSError as e:
                if not _held_open(e):
                    raise
                held_open.append(file)
            else:
                stale_marker(file).unlink(missing_ok=True)
        return held_open

    def _release_files(self, manifest: dict, record: dict) -> list[Path]:
        """The derived files of *record*'s dataset, newest first.

        The dataset is every record with *record*'s ``flow_url`` and
        ``label``, or *record* alone when it has none.
        """
        dataset = _dataset(record)
        records = (
            [record]
            if dataset is None
            else [other for other in manifest.values() if _dataset(other) == dataset]
        )
        files = [
            derived
            for other in records
            for derived in derived_files(self.base_dir / other["filename"])
        ]
        return sorted(files, key=_mtime_ns, reverse=True)

    def _install[T](self, path: Path, write: Callable[[Path], T]) -> T:
        """Write a payload to a host+pid tmp file, validate it, then move it to *path*.

        A payload that fails validation never reaches *path*, so the file
        already there survives a failed download or registration.

        Returns:
            What *write* returned.
        """
        tmp_path = Path(f"{path}.tmp-{_HOSTNAME}-{os.getpid()}")
        try:
            written = write(tmp_path)
            validate_payload_or_raise(tmp_path)
            tmp_path.replace(path)
        finally:
            tmp_path.unlink(missing_ok=True)
        return written

    def _is_stale(self, record: dict, entry: CacheEntry) -> bool:
        """Check if cached entry is stale.

        An entry is kept while the host announces an older file
        (`offers_older_file`). Any other entry is stale if:
        1. Version changed (explicit cache bust)
        2. Age exceeds TTL, unless the entry was registered
        """
        if offers_older_file(record, entry.version, entry.last_modified):
            logger.info(
                f"{entry.key}: the host announces {entry.version!r}, an older "
                "file than the cached copy; keeping the cached copy."
            )
            return False

        if entry.version is not None and entry.version != record.get("version"):
            return True

        if _is_registered(record):
            return False

        downloaded = datetime.strptime(record["downloaded_at"], ISO_FORMAT)
        return _past_ttl(downloaded, entry.ttl_days)

    def _load_manifest(self) -> dict:
        """Load manifest from disk."""
        if not self.manifest_path.exists():
            return {}

        try:
            with self.manifest_path.open("r") as f:
                return json.load(f)
        except (json.JSONDecodeError, OSError) as e:
            logger.warning(f"Failed to load manifest: {e}. Starting fresh.")
            return {}

    def _save_manifest(self, manifest: dict) -> None:
        """Save manifest to disk atomically using host+pid tmp suffix."""
        tmp_path = Path(f"{self.manifest_path}.tmp-{_HOSTNAME}-{os.getpid()}")
        try:
            with tmp_path.open("w") as f:
                json.dump(manifest, f, indent=2)
            tmp_path.replace(self.manifest_path)
        finally:
            tmp_path.unlink(missing_ok=True)

    def _sweep_stale_tmp_files(self) -> None:
        """Remove *.tmp-* files and snapshot directories older than 24 hours.

        A snapshot directory's mtime is when its payload was linked in; the
        payload's own mtime is the cached file's, so it says nothing about the
        snapshot's age.
        """
        now = datetime.now(UTC).timestamp()
        for tmp_file in self.base_dir.glob("*.tmp-*"):
            try:
                age = now - tmp_file.stat().st_mtime
                if age > _TMP_MAX_AGE_SECONDS:
                    tmp_file.unlink(missing_ok=True)
                    logger.info(f"Swept stale tmp file: {tmp_file}")
            except OSError as e:
                logger.warning(f"Could not inspect/remove tmp file {tmp_file}: {e}")
        for snapshot_dir in self.base_dir.glob(f"{_SNAPSHOT_PREFIX}*"):
            try:
                if now - snapshot_dir.stat().st_mtime > _TMP_MAX_AGE_SECONDS:
                    shutil.rmtree(snapshot_dir)
                    logger.info(f"Swept stale snapshot: {snapshot_dir}")
            except OSError as e:
                logger.warning(f"Could not inspect/remove snapshot {snapshot_dir}: {e}")

    def _evict_expired(self) -> None:
        """Delete expired downloads that a newer copy of the same dataset replaces.

        A downloaded entry goes, with its file, when it is past its own TTL and
        the manifest holds a later download or registration of the same
        dataset (same ``flow_url`` and ``label``) whose file exists, "later"
        as ``_recency`` ranks it. A
        dataset's newest copy is never deleted: it stays stale, so an online
        read refetches it and an offline read can still use it. Entries with no
        ``flow_url`` and ``label`` are never replaced, and registered entries
        have no TTL, so neither is deleted here. Nor is an entry holding one
        of its dataset's two newest derived files (see
        ``remove_older_releases``), so a release a reader may still hold
        survives a URL change. An entry with a derived file a `lease` holds
        stays, record and all, until a sweep finds it unleased.
        """
        manifest = self._load_manifest()
        try:
            newest: dict[tuple[str, str], tuple[int, datetime]] = {}
            for record in manifest.values():
                dataset = _dataset(record)
                if dataset is None or not (self.base_dir / record["filename"]).exists():
                    continue
                recency = _recency(record)
                newest[dataset] = max(newest.get(dataset, recency), recency)

            expired = []
            for key, record in manifest.items():
                dataset = _dataset(record)
                if _is_registered(record) or dataset is None:
                    continue
                recency = _recency(record)
                _, downloaded = recency
                if newest.get(dataset, recency) > recency and _past_ttl(
                    downloaded, record["ttl_days"]
                ):
                    expired.append(key)
            kept = {
                path
                for key in expired
                for path in self._release_files(manifest, manifest[key])[:2]
            }
            expired = [
                key
                for key in expired
                if kept.isdisjoint(
                    derived_files(self.base_dir / manifest[key]["filename"])
                )
            ]
        except (KeyError, TypeError, ValueError) as e:
            logger.warning(f"Expiry sweep skipped due to manifest parse error: {e}")
            return
        if not expired:
            return

        for key in expired:
            file_path = self.base_dir / manifest[key]["filename"]
            # Keep the record of a file not removed so the next sweep retries.
            try:
                with lease_guard(self.base_dir):
                    if any(leased(path) for path in derived_files(file_path)):
                        logger.info(f"Keeping expired {file_path}: a reader leases it.")
                        continue
                    held_open = self._remove_payload(manifest[key]["filename"])
            except OSError as e:
                logger.warning(f"Could not remove expired cache file {file_path}: {e}")
                continue
            if held_open:
                _warn_held_open(held_open)
                continue
            logger.info(f"Expired cache entry removed: {file_path}")
            del manifest[key]

        self._save_manifest(manifest)


def derived_files(payload: Path) -> list[Path]:
    """The ``{key}-*.parquet`` files derived from the cached *payload*."""
    return list(payload.parent.glob(f"{payload.stem}-*.parquet"))


def stale_marker(derived: Path) -> Path:
    """The file whose presence says *derived* came from a payload discarded as corrupt."""
    return derived.with_name(f".{derived.stem}.stale")


def _held_open(error: OSError) -> bool:
    """Whether *error* is Windows refusing to delete a file another process holds open."""
    # 32 is ERROR_SHARING_VIOLATION.
    return isinstance(error, PermissionError) and getattr(error, "winerror", None) == 32


def http_date(header: str | None) -> datetime | None:
    """The UTC time of a Last-Modified *header*, or None if missing or unreadable."""
    if not header:
        return None
    try:
        value = parsedate_to_datetime(header)
    except (TypeError, ValueError):
        return None
    # RFC 5322 reads a `-0000` zone as unknown and returns a naive time.
    # HTTP dates are GMT.
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value


def offers_older_file(
    record: Mapping[str, Any], version: str | None, last_modified: str | None
) -> bool:
    """Whether the file a host offers is one the cached *record*'s copy replaced.

    An edge cache in front of a host can answer with a file the host has
    since replaced, after a newer copy was cached. The offered file is older
    when its Last-Modified date is earlier than the record's, or when its
    *version* is the record's ``discarded_version``, the token of a download
    already found older.

    Always False once the cached copy was downloaded more than
    `_OLDER_FILE_DAYS` ago, so a file the host withdrew and replaced with an
    earlier one gives way. A missing or unreadable date does not count.

    Args:
        record: The cache record of the file's URL.
        version: The token of the file offered, or None.
        last_modified: The raw Last-Modified header of the file offered, or
            None.
    """
    try:
        downloaded = datetime.strptime(record["downloaded_at"], ISO_FORMAT)
    except (KeyError, TypeError, ValueError):
        return False
    if _past_ttl(downloaded, _OLDER_FILE_DAYS):
        return False
    if version is not None and version == record.get("discarded_version"):
        return True
    offered, cached = http_date(last_modified), http_date(record.get("last_modified"))
    return offered is not None and cached is not None and offered < cached


def _past_ttl(downloaded: datetime, ttl_days: int) -> bool:
    """Whether a download made at *downloaded* is older than *ttl_days*."""
    return datetime.now(UTC) - downloaded > timedelta(days=ttl_days)


def _warn_held_open(files: list[Path]) -> None:
    for file in files:
        logger.warning(f"Could not delete {file}: another process holds it open.")


def _mtime_ns(path: Path) -> int:
    """*path*'s modification time, or 0 for a file another process removed."""
    try:
        return path.stat().st_mtime_ns
    except OSError:
        return 0


def _delivery_fields(delivered: Delivery | tuple[str, str] | None) -> dict[str, Any]:
    """The manifest fields for what a fetcher returned.

    A fetcher may return a plain ``(token, kind)`` validator, or ``None`` for a
    download that carried no validator. Both describe a download from the
    file's own host.
    ``content_hash`` appears only when the fetcher knew it.
    """
    if not isinstance(delivered, Delivery):
        version, version_kind = delivered or (None, None)
        return {
            "version": version,
            "version_kind": version_kind,
            "last_modified": None,
            "source": "download",
            "release": None,
        }
    fields = {
        "version": delivered.version,
        "version_kind": delivered.version_kind,
        "last_modified": delivered.last_modified,
        "source": delivered.source,
        "release": delivered.release,
    }
    if delivered.content_hash is not None:
        fields["content_hash"] = delivered.content_hash
    return fields


def _confirmed_release(entry: CacheEntry, version: str | None) -> str | None:
    """``entry.release`` when the payload's *version* is ``entry.version``.

    The label release was resolved alongside ``entry.version``, so it names
    a payload only when that payload carries the same version.
    """
    if version is None or version != entry.version:
        return None
    return entry.release


def _dataset(record: dict) -> tuple[str, str] | None:
    """The ``(flow_url, label)`` a record was resolved from, or None if unrecorded."""
    flow_url, label = record.get("flow_url"), record.get("label")
    if flow_url is None or label is None:
        return None
    return flow_url, label


def _payload_id(record: Mapping[str, Any]) -> str:
    """The id of the payload *record* describes, unique to each download or registration.

    ``seq`` orders records but repeats after a ``clear``, so it cannot tell a
    replaced payload from the one a caller read. A record written before
    ``payload_id`` was recorded is identified by its ``seq`` and
    ``downloaded_at``. Any replacement writes a new id.
    """
    if payload_id := record.get("payload_id"):
        return payload_id
    return f"legacy:{record.get('seq')}:{record.get('downloaded_at')}"


def _next_seq(manifest: dict) -> int:
    """The ``seq`` for the next record written: one more than the largest so far.

    It orders records (see ``_recency``) and can repeat after a ``clear``.
    ``_payload_id`` identifies a payload.
    """
    return max((record.get("seq", 0) for record in manifest.values()), default=0) + 1


def _recency(record: dict) -> tuple[int, datetime]:
    """Rank a record by when it was written: ``seq``, then ``downloaded_at``.

    ``downloaded_at`` has one-second resolution, so two records written in the
    same second tie on it; ``seq`` orders them. A record written before ``seq``
    was recorded ranks as ``seq`` 0, below every record written since.
    """
    return record.get("seq", 0), datetime.strptime(record["downloaded_at"], ISO_FORMAT)


def _is_registered(record: dict) -> bool:
    """True for a manifest record written by ``CacheManager.register``."""
    return record.get("source") == "registered"


_BULK_CACHE_MANAGER: CacheManager | None = None


def bulk_cache_manager() -> CacheManager:
    """Get the global bulk cache manager singleton.

    Returns:
        CacheManager: The global cache manager instance.
    """
    global _BULK_CACHE_MANAGER
    if _BULK_CACHE_MANAGER is None:
        _BULK_CACHE_MANAGER = CacheManager()
    return _BULK_CACHE_MANAGER


def _reset_bulk_cache_manager() -> None:
    """Reset the singleton so the next access rebuilds against the current cache dir."""
    global _BULK_CACHE_MANAGER
    _BULK_CACHE_MANAGER = None


register_cache_dir_change_listener(_reset_bulk_cache_manager)
