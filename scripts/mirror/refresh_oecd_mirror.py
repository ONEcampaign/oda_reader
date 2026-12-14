"""Refresh the R2 mirror of OECD bulk files behind bulk.developmentfinance.org.

For each dataset in ``BULK_DATASETS`` the script first reads OECD's current
release of the dataset from the SDMX API: the dataflow's "actual" content
constraint, identified by its version, ``validFrom`` and observation count.
OECD changes that constraint when it publishes the dataset, about three times
a year.

When the manifest records that the mirror's copy was confirmed for that
release, and the bucket holds the entry's object at its recorded size, the
dataset is current: the script stamps the entry's ``checked_at`` and sends no
request to OECD's file server.

Otherwise it resolves OECD's bulk-file URL and probes its version token. A
new token, or an object missing from the bucket, means a download: the script
checks that the file is a whole zip or parquet file, uploads it to
``oecd/<dataset>/<sha256><ext>``, replaces the entry, and confirms the entry
for the release. When the bucket already holds that object it is copied onto
itself in place of the upload, so its write time is new and a prune keeps it.
An unchanged token means OECD's file server may not have regenerated the file
yet. The dataset stays unconfirmed, and later runs probe again, until
`RELEASE_GRACE` after the refresher first read the release; an unchanged token
after that is confirmed with a warning. It writes the manifest last. A refresh
deletes nothing, so a replaced object stays in the bucket until a prune
removes it.

The manifest records the release on each entry in two fields that
``oda_reader.download.mirror.parse_manifest`` ignores. ``release`` holds the
latest release the refresher read for the entry: ``version``, ``valid_from``
and ``obs_count`` from the constraint, ``first_seen``, and ``confirmed_at``,
the time the mirror confirmed its copy for that release, or null while it has
not. ``downloaded_release`` holds the release current when the entry's file
was downloaded, or null when the file predates the release record.

``--prune`` runs a prune in place of a refresh. It deletes each dataset's
objects that the live manifest does not name and that were written more than
seven days ago. Before each delete it checks that the manifest still has the
ETag it read and that the lease is still its own, and stops with exit 1 at the
first change, so it never deletes an object a newer manifest names.

One run at a time, refresh or prune, holds the lease
``locks/oecd-refresh.json``, outside the prefix the Worker serves. A run takes
it with a conditional write and exits 1 without touching the bucket while
another run's lease is live. A lease expires 90 minutes after it was taken,
and a run that finds an expired or released lease takes it over. The manifest
is published only if it still has the ETag read at the start of the run and
the lease is still the run's own; otherwise the run exits 1 without
publishing.

A dataset that fails keeps its entry unchanged, ``checked_at`` included: the
SDMX API refused the release read, OECD's file server refused the probe or
the download, or anything else went wrong. The script refreshes the other
datasets, writes the manifest, and exits 1. A run that publishes the manifest
with every dataset current prints one JSON line to standard output whose
``event`` is ``oda_mirror_current``. The Cloud Run alert
``oda-mirror-refresh mirror not confirmed current`` counts these lines.

The current manifest is read through the S3 API, so a run works while the
Worker serving the public URL is down.

Usage:
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror --dry-run
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror \\
        --dataset dac1 --dataset dac2a
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror \\
        --prune [--dry-run]

Environment:
    R2_ACCOUNT_ID: Cloudflare account id; the S3 endpoint is
        ``https://<R2_ACCOUNT_ID>.r2.cloudflarestorage.com``.
    R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY: An R2 API token with Object Read
        & Write on the bucket.
    R2_BUCKET: The bucket name, ``developmentfinance-bulk`` when unset.
"""

import argparse
import dataclasses
import json
import logging
import os
import re
import socket
import sys
import tempfile
import typing
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

from oda_reader._http_primitives import get_response_text
from oda_reader.download.download_tools import (
    BULK_DATASETS,
    _extract_dataflow_id_from_flow_url,
    _probe_bulk_file,
    _refused,
    _resolve_bulk_file,
    _stream_to_file,
)
from oda_reader.download.mirror import (
    MANIFEST_KEY,
    MIRROR_ENV_VAR,
    OBJECT_PREFIX,
    MirrorFile,
    MirrorManifest,
    MirrorManifestError,
    TokenKind,
    dump_manifest,
    file_sha256,
    parse_manifest,
)
from oda_reader.download.version_discovery import AGENCY_ID, sdmx_rest_host
from oda_reader.exceptions import BulkDownloadHTTPError, validate_payload_or_raise

logger = logging.getLogger("refresh_oecd_mirror")

ATTRIBUTION = (
    "Source: OECD, Development Assistance Committee statistics, "
    "https://www.oecd.org/en/data/. Copied unchanged by ONE Campaign; "
    "OECD does not endorse this copy."
)
DEFAULT_BUCKET = "developmentfinance-bulk"
LOCK_KEY = "locks/oecd-refresh.json"
# Longer than the Cloud Run job's one-hour task timeout, so a live run keeps its
# lease, and short enough that a lease left by a killed 05:30 UTC run has
# expired by the laptop run at 09:30 local, 07:30 UTC in summer.
LOCK_TTL = timedelta(minutes=90)
# An object written this recently may belong to a run still in progress, or
# be named by a manifest a reader fetched before the current one.
PRUNE_MIN_AGE = timedelta(days=7)
# The `event` of the JSON line a run prints when it publishes the manifest with
# every dataset current. The log-based metric in mirror/cloudrun/deploy.sh
# matches on it.
CURRENT_EVENT = "oda_mirror_current"
# How long after the refresher first reads a release it keeps waiting for
# OECD's file server to serve a new file. Bulk files appear within hours of
# the API release, before or after it.
RELEASE_GRACE = timedelta(days=3)
# The REST resource that returns a dataflow's content constraints as SDMX-JSON,
# and the id prefix of the "actual" constraint OECD keeps for each dataflow.
_CONSTRAINT_ACCEPT = "application/vnd.sdmx.structure+json;version=1.0"
_ACTUAL_CONSTRAINT_PREFIX = "CR_A_"
_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

_OBJECT_CACHE_CONTROL = "public, max-age=31536000, immutable"
_MANIFEST_CACHE_CONTROL = "public, max-age=300"
_CONTENT_TYPES = {
    ".zip": "application/zip",
    ".parquet": "application/vnd.apache.parquet",
    ".csv": "text/csv",
}
_EXTENSION_RE = re.compile(r"\.[a-z0-9]+")
# The headers `download_tools._ensure_cached_bulk_file` sends, so the mirror
# holds the bytes a reader would have cached.
_DOWNLOAD_HEADERS = {"Accept-Encoding": "gzip"}
# The error codes R2 and S3 answer a failed If-Match or If-None-Match with:
# 412 when the condition is false, 409 when a concurrent conditional write won.
_CONDITION_FAILED_CODES = {"PreconditionFailed", "ConditionalRequestConflict"}
_CONDITION_FAILED_STATUSES = {409, 412}

# A boto3 S3 client. boto3 ships no type information, so the alias only
# documents intent.
type S3Client = typing.Any


class RefreshError(Exception):
    """OECD's response or the stored object cannot back a manifest entry."""


class RefreshConflictError(Exception):
    """Another run holds the lease or changed the manifest during this run."""


@dataclasses.dataclass(frozen=True, slots=True)
class _Lease:
    """The body of the lease object at `LOCK_KEY`."""

    owner: str
    host: str
    started_at: datetime
    expires_at: datetime
    released: bool = False

    def dump(self) -> bytes:
        return json.dumps(
            {
                "owner": self.owner,
                "host": self.host,
                "started_at": self.started_at.isoformat(),
                "expires_at": self.expires_at.isoformat(),
                "released": self.released,
            }
        ).encode()

    @classmethod
    def parse(cls, body: bytes) -> typing.Self:
        data = json.loads(body)
        return cls(
            owner=data["owner"],
            host=data["host"],
            started_at=datetime.fromisoformat(data["started_at"]),
            expires_at=datetime.fromisoformat(data["expires_at"]),
            released=data["released"],
        )


@dataclasses.dataclass(frozen=True, slots=True)
class _Held:
    """A lease this run holds, with the ETag its last write returned."""

    lease: _Lease
    etag: str


@dataclasses.dataclass(frozen=True, slots=True)
class _Release:
    """One OECD release of a dataset, as its actual content constraint names it.

    Attributes:
        version: The constraint's version, e.g. ``"1.8"``.
        valid_from: The constraint's ``validFrom``, as OECD sent it.
        obs_count: The observation count in the constraint's ``obs_count``
            annotation, or None when it carries none.
    """

    version: str
    valid_from: str
    obs_count: int | None

    def __str__(self) -> str:
        return f"{self.version} (validFrom {self.valid_from})"

    def dump(self) -> dict[str, object]:
        return {
            "version": self.version,
            "valid_from": self.valid_from,
            "obs_count": self.obs_count,
        }

    @classmethod
    def parse(cls, raw: object) -> typing.Self:
        """Read a release `dump` wrote.

        Raises:
            ValueError: If *raw* lacks a field or holds one of another type.
        """
        if not isinstance(raw, dict):
            raise ValueError(f"expected an object, got {raw!r}")
        version, valid_from = raw.get("version"), raw.get("valid_from")
        obs_count = raw.get("obs_count")
        if (
            not isinstance(version, str)
            or not isinstance(valid_from, str)
            or isinstance(obs_count, bool)
            or not isinstance(obs_count, int | None)
        ):
            raise ValueError(f"invalid release {raw!r}")
        return cls(version=version, valid_from=valid_from, obs_count=obs_count)


@dataclasses.dataclass(frozen=True, slots=True)
class _ReleaseRecord:
    """What the manifest records about OECD's release for one entry.

    Attributes:
        release: The latest release the refresher read for the entry's dataset.
        first_seen: When the refresher first read *release*.
        confirmed_at: When the mirror confirmed its copy for *release*, by a
            download or by an unchanged file after `RELEASE_GRACE`, or None
            while it has not.
        downloaded: The release current when the entry's file was downloaded,
            or None when the download predates the record.
    """

    release: _Release
    first_seen: datetime
    confirmed_at: datetime | None
    downloaded: _Release | None

    def confirms(self, release: _Release) -> bool:
        """Whether the mirror's copy is confirmed for *release*."""
        return self.confirmed_at is not None and self.release == release

    def dump(self) -> dict[str, object]:
        """The entry fields that hold the record."""
        return {
            "release": {
                **self.release.dump(),
                "first_seen": _format_timestamp(self.first_seen),
                "confirmed_at": (
                    None
                    if self.confirmed_at is None
                    else _format_timestamp(self.confirmed_at)
                ),
            },
            "downloaded_release": (
                None if self.downloaded is None else self.downloaded.dump()
            ),
        }

    @classmethod
    def parse(cls, raw: dict[str, typing.Any], *, url: str) -> typing.Self | None:
        """Read the record from the manifest entry *raw*, or None when it has none.

        Raises:
            MirrorManifestError: If the record is malformed.
        """
        if "release" not in raw:
            return None
        try:
            release = raw["release"]
            if not isinstance(release, dict):
                raise ValueError(f"expected an object, got {release!r}")
            confirmed_at = release["confirmed_at"]
            downloaded = raw.get("downloaded_release")
            return cls(
                release=_Release.parse(release),
                first_seen=_parse_timestamp(release["first_seen"]),
                confirmed_at=(
                    None if confirmed_at is None else _parse_timestamp(confirmed_at)
                ),
                downloaded=None if downloaded is None else _Release.parse(downloaded),
            )
        except (KeyError, TypeError, ValueError) as e:
            raise MirrorManifestError(
                f"Manifest entry {url!r} has an invalid release record: {e!r}"
            ) from e


def _format_timestamp(value: datetime) -> str:
    return value.astimezone(UTC).strftime(_TIMESTAMP_FORMAT)


def _parse_timestamp(raw: object) -> datetime:
    """An aware UTC time from ISO 8601 text with an offset.

    Raises:
        ValueError: If *raw* is not such text.
    """
    if not isinstance(raw, str):
        raise ValueError(f"expected a timestamp, got {raw!r}")
    value = datetime.fromisoformat(raw)
    if value.tzinfo is None:
        raise ValueError(f"timestamp {raw!r} has no offset")
    return value.astimezone(UTC)


def _now() -> datetime:
    return datetime.now(UTC)


# ---------------------------------------------------------------------------
# Refresh
# ---------------------------------------------------------------------------


def refresh_mirror(
    client: S3Client,
    *,
    bucket: str,
    datasets: typing.Sequence[str],
    dry_run: bool,
) -> list[str]:
    """Refresh *datasets* in the mirror and return the names that failed.

    Args:
        client: A boto3 S3 client pointed at R2.
        bucket: The bucket holding the mirror.
        datasets: `BULK_DATASETS` names to refresh, in order.
        dry_run: If True, log what would change and write nothing.

    Returns:
        The datasets that failed, in run order. Their entries are unchanged.

    Raises:
        RefreshConflictError: If another run holds a live lease, in which
            case nothing is written, or the manifest or lease changed during
            this run, in which case nothing is published.
        MirrorManifestError: If the bucket's manifest exists but is invalid.
            Nothing but the lease is written.
    """
    if dry_run:
        return _refresh(client, bucket=bucket, datasets=datasets, held=None)

    held = _acquire_lease(client, bucket=bucket)
    try:
        return _refresh(client, bucket=bucket, datasets=datasets, held=held)
    finally:
        _release_lease(client, bucket=bucket, held=held)


def _refresh(
    client: S3Client,
    *,
    bucket: str,
    datasets: typing.Sequence[str],
    held: _Held | None,
) -> list[str]:
    """`refresh_mirror` under *held*, or a dry run when *held* is None."""
    dry_run = held is None
    current, records, manifest_etag = _read_manifest(client, bucket=bucket)
    files = dict(current.files) if current is not None else {}
    failed: list[str] = []
    confirmed: dict[str, _Release] = {}

    for dataset in datasets:
        try:
            release = _refresh_dataset(
                client,
                bucket=bucket,
                dataset=dataset,
                files=files,
                records=records,
                dry_run=dry_run,
            )
        except Exception:
            # One dataset's failure does not stop the others. The run still
            # exits non-zero.
            logger.exception(f"{dataset}: refresh failed; its entry is unchanged.")
            failed.append(dataset)
            continue
        if release is not None:
            confirmed[dataset] = release

    if held is None:
        logger.info("Dry run: wrote nothing.")
        return failed

    # A run that outlived its lease may have had objects its entries name
    # deleted by a prune that took the lease over.
    if _etag(client, bucket=bucket, key=LOCK_KEY) != held.etag:
        raise RefreshConflictError(
            f"Another run took over {LOCK_KEY} during this run, so the run "
            "published nothing. Run the refresher again."
        )
    manifest = MirrorManifest(generated_at=_now(), attribution=ATTRIBUTION, files=files)
    # Publish only over the manifest this run started from, so a concurrent
    # write is never lost.
    condition = (
        {"IfMatch": manifest_etag}
        if manifest_etag is not None
        else {"IfNoneMatch": "*"}
    )
    try:
        client.put_object(
            Bucket=bucket,
            Key=MANIFEST_KEY,
            Body=_dump_manifest(manifest, records).encode(),
            ContentType="application/json",
            CacheControl=_MANIFEST_CACHE_CONTROL,
            **condition,
        )
    except client.exceptions.ClientError as e:
        if not _condition_failed(e):
            raise
        raise RefreshConflictError(
            f"{MANIFEST_KEY} changed during this run, so the run published "
            "nothing. Run the refresher again."
        ) from e
    logger.info(f"Wrote {MANIFEST_KEY} with {len(files)} entries.")
    if failed:
        return failed
    waiting = [dataset for dataset in datasets if dataset not in confirmed]
    if waiting:
        logger.info(
            f"Not current yet, waiting for OECD's new files: {', '.join(waiting)}."
        )
    else:
        _log_current(manifest, releases=confirmed)
    return failed


def _log_current(manifest: MirrorManifest, *, releases: dict[str, _Release]) -> None:
    """Print the JSON line that records a publish with every dataset current.

    Cloud Run parses a JSON line on standard output into ``jsonPayload``, which
    the log-based metric behind the "not confirmed current" alert filters on.
    """
    line = {
        "severity": "INFO",
        "message": (
            f"Published {MANIFEST_KEY}; the mirror holds OECD's current release "
            "of every dataset."
        ),
        "event": CURRENT_EVENT,
        "generated_at": manifest.generated_at.isoformat(),
        "datasets": list(releases),
        "releases": {dataset: r.dump() for dataset, r in releases.items()},
    }
    print(json.dumps(line), flush=True)


def _refresh_dataset(
    client: S3Client,
    *,
    bucket: str,
    dataset: str,
    files: dict[str, MirrorFile],
    records: dict[str, _ReleaseRecord],
    dry_run: bool,
) -> _Release | None:
    """Bring *dataset*'s entry in *files* and *records* up to date with OECD, in place.

    Returns:
        OECD's current release of *dataset* when the mirror's copy is
        confirmed for it, or None while the mirror waits for OECD's file
        server to serve the release's file, and on a dry run that would
        download.

    Raises:
        RefreshError: If the SDMX API does not return the dataset's release,
            OECD's file server refuses the version request or the download or
            answers without a version token, or the bucket does not hold the
            entry's object at the downloaded size.
        BulkPayloadCorruptError: If the download is not a whole zip or
            parquet file.
    """
    flow_url, label = BULK_DATASETS[dataset]
    release = _read_release(flow_url)
    url, label_release = _resolve_bulk_file(
        flow_url, label, bypass_annotation_cache=True
    )
    now = _now()
    current = files.get(url)
    record = records.get(url) if current is not None else None

    if current is not None and record is not None and record.confirms(release):
        stored = _stored_size(client, bucket=bucket, key=current.object)
        if stored == current.size:
            files[url] = dataclasses.replace(current, checked_at=now)
            logger.info(
                f"{dataset}: confirmed for OECD's release {release}; stamped "
                "checked_at without asking OECD's file server."
            )
            return release
        logger.warning(
            f"{dataset}: confirmed for OECD's release {release}, but {bucket} "
            f"holds {current.object} at {stored} bytes, not {current.size}; "
            "asking OECD's file server."
        )

    first_seen = _first_seen(release, record=record, entry=current, now=now)
    probe = _probe_bulk_file(url)
    probed = probe.token
    if probe.refused:
        raise RefreshError(_refusal(dataset, release, "version request", url))
    if probed is None:
        raise RefreshError(f"OECD sent no version token for {url}.")

    if current is not None and current.token == probed:
        stored = _stored_size(client, bucket=bucket, key=current.object)
        if stored == current.size:
            return _unchanged_file(
                dataset,
                url=url,
                entry=current,
                files=files,
                records=records,
                release=release,
                first_seen=first_seen,
                label_release=label_release,
                last_modified=probe.last_modified,
                now=now,
            )
        logger.warning(
            f"{dataset}: unchanged at {probed}, but {bucket} holds "
            f"{current.object} at {stored} bytes, not {current.size}; "
            "downloading again."
        )

    if dry_run:
        held = current.token if current is not None else "nothing"
        logger.info(f"{dataset}: would download {url} ({probed}; mirror holds {held}).")
        return None

    extension = _extension(url)
    with tempfile.TemporaryDirectory(prefix="oda-mirror-") as tmp:
        path = Path(tmp) / f"download{extension}"
        try:
            delivery = _stream_to_file(url, _DOWNLOAD_HEADERS, path)
        except BulkDownloadHTTPError as e:
            if not _refused(e):
                raise
            raise RefreshError(_refusal(dataset, release, "download", url)) from e
        if delivery is None or delivery.version is None:
            raise RefreshError(
                f"OECD served {url} with neither ETag nor Last-Modified."
            )
        token = delivery.version
        # `_stream_to_file` takes the kind from `_response_validator`, which
        # yields only "etag" or "last_modified".
        token_kind = typing.cast(TokenKind, delivery.version_kind)
        validate_payload_or_raise(path)
        sha256 = file_sha256(path)
        size = path.stat().st_size
        key = f"{OBJECT_PREFIX}{dataset}/{sha256}{extension}"
        # The key names the bytes, so an object already stored at the
        # download's size holds them.
        if _stored_size(client, bucket=bucket, key=key) == size:
            _renew_object(client, bucket=bucket, key=key)
            logger.info(f"{dataset}: {bucket} already holds {key}; renewed it.")
        else:
            client.upload_file(
                str(path),
                bucket,
                key,
                ExtraArgs={
                    "ContentType": _CONTENT_TYPES.get(
                        extension, "application/octet-stream"
                    ),
                    "CacheControl": _OBJECT_CACHE_CONTROL,
                },
            )
            logger.info(f"{dataset}: uploaded {key} ({size} bytes).")
            _confirm_object(client, bucket=bucket, key=key, size=size)

    # Entries for this dataset at another URL are left over from a URL OECD
    # retired. The new entry replaces them.
    dataset_prefix = f"{OBJECT_PREFIX}{dataset}/"
    for old_url in [u for u, e in files.items() if e.object.startswith(dataset_prefix)]:
        del files[old_url]
        records.pop(old_url, None)

    files[url] = MirrorFile(
        token=token,
        token_kind=token_kind,
        # The annotation's release names the probed file; bytes under any
        # other token may be a different release.
        label_release=label_release if token == probed else None,
        object=key,
        size=size,
        sha256=sha256,
        checked_at=now,
        last_modified=delivery.last_modified,
    )
    records[url] = _ReleaseRecord(
        release=release, first_seen=first_seen, confirmed_at=now, downloaded=release
    )
    logger.info(
        f"{dataset}: mirror now holds {token} for {url}, confirmed for OECD's "
        f"release {release}."
    )
    return release


def _unchanged_file(
    dataset: str,
    *,
    url: str,
    entry: MirrorFile,
    files: dict[str, MirrorFile],
    records: dict[str, _ReleaseRecord],
    release: _Release,
    first_seen: datetime,
    label_release: str | None,
    last_modified: str | None,
    now: datetime,
) -> _Release | None:
    """Record that OECD's file server still serves *entry*'s file for *release*.

    Within `RELEASE_GRACE` of *first_seen* the file may not be regenerated
    yet, so the entry keeps its ``checked_at`` and stays unconfirmed. After
    it, the file is taken as the release's, with a warning.

    Returns:
        *release* when the entry is confirmed for it, else None.
    """
    previous = records.get(url)
    downloaded = previous.downloaded if previous is not None else None
    if now - first_seen < RELEASE_GRACE:
        records[url] = _ReleaseRecord(
            release=release,
            first_seen=first_seen,
            confirmed_at=None,
            downloaded=downloaded,
        )
        logger.info(
            f"{dataset}: OECD published release {release}, and its file server "
            f"still serves {entry.token}. Not current; the refresher asks again "
            f"on each run until {_format_timestamp(first_seen + RELEASE_GRACE)}."
        )
        return None

    logger.warning(
        f"{dataset}: OECD's file server still serves {entry.token} "
        f"{RELEASE_GRACE.days} days or more after the refresher first read "
        f"release {release}, at {_format_timestamp(first_seen)}; confirming "
        "the mirror's copy for that release."
    )
    files[url] = dataclasses.replace(
        entry,
        label_release=label_release,
        checked_at=now,
        last_modified=_backfilled_last_modified(dataset, entry, last_modified),
    )
    records[url] = _ReleaseRecord(
        release=release, first_seen=first_seen, confirmed_at=now, downloaded=downloaded
    )
    return release


def _first_seen(
    release: _Release,
    *,
    record: _ReleaseRecord | None,
    entry: MirrorFile | None,
    now: datetime,
) -> datetime:
    """When the refresher first read *release* for the dataset's entry.

    An entry written before the refresher read releases has no record. The
    refresher then compared the file's version token every day, so for such
    an entry the release counts as seen from its ``validFrom``. A release
    published more than `RELEASE_GRACE` ago whose file is unchanged is then
    confirmed on the first run.
    """
    if record is not None and record.release == release:
        return record.first_seen
    if entry is not None and record is None:
        try:
            return min(now, _parse_timestamp(release.valid_from))
        except ValueError:
            return now
    return now


def _refusal(dataset: str, release: _Release, request: str, url: str) -> str:
    """The message for a refused *request* while the mirror lacks *release*."""
    return (
        f"OECD published {dataset} release {release}, which the mirror has not "
        f"confirmed, and OECD's file server refused the {request} for {url} "
        "(a Cloudflare challenge, a 403 or a 429). Refresh the mirror from a "
        "laptop with mirror/refresher/run-refresh.sh."
    )


def _read_release(flow_url: str) -> _Release:
    """OECD's current release of the dataflow at *flow_url*.

    Reads the dataflow's actual content constraint, ``CR_A_<dataflow id>``,
    from the SDMX REST host that serves the dataflow, past the HTTP cache.
    The request goes through ``oda_reader``'s rate limiter.

    Raises:
        RefreshError: If the API answers with an error or only a cached
            response is available, or the answer holds no actual constraint
            with a version and ``validFrom``.
    """
    dataflow_id = _extract_dataflow_id_from_flow_url(flow_url)
    if dataflow_id is None:
        raise RefreshError(f"{flow_url} names no dataflow.")
    constraint_id = _ACTUAL_CONSTRAINT_PREFIX + dataflow_id
    url = (
        f"{sdmx_rest_host(dataflow_id)}contentconstraint/{AGENCY_ID}/"
        f"{constraint_id}/latest"
    )
    status, text, from_cache = get_response_text(
        url, headers={"Accept": _CONSTRAINT_ACCEPT}, force_refresh=True
    )
    # With the API down, the HTTP cache may answer with an old response.
    if from_cache:
        raise RefreshError(f"The SDMX API did not answer {url}.")
    if status != 200:
        raise RefreshError(f"The SDMX API answered {url} with HTTP {status}.")
    try:
        constraints = json.loads(text)["data"]["contentConstraints"]
        constraint = next(
            c
            for c in constraints
            if c.get("id") == constraint_id and c.get("type") == "Actual"
        )
        version, valid_from = constraint["version"], constraint["validFrom"]
        annotations = constraint.get("annotations") or []
    except (ValueError, KeyError, TypeError, AttributeError, StopIteration) as e:
        raise RefreshError(
            f"{url} holds no actual content constraint {constraint_id}."
        ) from e
    if not isinstance(version, str) or not isinstance(valid_from, str):
        raise RefreshError(
            f"{constraint_id} at {url} has version {version!r} and validFrom "
            f"{valid_from!r}; expected two strings."
        )
    return _Release(
        version=version, valid_from=valid_from, obs_count=_obs_count(annotations)
    )


def _obs_count(annotations: object) -> int | None:
    """The count in a constraint's ``obs_count`` annotation, or None."""
    if not isinstance(annotations, list):
        return None
    for annotation in annotations:
        if isinstance(annotation, dict) and annotation.get("id") == "obs_count":
            title = annotation.get("title")
            return int(title) if isinstance(title, str) and title.isdigit() else None
    return None


# ---------------------------------------------------------------------------
# Prune
# ---------------------------------------------------------------------------


def prune_mirror(
    client: S3Client,
    *,
    bucket: str,
    datasets: typing.Sequence[str],
    dry_run: bool,
) -> list[str]:
    """Delete *datasets*' objects the live manifest does not name.

    Only objects written more than `PRUNE_MIN_AGE` ago are deleted. Before each
    delete the prune checks that the manifest still has the ETag it read and
    that the lease still has the ETag this run wrote, so it never deletes an
    object a manifest published during the prune names.

    Args:
        client: A boto3 S3 client pointed at R2.
        bucket: The bucket holding the mirror.
        datasets: `BULK_DATASETS` names whose objects to prune.
        dry_run: If True, log what would be deleted, take no lease, and write
            nothing.

    Returns:
        The keys deleted, or that would be deleted on a dry run.

    Raises:
        RefreshConflictError: If another run holds a live lease, in which case
            nothing is written, or the manifest or lease changed during the
            prune, in which case the prune stops before its next delete.
        MirrorManifestError: If the bucket's manifest exists but is invalid.
            Nothing is deleted.
    """
    if dry_run:
        return _prune(client, bucket=bucket, datasets=datasets, held=None)

    held = _acquire_lease(client, bucket=bucket)
    try:
        return _prune(client, bucket=bucket, datasets=datasets, held=held)
    finally:
        _release_lease(client, bucket=bucket, held=held)


def _prune(
    client: S3Client,
    *,
    bucket: str,
    datasets: typing.Sequence[str],
    held: _Held | None,
) -> list[str]:
    """`prune_mirror` under *held*, or a dry run when *held* is None."""
    manifest, _records, manifest_etag = _read_manifest(client, bucket=bucket)
    if manifest is None:
        # Without a manifest every object looks unnamed.
        logger.warning(f"No {MANIFEST_KEY} in {bucket}; pruned nothing.")
        return []

    named = {entry.object for entry in manifest.files.values()}
    cutoff = _now() - PRUNE_MIN_AGE
    paginator = client.get_paginator("list_objects_v2")
    stale = [
        item["Key"]
        for dataset in datasets
        for page in paginator.paginate(
            Bucket=bucket, Prefix=f"{OBJECT_PREFIX}{dataset}/"
        )
        for item in page.get("Contents", [])
        if item["Key"] not in named and item["LastModified"] < cutoff
    ]

    if held is None:
        for key in stale:
            logger.info(f"Dry run: would delete {key}.")
        logger.info(f"Dry run: would delete {len(stale)} objects.")
        return stale

    for key in stale:
        if _etag(client, bucket=bucket, key=MANIFEST_KEY) != manifest_etag:
            raise RefreshConflictError(
                f"{MANIFEST_KEY} changed during the prune, so it stopped before "
                f"deleting {key}. Run the prune again."
            )
        if _etag(client, bucket=bucket, key=LOCK_KEY) != held.etag:
            raise RefreshConflictError(
                f"Another run took over {LOCK_KEY} during the prune, so it "
                f"stopped before deleting {key}. Run the prune again."
            )
        client.delete_object(Bucket=bucket, Key=key)
        logger.info(f"Deleted {key}.")
    logger.info(f"Deleted {len(stale)} objects.")
    return stale


def _backfilled_last_modified(
    dataset: str, current: MirrorFile, probed: str | None
) -> str | None:
    """The ``last_modified`` an unchanged entry keeps after a probe.

    An entry without one takes the probe's. An entry with one keeps it,
    since an unchanged token means unchanged bytes, and a probe that
    disagrees is logged.
    """
    if current.last_modified is None:
        return probed
    if probed is not None and probed != current.last_modified:
        logger.warning(
            f"{dataset}: OECD now sends Last-Modified {probed!r} for token "
            f"{current.token}; keeping the recorded {current.last_modified!r}."
        )
    return current.last_modified


def _confirm_object(client: S3Client, *, bucket: str, key: str, size: int) -> None:
    """Check that *bucket* holds *key* at *size* bytes before an entry names it.

    The upload sends no checksum, so the stored object is read back here.

    Raises:
        RefreshError: If the object is missing or has another size.
    """
    stored = _stored_size(client, bucket=bucket, key=key)
    if stored != size:
        raise RefreshError(
            f"{bucket} holds {key} at {stored} bytes; the download was {size}."
        )


def _renew_object(client: S3Client, *, bucket: str, key: str) -> None:
    """Copy *key* onto itself so its LastModified is now.

    A prune deletes unnamed objects written more than `PRUNE_MIN_AGE` ago, so
    an old object a refresh is about to name again must look new. The copy
    keeps the object's content type, cache control, and user metadata.
    """
    head = client.head_object(Bucket=bucket, Key=key)
    client.copy_object(
        Bucket=bucket,
        Key=key,
        CopySource={"Bucket": bucket, "Key": key},
        MetadataDirective="REPLACE",
        ContentType=head.get("ContentType", "application/octet-stream"),
        CacheControl=head.get("CacheControl", _OBJECT_CACHE_CONTROL),
        Metadata=head.get("Metadata", {}),
    )


def _stored_size(client: S3Client, *, bucket: str, key: str) -> int | None:
    """The size of *key* in *bucket*, or None when the bucket does not hold it."""
    try:
        head = client.head_object(Bucket=bucket, Key=key)
    except client.exceptions.ClientError as e:
        if e.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 404:
            return None
        raise
    return head["ContentLength"]


def _extension(url: str) -> str:
    """The lowercase suffix of *url*'s path, or "" when the suffix is not alphanumeric."""
    suffix = Path(urlsplit(url).path).suffix.lower()
    return suffix if _EXTENSION_RE.fullmatch(suffix) else ""


# ---------------------------------------------------------------------------
# Bucket access
# ---------------------------------------------------------------------------


def _read_manifest(
    client: S3Client, *, bucket: str
) -> tuple[MirrorManifest | None, dict[str, _ReleaseRecord], str | None]:
    """The bucket's manifest, its entries' release records, and its ETag.

    Returns None, no records, and None when the bucket has no manifest yet.

    Raises:
        MirrorManifestError: If the manifest or a release record is invalid.
    """
    try:
        response = client.get_object(Bucket=bucket, Key=MANIFEST_KEY)
    except client.exceptions.NoSuchKey:
        logger.info(f"No {MANIFEST_KEY} in {bucket}; starting an empty manifest.")
        return None, {}, None
    body = response["Body"].read()
    manifest = parse_manifest(body)
    # `parse_manifest` has checked that every entry is a JSON object.
    raw_files = json.loads(body)["files"]
    records = {
        url: record
        for url, raw in raw_files.items()
        if (record := _ReleaseRecord.parse(raw, url=url)) is not None
    }
    return manifest, records, response["ETag"]


def _dump_manifest(manifest: MirrorManifest, records: dict[str, _ReleaseRecord]) -> str:
    """`dump_manifest` with each entry's release record added to the entry.

    ``parse_manifest`` ignores the record's fields, so readers of every
    ``oda_reader`` release that reads the mirror accept the result.
    """
    data = json.loads(dump_manifest(manifest))
    for url, entry in data["files"].items():
        if (record := records.get(url)) is not None:
            entry.update(record.dump())
    return json.dumps(data, indent=2, sort_keys=True) + "\n"


def _etag(client: S3Client, *, bucket: str, key: str) -> str | None:
    """The ETag of *key* in *bucket*, or None when the bucket does not hold it."""
    try:
        head = client.head_object(Bucket=bucket, Key=key)
    except client.exceptions.ClientError as e:
        if e.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 404:
            return None
        raise
    return head["ETag"]


def _acquire_lease(client: S3Client, *, bucket: str) -> _Held:
    """Take the refresh lease, or take over an expired or released one.

    Raises:
        RefreshConflictError: If another run holds a live lease, or won a
            race for it. Nothing is written.
    """
    now = _now()
    lease = _Lease(
        owner=uuid.uuid4().hex,
        host=socket.gethostname(),
        started_at=now,
        expires_at=now + LOCK_TTL,
    )
    try:
        return _write_lease(
            client, bucket=bucket, lease=lease, condition={"IfNoneMatch": "*"}
        )
    except client.exceptions.ClientError as e:
        if not _condition_failed(e):
            raise

    try:
        response = client.get_object(Bucket=bucket, Key=LOCK_KEY)
    except client.exceptions.NoSuchKey as e:
        raise RefreshConflictError(
            f"{LOCK_KEY} was deleted while this run tried to take it. "
            "Run the refresher again."
        ) from e
    try:
        current = _Lease.parse(response["Body"].read())
    except (ValueError, KeyError, TypeError) as e:
        raise RefreshConflictError(
            f"{LOCK_KEY} in {bucket} is not a lease this script wrote. "
            "Delete it by hand if no refresh is running."
        ) from e
    if not current.released and current.expires_at > now:
        raise RefreshConflictError(
            f"Another refresh holds {LOCK_KEY}: owner {current.owner} on "
            f"{current.host}, started {current.started_at.isoformat()}, expires "
            f"{current.expires_at.isoformat()}. This run touched nothing."
        )

    state = "released" if current.released else "expired"
    logger.info(f"Taking over the {state} lease of {current.owner} on {current.host}.")
    try:
        return _write_lease(
            client, bucket=bucket, lease=lease, condition={"IfMatch": response["ETag"]}
        )
    except client.exceptions.ClientError as e:
        if not _condition_failed(e):
            raise
        raise RefreshConflictError(
            f"Another run took over {LOCK_KEY} first. This run touched nothing."
        ) from e


def _release_lease(client: S3Client, *, bucket: str, held: _Held) -> None:
    """Mark *held* released, unless another run has taken the lease since.

    The release overwrites the lease with If-Match on this run's ETag rather
    than deleting it, so a stale release can never remove a newer holder's
    lease.
    """
    released = dataclasses.replace(held.lease, expires_at=_now(), released=True)
    try:
        _write_lease(
            client, bucket=bucket, lease=released, condition={"IfMatch": held.etag}
        )
    except client.exceptions.ClientError as e:
        if not _condition_failed(e):
            raise
        logger.warning(
            f"Another run took over {LOCK_KEY} during this run; left it in place."
        )
        return
    logger.info(f"Released {LOCK_KEY}.")


def _write_lease(
    client: S3Client,
    *,
    bucket: str,
    lease: _Lease,
    condition: dict[str, str],
) -> _Held:
    """Write *lease* with *condition*, an `IfMatch` or `IfNoneMatch` argument.

    Returns:
        *lease* with the ETag the write returned.
    """
    response = client.put_object(
        Bucket=bucket,
        Key=LOCK_KEY,
        Body=lease.dump(),
        ContentType="application/json",
        **condition,
    )
    return _Held(lease=lease, etag=response["ETag"])


def _condition_failed(error: Exception) -> bool:
    """Whether *error* is R2's answer to a failed If-Match or If-None-Match."""
    response = getattr(error, "response", {})
    code = response.get("Error", {}).get("Code")
    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in _CONDITION_FAILED_CODES or status in _CONDITION_FAILED_STATUSES


def _client_from_env() -> S3Client:
    """Build an S3 client for R2 from the ``R2_*`` environment variables."""
    import boto3  # noqa: PLC0415 - the `mirror` group only; tests inject a fake
    from botocore.config import Config  # noqa: PLC0415 - as above

    return boto3.client(
        "s3",
        endpoint_url=f"https://{_require_env('R2_ACCOUNT_ID')}.r2.cloudflarestorage.com",
        aws_access_key_id=_require_env("R2_ACCESS_KEY_ID"),
        aws_secret_access_key=_require_env("R2_SECRET_ACCESS_KEY"),
        region_name="auto",
        # R2 rejects some of the default checksum headers newer botocore sends.
        config=Config(
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Set {name} to run the mirror refresher.")
    return value


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    """Run a refresh or a prune and return the process exit code."""
    parser = argparse.ArgumentParser(
        description="Refresh the R2 mirror of OECD bulk files."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Log what would change and write nothing to the bucket.",
    )
    parser.add_argument(
        "--prune",
        action="store_true",
        help=(
            "Delete objects the live manifest does not name and that are older "
            "than seven days, in place of a refresh."
        ),
    )
    parser.add_argument(
        "--dataset",
        action="append",
        choices=sorted(BULK_DATASETS),
        help="Refresh or prune only this dataset. Repeat for more. Default: all.",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    # The refresher reads OECD itself, bypassing its own mirror.
    os.environ[MIRROR_ENV_VAR] = "off"

    run = prune_mirror if args.prune else refresh_mirror
    try:
        result = run(
            _client_from_env(),
            bucket=os.environ.get("R2_BUCKET") or DEFAULT_BUCKET,
            datasets=args.dataset or list(BULK_DATASETS),
            dry_run=args.dry_run,
        )
    except RefreshConflictError as e:
        logger.error(str(e))
        return 1
    if not args.prune and result:
        logger.error(f"Failed datasets: {', '.join(result)}.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
