"""Refresh the R2 mirror of OECD bulk files behind bulk.developmentfinance.org.

For each dataset in ``BULK_DATASETS`` the script first reads OECD's current
release of the dataset from the SDMX API: the dataflow's "actual" content
constraint, identified by its version, ``validFrom`` and observation count.
OECD changes that constraint when it publishes the dataset, about three times
a year. An edge cache in front of the ``dcd-public`` host, which serves CRS and
Multisystem, can answer with a constraint up to 30 days old. The script finds a
new version past it by asking for the versions that could follow. When OECD
reloads a dataset's data under an unchanged version, the script can keep
reading the older ``validFrom`` for up to 30 days, and the mirror keeps its
file until then.

When the manifest records that the mirror's copy was confirmed for that
release, the entry carries OECD's Last-Modified date, and the bucket holds
the entry's object at its recorded size, the dataset is current: the script
stamps the entry's ``checked_at`` and sends no request to OECD's file server.
``oda_reader`` sets a cached copy's date against ``checked_at`` when the
entry lacks Last-Modified, so an entry without it is probed, and an unchanged
token keeps it confirmed, stamps ``checked_at`` and records the date.

Otherwise it resolves OECD's bulk-file URL and probes its version token. The
file server's edge cache can hold a replaced file for days, so the probe and
the download add a ``refresh`` parameter holding the time to the URL, an
address the edge has no copy for. The manifest and the staged metadata name
the URL without it.

A new token, or an object missing from the bucket, means a download: the
script checks that the file is a whole zip or parquet file, uploads it to
``oecd/<dataset>/<sha256><ext>``, and replaces the entry. When the bucket
already holds that object it is copied onto itself in place of the upload, so
its write time is new and a prune keeps it. The script writes the manifest
last. A refresh deletes nothing, so a replaced object stays in the bucket until
a prune removes it.

The date of OECD's file decides whether the entry is confirmed for the release.
OECD can publish a release before its file server has the release's file, and
the file can be dated shortly before the release's ``validFrom``. So a file
with a new token fits the release when its Last-Modified is no earlier than
`FILE_LEAD` before ``validFrom``. A file with the entry's token may be an
earlier release's, published the same day, so it fits only when its
Last-Modified is no earlier than ``validFrom`` itself. A file dated too early
leaves the dataset unconfirmed, and every later run probes again until OECD
serves a file that fits. A downloaded file is published all the same, since it
is the file OECD serves. When either date is missing or unreadable, a file with
a new token is confirmed and an unchanged one is not. An entry confirmed for a
release stays confirmed for it.

OECD may publish a release and never post a file for it. ``--accept-file``,
with at least one ``--dataset``, confirms the file OECD serves for those
datasets whatever its date, with a warning.

The manifest records the release on each entry in two fields that
``oda_reader.download.mirror.parse_manifest`` ignores. ``release`` holds the
latest release the refresher read for the entry: ``version``, ``valid_from``
and ``obs_count`` from the constraint, ``first_seen``, ``confirmed_at``, the
time the mirror confirmed its copy for that release, or null while it has not,
and ``last_answer``, the time OECD's file server was last seen serving the
entry's file while the release was unconfirmed, or null. ``downloaded_release``
holds the release current when the entry's file was downloaded, or null when
the file predates the release record.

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
the download, or anything else went wrong. When OECD's file server refused a
release the entry's record does not name, the record takes that release,
unconfirmed, with ``first_seen`` set, so later runs know how long the release
has waited. The script refreshes the other datasets, writes the
manifest, and exits 1. A run that publishes the manifest with every dataset
current prints one JSON line to standard output whose ``event`` is
``oda_mirror_current``. The Cloud Run alert
``oda-mirror-refresh mirror not confirmed current`` counts these lines.

OECD's file server often refuses one request from Cloud Run and serves the
same request seconds later. A refresh retries a refused probe or download up
to `REFUSAL_RETRIES` more times, about `REFUSAL_RETRY_DELAY` apart, within a
run-wide budget of `REFUSAL_RETRY_BUDGET`. A dataset refused on every attempt
fails, and later runs try again. Once `MANUAL_REFRESH_AFTER` has passed since
the later of the release's ``first_seen`` and ``last_answer``, a refused run
that publishes the manifest prints one JSON line whose ``event`` is
``oda_mirror_manual_refresh_needed`` and whose ``datasets`` names each such
dataset with the release's version, as ``"crs 1.8, dac1 1.9"``. A refused
dataset the mirror holds no file for counts at once. The alert
``oda-mirror-refresh manual refresh needed`` matches the line and posts to
``#data-team-engineering``.

The current manifest is read through the S3 API, so a run works while the
Worker serving the public URL is down.

A manual refresh splits a refresh between two machines, because OECD's file
server challenges Cloud Run on most files. ``mirror/manual-refresh.sh`` runs
``--stage`` on a colleague's machine, which needs no R2 credentials. Stage
reads the live manifest from the Worker and, for each dataset the manifest
does not confirm for OECD's current release, probes OECD's file server from
that machine. A new token means a download, checked as a refresh checks it,
staged with ``gcloud storage cp`` in the staging bucket as
``oecd/<dataset>/<sha256><ext>``. An unchanged token is staged as a
confirmation, ``oecd/<dataset>/confirm-<sha256>.json``, a small JSON body
named by its own hash. Both carry custom metadata: OECD's URL, the token and
its kind, Last-Modified, the release the stage read, and ``staged-at``, the
stage's clock just before it asked OECD's file server. A file or an unchanged
token dated too early for the release is staged all the same, and an ingest
records the release's first sighting without confirming it. The stage logs that
OECD has not served the new file yet and exits `EXIT_WAITING` when it staged
nothing else.

``--ingest-staged`` then runs in the Cloud Run job ``oda-mirror-ingest``, which
alone with the hourly job holds the R2 credentials. Under the lease it lists
each dataset's staged objects, newest first, and applies the first one that
confirms the release and passes every check: its name and metadata, OECD's URL
and current release as the job reads them, and for a file its size, SHA-256 and
zip or parquet format. A file is stored and recorded as a download would be. A
confirmation is applied as an unchanged token, and only when the manifest entry
holds the confirmed token. Both are judged by the Last-Modified the stage
recorded, as in a refresh. One that leaves the entry unconfirmed is applied
too, and then an older file still replaces it, unless that file is also dated
too early. A file, or a confirmation that confirms, sets ``checked_at`` to the
stage time, which is the ``staged-at`` metadata, or the object's creation time
when that is earlier or missing. An object staged before the entry's
``checked_at`` is skipped, since a later run has seen OECD serve the entry's
file or confirmed the entry, and applying the object could roll it back. After
the manifest is published, the ingest deletes the staged objects it applied,
the older ones they superseded, the ones it skipped, and the ones it rejected.
A dataset with nothing staged is current when the manifest confirms it, as in a
refresh. The job cannot check staged bytes against OECD, so the trust in them
rests on who may write the staging bucket and on these checks.

Usage:
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror --dry-run
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror \\
        --dataset dac1 --dataset dac2a
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror \\
        --dataset dac1 --accept-file [--dry-run]
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror \\
        --prune [--dry-run]
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror --stage
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror \\
        --ingest-staged
    uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror --status

Environment:
    R2_ACCOUNT_ID: Cloudflare account id. The S3 endpoint is
        ``https://<R2_ACCOUNT_ID>.r2.cloudflarestorage.com``.
    R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY: An R2 API token with Object Read
        & Write on the bucket.
    R2_BUCKET: The bucket name, ``developmentfinance-bulk`` when unset.
    ODA_MIRROR_STAGING_BUCKET: The staging bucket of a manual refresh,
        ``prod-fin-observatory-oda-mirror-staging`` when unset.

``--stage`` and ``--status`` read no ``R2_*`` variable.
"""

import argparse
import dataclasses
import hashlib
import json
import logging
import os
import random
import re
import socket
import subprocess
import sys
import tempfile
import time
import typing
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import requests

from oda_reader._cache.manager import http_date
from oda_reader.download.download_tools import (
    BULK_DATASETS,
    _extract_dataflow_id_from_flow_url,
    _probe_bulk_file,
    _refused,
    _resolve_bulk_file,
    _stream_to_file,
)
from oda_reader.download.mirror import (
    DEFAULT_MIRROR_BASE_URL,
    MANIFEST_KEY,
    MIRROR_ENV_VAR,
    OBJECT_PREFIX,
    MirrorFile,
    MirrorManifest,
    MirrorManifestError,
    TokenKind,
    _get_manifest_bytes,
    dump_manifest,
    file_sha256,
    manifest_url,
    parse_manifest,
)
from oda_reader.download.version_discovery import find_newest_constraint
from oda_reader.exceptions import (
    BulkDownloadChallengeError,
    BulkDownloadHTTPError,
    BulkPayloadCorruptError,
    validate_payload_or_raise,
)

logger = logging.getLogger("refresh_oecd_mirror")

ATTRIBUTION = (
    "Source: OECD, Development Assistance Committee statistics, "
    "https://www.oecd.org/en/data/. Copied unchanged by ONE Campaign; "
    "OECD does not endorse this copy."
)
DEFAULT_BUCKET = "developmentfinance-bulk"
LOCK_KEY = "locks/oecd-refresh.json"
# Longer than the Cloud Run job's one-hour task timeout, so a live run keeps its
# lease, and short enough that a manual refresh started two hours after a run
# the timeout killed finds the lease expired.
LOCK_TTL = timedelta(minutes=90)
# An object written this recently may belong to a run still in progress, or
# be named by a manifest a reader fetched before the current one.
PRUNE_MIN_AGE = timedelta(days=7)
# The `event` of the JSON line a run prints when it publishes the manifest with
# every dataset current. The log-based metric in mirror/cloudrun/deploy.sh
# matches on it.
CURRENT_EVENT = "oda_mirror_current"
# The `event` of the JSON line a refresh prints when OECD's file server refused
# it a release the mirror has not confirmed. The alert policy in
# mirror/cloudrun/policy-manual-refresh-needed.json matches on it.
MANUAL_REFRESH_EVENT = "oda_mirror_manual_refresh_needed"
# How long the refresher retries on its own, without an answer from OECD's file
# server, before the line above asks for a manual refresh. It counts from the
# later of the release's first reading and the last time the file server was
# seen serving the entry's file. With hourly runs, a refused run about an hour
# after that time prints the line; 50 minutes leaves room for runs that start
# a few minutes early.
MANUAL_REFRESH_AFTER = timedelta(minutes=50)
# Cloudflare in front of OECD's file server often challenges one request from
# Cloud Run and serves the same request a few seconds later. A refresh retries
# a refused version request, or a download refused with a challenge or a 403,
# up to REFUSAL_RETRIES more times, REFUSAL_RETRY_DELAY apart plus up to
# REFUSAL_RETRY_JITTER. The refused attempts and the waits between them share
# REFUSAL_RETRY_BUDGET across the run; after that a refusal fails its dataset
# at once. A download refused with a 429 is not retried, since
# `_stream_to_file` has already waited out the Retry-After it allows.
REFUSAL_RETRIES = 4
REFUSAL_RETRY_DELAY = timedelta(seconds=20)
REFUSAL_RETRY_JITTER = timedelta(seconds=3)
REFUSAL_RETRY_BUDGET = timedelta(minutes=10)
# How long before a release's `validFrom` OECD may have dated a new file for
# it. The CRS file of October 2026 was dated 21 minutes before it. A file the
# mirror already holds gets no lead (`_fits_release`).
FILE_LEAD = timedelta(days=1)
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

# The GCS bucket a manual refresh stages files in, and the variable that
# overrides it. mirror/cloudrun/deploy.sh creates the bucket and sets the
# variable on the job.
DEFAULT_STAGING_BUCKET = "prod-fin-observatory-oda-mirror-staging"
STAGING_BUCKET_ENV_VAR = "ODA_MIRROR_STAGING_BUCKET"
# The exit codes of --stage besides 0 (every dataset that needed it staged) and
# 1 (nothing staged, something failed). mirror/manual-refresh.sh branches on
# them. EXIT_WAITING: nothing failed, and everything staged is dated too early
# for its release, whose new file OECD's file server may not serve yet.
EXIT_NOTHING_TO_STAGE = 3
EXIT_PARTLY_STAGED = 4
EXIT_WAITING = 5
_STAGED_FILE_RE = re.compile(r"(?P<sha256>[0-9a-f]{64})(?P<extension>\.[a-z0-9]+)")
_STAGED_CONFIRMATION_RE = re.compile(r"confirm-(?P<sha256>[0-9a-f]{64})\.json")
# A confirmation body is a few hundred bytes of JSON.
_CONFIRMATION_MAX_BYTES = 64 * 1024
# Candidate delimiters for gcloud's `^DELIM^` list syntax, since Last-Modified
# values hold commas (`gcloud topic escaping`).
_METADATA_DELIMITERS = ("|", "~", "#", "!")

# A boto3 S3 client. boto3 ships no type information, so the alias only
# documents intent.
type S3Client = typing.Any


class RefreshError(Exception):
    """OECD's response or the stored object cannot back a manifest entry."""


class FileServerRefusedError(RefreshError):
    """OECD's file server refused a release the mirror has not confirmed.

    A refresh retries on later runs, and asks for a manual refresh once it
    has waited `MANUAL_REFRESH_AFTER` or more.

    Attributes:
        dataset: The `BULK_DATASETS` name.
        release: OECD's release the mirror lacks.
        waited: The time since the later of the first reading of *release* and the last
            time OECD's file server was seen serving the entry's file while *release*
            was unconfirmed, or None when the mirror holds no file for the dataset and
            so keeps no record of it.
    """

    def __init__(
        self,
        *,
        dataset: str,
        release: "_Release",
        request: str,
        url: str,
        waited: timedelta | None,
    ) -> None:
        super().__init__(
            f"OECD published {dataset} release {release}, which the mirror has "
            f"not confirmed, and OECD's file server refused the {request} for "
            f"{url} (a Cloudflare challenge, a 403 or a 429). Refresh the mirror "
            "from another machine with mirror/manual-refresh.sh."
        )
        self.dataset = dataset
        self.release = release
        self.waited = waited


class StagedObjectRejectedError(Exception):
    """A staged object fails a check, so an ingest deletes it unused."""


class StagedObjectSupersededError(Exception):
    """OECD was seen serving the manifest entry's file after the object was staged.

    An ingest deletes the object unused, and the dataset does not fail.
    """


class RefreshConflictError(Exception):
    """Another run holds the lease or changed the manifest during this run."""


def _sleep(seconds: float) -> None:
    """Wait *seconds*. Tests replace it."""
    time.sleep(seconds)


def _clock() -> float:
    """Seconds on a monotonic clock. Tests replace it."""
    return time.monotonic()


@dataclasses.dataclass(slots=True)
class _RefusalRetries:
    """What is left of one run's `REFUSAL_RETRY_BUDGET`, in seconds."""

    remaining: float

    def wait(self, dataset: str, request: str, attempt: int, *, elapsed: float) -> bool:
        """Charge a refused attempt, then wait before retry *attempt*, if allowed.

        Args:
            dataset: The `BULK_DATASETS` name, for the log.
            request: What was refused, for the log.
            attempt: The number of the retry to wait for, from 1.
            elapsed: How long the refused attempt took, in seconds. It is
                charged to the budget whether or not a retry follows.

        Returns:
            True after waiting, False when *attempt* is past
            `REFUSAL_RETRIES` or the wait would overrun the budget.
        """
        self.remaining -= elapsed
        delay = REFUSAL_RETRY_DELAY.total_seconds() + random.uniform(
            0, REFUSAL_RETRY_JITTER.total_seconds()
        )
        if attempt > REFUSAL_RETRIES or delay > self.remaining:
            return False
        self.remaining -= delay
        logger.info(
            f"{dataset}: OECD's file server refused the {request}; retry "
            f"{attempt} of {REFUSAL_RETRIES} in {delay:.0f} s."
        )
        _sleep(delay)
        return True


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
            file whose date fits the release or by ``--accept-file``, or
            None while it has not.
        downloaded: The release current when the entry's file was downloaded,
            or None when the download predates the record.
        last_answer: When OECD's file server was last seen serving the
            entry's file while *release* was unconfirmed, or None when it
            has not been, or *release* is confirmed.
    """

    release: _Release
    first_seen: datetime
    confirmed_at: datetime | None
    downloaded: _Release | None
    last_answer: datetime | None = None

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
                "last_answer": (
                    None
                    if self.last_answer is None
                    else _format_timestamp(self.last_answer)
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
            last_answer = release.get("last_answer")
            downloaded = raw.get("downloaded_release")
            return cls(
                release=_Release.parse(release),
                first_seen=_parse_timestamp(release["first_seen"]),
                confirmed_at=(
                    None if confirmed_at is None else _parse_timestamp(confirmed_at)
                ),
                downloaded=None if downloaded is None else _Release.parse(downloaded),
                last_answer=(
                    None if last_answer is None else _parse_timestamp(last_answer)
                ),
            )
        except (KeyError, TypeError, ValueError) as e:
            raise MirrorManifestError(
                f"Manifest entry {url!r} has an invalid release record: {e!r}"
            ) from e


@dataclasses.dataclass(frozen=True, slots=True)
class _StagedFile:
    """What a stage read from OECD for one staged object.

    Attributes:
        url: OECD's URL of the file.
        token: OECD's version token of the staged file, or, for a
            confirmation, of the file the manifest entry holds.
        token_kind: Whether *token* is an ETag or a Last-Modified value.
        last_modified: OECD's Last-Modified header, or None when it sent none.
        release: OECD's release of the dataset when the stage ran.
        probe_token: The token OECD's version request returned. A file's
            ``label_release`` holds only when it equals *token*. None for a
            confirmation.
        sha256: The file's SHA-256, or None for a confirmation.
        size: The file's size in bytes, or None for a confirmation.
        staged_at: The stage's clock just before it asked OECD's file server
            for the token, or None for an object staged before stages
            recorded it.
    """

    url: str
    token: str
    token_kind: TokenKind
    last_modified: str | None
    release: _Release
    probe_token: str | None = None
    sha256: str | None = None
    size: int | None = None
    staged_at: datetime | None = None

    def dump(self) -> dict[str, str]:
        """The object's custom metadata, without the fields that are None."""
        fields = {
            "oecd-url": self.url,
            "token": self.token,
            "token-kind": self.token_kind,
            "last-modified": self.last_modified,
            "release-version": self.release.version,
            "release-valid-from": self.release.valid_from,
            "release-obs-count": (
                None if self.release.obs_count is None else str(self.release.obs_count)
            ),
            "probe-token": self.probe_token,
            "sha256": self.sha256,
            "size": None if self.size is None else str(self.size),
            "staged-at": (
                None if self.staged_at is None else _format_timestamp(self.staged_at)
            ),
        }
        return {key: value for key, value in fields.items() if value is not None}

    @classmethod
    def parse(cls, raw: typing.Mapping[str, object]) -> typing.Self:
        """Read metadata `dump` wrote.

        Raises:
            ValueError: If a required field is missing or a field is invalid.
        """

        def optional(key: str) -> str | None:
            value = raw.get(key)
            if value is not None and (not isinstance(value, str) or not value):
                raise ValueError(f"metadata field {key!r} is {value!r}")
            return value

        def required(key: str) -> str:
            value = optional(key)
            if value is None:
                raise ValueError(f"metadata field {key!r} is missing")
            return value

        token_kind: TokenKind
        match required("token-kind"):
            case "etag":
                token_kind = "etag"
            case "last_modified":
                token_kind = "last_modified"
            case other:
                raise ValueError(f"metadata field 'token-kind' is {other!r}")
        obs_count, size = optional("release-obs-count"), optional("size")
        staged_at = optional("staged-at")
        return cls(
            url=required("oecd-url"),
            token=required("token"),
            token_kind=token_kind,
            last_modified=optional("last-modified"),
            release=_Release(
                version=required("release-version"),
                valid_from=required("release-valid-from"),
                obs_count=None if obs_count is None else int(obs_count),
            ),
            probe_token=optional("probe-token"),
            sha256=optional("sha256"),
            size=None if size is None else int(size),
            staged_at=None if staged_at is None else _parse_timestamp(staged_at),
        )


@dataclasses.dataclass(frozen=True, slots=True)
class _StagedObject:
    """One object in the staging bucket, as a listing describes it."""

    name: str
    size: int
    metadata: dict[str, str]
    created: datetime
    generation: int


class _Staging(typing.Protocol):
    """The staging bucket, as an ingest reads it."""

    name: str

    def list(self, prefix: str) -> list[_StagedObject]:
        """Every object whose name starts with *prefix*."""
        ...

    def download(self, obj: _StagedObject, path: Path) -> None:
        """Write *obj*'s bytes to *path*, failing if the object changed since listed."""
        ...

    def delete(self, obj: _StagedObject) -> None:
        """Delete *obj*, unless the object changed since listed."""
        ...


class _GcsStaging:
    """The staging bucket through the Cloud Storage client and the job's account."""

    def __init__(self, name: str) -> None:
        from google.cloud import storage  # noqa: PLC0415 - the `mirror` group only

        self.name = name
        self._bucket = storage.Client().bucket(name)

    def list(self, prefix: str) -> list[_StagedObject]:
        return [
            _StagedObject(
                name=blob.name,
                size=blob.size,
                metadata=dict(blob.metadata or {}),
                created=blob.time_created,
                generation=blob.generation,
            )
            for blob in self._bucket.list_blobs(prefix=prefix)
        ]

    def download(self, obj: _StagedObject, path: Path) -> None:
        self._bucket.blob(obj.name).download_to_filename(
            str(path), if_generation_match=obj.generation
        )

    def delete(self, obj: _StagedObject) -> None:
        self._bucket.blob(obj.name).delete(if_generation_match=obj.generation)


@dataclasses.dataclass(frozen=True, slots=True)
class _IngestOutcome:
    """What an ingest did with one dataset's staged objects.

    Attributes:
        release: OECD's current release when the dataset is current after
            the ingest, else None.
        delete: Staged objects to delete once the manifest is published.
        rejected: Names of the staged objects that failed a check.
    """

    release: _Release | None
    delete: list[_StagedObject] = dataclasses.field(default_factory=list)
    rejected: list[str] = dataclasses.field(default_factory=list)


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
    accept_file: bool = False,
) -> list[str]:
    """Refresh *datasets* in the mirror and return the names that failed.

    Args:
        client: A boto3 S3 client pointed at R2.
        bucket: The bucket holding the mirror.
        datasets: `BULK_DATASETS` names to refresh, in order.
        dry_run: If True, log what would change and write nothing.
        accept_file: If True, confirm the file OECD serves for each of
            *datasets* whatever its date.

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
        return _refresh(
            client, bucket=bucket, datasets=datasets, held=None, accept_file=accept_file
        )

    held = _acquire_lease(client, bucket=bucket)
    try:
        return _refresh(
            client, bucket=bucket, datasets=datasets, held=held, accept_file=accept_file
        )
    finally:
        _release_lease(client, bucket=bucket, held=held)


def _refresh(
    client: S3Client,
    *,
    bucket: str,
    datasets: typing.Sequence[str],
    held: _Held | None,
    accept_file: bool,
) -> list[str]:
    """`refresh_mirror` under *held*, or a dry run when *held* is None."""
    dry_run = held is None
    current, records, manifest_etag = _read_manifest(client, bucket=bucket)
    files = dict(current.files) if current is not None else {}
    failed: list[str] = []
    confirmed: dict[str, _Release] = {}
    refused: dict[str, _Release] = {}
    retries = _RefusalRetries(remaining=REFUSAL_RETRY_BUDGET.total_seconds())
    releases: dict[str, _Release] = {}

    for dataset in datasets:
        try:
            release = _refresh_dataset(
                client,
                bucket=bucket,
                dataset=dataset,
                files=files,
                records=records,
                dry_run=dry_run,
                accept_file=accept_file,
                retries=retries,
                releases=releases,
            )
        except Exception as e:
            # One dataset's failure does not stop the others. The run still
            # exits non-zero.
            logger.exception(f"{dataset}: refresh failed; its entry is unchanged.")
            failed.append(dataset)
            if isinstance(e, FileServerRefusedError):
                if e.waited is None or e.waited >= MANUAL_REFRESH_AFTER:
                    refused[dataset] = e.release
                else:
                    logger.warning(
                        f"{dataset}: {e.waited.total_seconds() / 60:.0f} minutes "
                        "without an answer from OECD's file server for release "
                        f"{e.release.version}; it will retry on the next run "
                        "before asking for a manual refresh."
                    )
            continue
        if release is not None:
            confirmed[dataset] = release

    if held is None:
        logger.info("Dry run: wrote nothing.")
        return failed

    manifest = _publish(
        client,
        bucket=bucket,
        files=files,
        records=records,
        manifest_etag=manifest_etag,
        held=held,
    )
    if not failed:
        _report_current(manifest, datasets=datasets, releases=confirmed)
    if refused:
        _log_manual_refresh_needed(refused)
    return failed


def _publish(
    client: S3Client,
    *,
    bucket: str,
    files: dict[str, MirrorFile],
    records: dict[str, _ReleaseRecord],
    manifest_etag: str | None,
    held: _Held,
) -> MirrorManifest:
    """Write the manifest of *files* and *records* over the one the run read.

    Raises:
        RefreshConflictError: If another run took the lease over, or the
            manifest no longer has *manifest_etag*. Nothing is written.
    """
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
    return manifest


def _report_current(
    manifest: MirrorManifest,
    *,
    datasets: typing.Sequence[str],
    releases: dict[str, _Release],
) -> None:
    """Log the datasets still waiting, or print the current line when none is."""
    waiting = [dataset for dataset in datasets if dataset not in releases]
    if waiting:
        logger.info(
            f"Not current yet, waiting for OECD's new files: {', '.join(waiting)}."
        )
    else:
        _log_current(manifest, releases=releases)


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


def _log_manual_refresh_needed(refused: dict[str, _Release]) -> None:
    """Print the JSON line that asks for a manual refresh of *refused*.

    Cloud Run parses it into ``jsonPayload``. The "manual refresh needed"
    alert matches its ``event`` and puts ``datasets``, for example ``"crs
    1.8, dac1 1.9"``, in the alert it posts.
    """
    datasets = ", ".join(f"{d} {r.version}" for d, r in refused.items())
    line = {
        "severity": "ERROR",
        "message": (
            f"OECD published releases the job cannot download: {datasets}. "
            "Refresh them with mirror/manual-refresh.sh."
        ),
        "event": MANUAL_REFRESH_EVENT,
        "datasets": datasets,
        "releases": {dataset: r.dump() for dataset, r in refused.items()},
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
    accept_file: bool,
    retries: _RefusalRetries,
    releases: dict[str, _Release],
) -> _Release | None:
    """Bring *dataset*'s entry in *files* and *records* up to date with OECD, in place.

    A refused version request or download is retried while *retries* allows.
    The file's date decides whether the entry is confirmed (`_confirm_file`),
    unless *accept_file* is True.

    Returns:
        OECD's current release of *dataset* when the mirror's copy is
        confirmed for it, or None while the mirror waits for OECD's file
        server to serve the release's file, whether or not this run stored
        another one, and on a dry run that would download.

    Raises:
        FileServerRefusedError: If OECD's file server refuses the version
            request or the download on every attempt.
        RefreshError: If the SDMX API does not return the dataset's release,
            OECD's file server answers without a version token, or the bucket
            does not hold the entry's object at the downloaded size.
        BulkPayloadCorruptError: If the download is not a whole zip or
            parquet file.
    """
    flow_url, label = BULK_DATASETS[dataset]
    release = _read_release(flow_url, releases=releases)
    url, label_release = _resolve_bulk_file(
        flow_url, label, release.version, bypass_annotation_cache=True
    )
    now = _now()
    if _stamp_if_confirmed(
        client,
        bucket=bucket,
        dataset=dataset,
        url=url,
        release=release,
        files=files,
        records=records,
        now=now,
    ):
        return release
    current = files.get(url)
    record = records.get(url) if current is not None else None

    first_seen = _first_seen(release, record=record, entry=current, now=now)
    waiting_since = _last_answer(release, record=record, at=first_seen)

    def refused(request: str) -> FileServerRefusedError:
        _record_refused_release(
            url, entry=current, records=records, release=release, first_seen=first_seen
        )
        return FileServerRefusedError(
            dataset=dataset,
            release=release,
            request=request,
            url=url,
            waited=None if current is None else now - waiting_since,
        )

    # A probe is one request, which `_probe_bulk_file` does not retry, so
    # any refusal is retried here.
    address = _address_past_edge(url, at=now)
    started = _clock()
    probe = _probe_bulk_file(address)
    attempt = 1
    while probe.refused and retries.wait(
        dataset, "version request", attempt, elapsed=_clock() - started
    ):
        attempt += 1
        started = _clock()
        probe = _probe_bulk_file(address)
    probed = probe.token
    if probe.refused:
        raise refused("version request")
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
                accept_file=accept_file,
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
        attempt = 1
        while True:
            started = _clock()
            try:
                delivery = _stream_to_file(address, _DOWNLOAD_HEADERS, path)
                break
            except BulkDownloadHTTPError as e:
                if not _refused(e):
                    raise
                # A 429 has had its Retry-After retries in `_stream_to_file`.
                challenged = (
                    isinstance(e, BulkDownloadChallengeError) or e.status_code == 403
                )
                if not challenged or not retries.wait(
                    dataset, "download", attempt, elapsed=_clock() - started
                ):
                    raise refused("download") from e
                attempt += 1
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
        _store_object(client, bucket=bucket, dataset=dataset, path=path, key=key)

    return _replace_entry(
        dataset,
        url=url,
        files=files,
        records=records,
        entry=MirrorFile(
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
        ),
        release=release,
        first_seen=first_seen,
        now=now,
        accept_file=accept_file,
    )


def _record_refused_release(
    url: str,
    *,
    entry: MirrorFile | None,
    records: dict[str, _ReleaseRecord],
    release: _Release,
    first_seen: datetime,
) -> None:
    """Record *release*, unconfirmed, for *url*'s entry before a refusal fails it.

    Without this the record keeps naming the previous release, so every run
    would count the release as first seen at that run, and
    `MANUAL_REFRESH_AFTER` would never pass. A record that already names
    *release* is kept whole, ``first_seen`` and ``last_answer`` included. The
    entry itself is unchanged.
    """
    previous = records.get(url)
    if entry is None or (previous is not None and previous.release == release):
        return
    records[url] = _ReleaseRecord(
        release=release,
        first_seen=first_seen,
        confirmed_at=None,
        downloaded=previous.downloaded if previous is not None else None,
    )


def _stamp_if_confirmed(
    client: S3Client,
    *,
    bucket: str,
    dataset: str,
    url: str,
    release: _Release,
    files: dict[str, MirrorFile],
    records: dict[str, _ReleaseRecord],
    now: datetime,
) -> bool:
    """Stamp *url*'s ``checked_at`` if its entry is current without a probe.

    The entry must pass `_current_without_probe` and name an object the
    bucket holds at the recorded size.

    Returns:
        Whether the entry is current and was stamped.
    """
    entry = files.get(url)
    record = records.get(url) if entry is not None else None
    if entry is None or not _current_without_probe(entry, record, release):
        return False
    stored = _stored_size(client, bucket=bucket, key=entry.object)
    if stored != entry.size:
        logger.warning(
            f"{dataset}: confirmed for OECD's release {release}, but {bucket} "
            f"holds {entry.object} at {stored} bytes, not {entry.size}."
        )
        return False
    files[url] = dataclasses.replace(entry, checked_at=now)
    logger.info(
        f"{dataset}: confirmed for OECD's release {release}; stamped "
        "checked_at without asking OECD's file server."
    )
    return True


def _current_without_probe(
    entry: MirrorFile, record: _ReleaseRecord | None, release: _Release
) -> bool:
    """Whether the manifest shows *entry* current for *release* without a probe.

    Its record must confirm *release*, and the entry must carry OECD's
    Last-Modified date. ``oda_reader``'s ``mirror_may_replace`` sets a cached
    copy's date against that date when both are known, and against
    ``checked_at`` when the entry lacks it. So ``checked_at`` moves on the
    content constraint's word alone only for an entry with the date. An
    entry without it is probed, which records the date OECD sends.
    """
    return (
        record is not None
        and record.confirms(release)
        and entry.last_modified is not None
    )


def _store_object(
    client: S3Client, *, bucket: str, dataset: str, path: Path, key: str
) -> None:
    """Put the checked file at *path* in *bucket* as *key*.

    The key names the bytes, so an object already stored at the file's size
    holds them and is renewed in place of an upload.

    Raises:
        RefreshError: If the bucket does not hold the upload at its size.
    """
    size = path.stat().st_size
    if _stored_size(client, bucket=bucket, key=key) == size:
        _renew_object(client, bucket=bucket, key=key)
        logger.info(f"{dataset}: {bucket} already holds {key}; renewed it.")
        return
    extension = Path(key).suffix
    client.upload_file(
        str(path),
        bucket,
        key,
        ExtraArgs={
            "ContentType": _CONTENT_TYPES.get(extension, "application/octet-stream"),
            "CacheControl": _OBJECT_CACHE_CONTROL,
        },
    )
    logger.info(f"{dataset}: uploaded {key} ({size} bytes).")
    _confirm_object(client, bucket=bucket, key=key, size=size)


def _replace_entry(
    dataset: str,
    *,
    url: str,
    files: dict[str, MirrorFile],
    records: dict[str, _ReleaseRecord],
    entry: MirrorFile,
    release: _Release,
    first_seen: datetime,
    now: datetime,
    accept_file: bool = False,
) -> _Release | None:
    """Make *entry*, a file just stored, the dataset's only entry, under *url*.

    The entry is confirmed for *release* at *now* if its date allows it
    (`_confirm_file`), or if it has the token of an entry already confirmed
    for *release*. An unconfirmed entry gets no ``label_release``, since
    OECD's annotation may name the release's file and not this one.

    Returns:
        *release* when the entry is confirmed for it, else None.
    """
    previous, record = files.get(url), records.get(url)
    new_token = previous is None or previous.token != entry.token
    confirmed = (
        not new_token and record is not None and record.confirms(release)
    ) or _confirm_file(
        dataset,
        token=entry.token,
        last_modified=entry.last_modified,
        release=release,
        new_token=new_token,
        accept_file=accept_file,
    )
    # Entries for this dataset at another URL are left over from a URL OECD
    # retired. The new entry replaces them.
    dataset_prefix = f"{OBJECT_PREFIX}{dataset}/"
    for old_url in [u for u, e in files.items() if e.object.startswith(dataset_prefix)]:
        del files[old_url]
        records.pop(old_url, None)
    files[url] = entry if confirmed else dataclasses.replace(entry, label_release=None)
    records[url] = _ReleaseRecord(
        release=release,
        first_seen=first_seen,
        confirmed_at=now if confirmed else None,
        downloaded=release,
        last_answer=(
            None
            if confirmed
            else _last_answer(release, record=record, at=entry.checked_at)
        ),
    )
    state = "confirmed" if confirmed else "not confirmed"
    logger.info(
        f"{dataset}: mirror now holds {entry.token} for {url}, {state} for "
        f"OECD's release {release}."
    )
    return release if confirmed else None


def _fits_release(
    last_modified: str | None, release: _Release, *, new_token: bool
) -> bool:
    """Whether a file dated *last_modified* is taken as *release*'s.

    A file with a *new_token*, one the manifest entry does not hold, fits when
    its date is no earlier than `FILE_LEAD` before the release's
    ``validFrom``. A file the mirror already holds may be an earlier
    release's, published the same day, so it fits only when its date is no
    earlier than ``validFrom`` itself. When either date is missing or
    unreadable, only a file with a *new_token* fits.
    """
    modified = http_date(last_modified)
    try:
        published = _parse_timestamp(release.valid_from)
    except ValueError:
        return new_token
    if modified is None:
        return new_token
    return modified >= (published - FILE_LEAD if new_token else published)


def _confirm_file(
    dataset: str,
    *,
    token: str,
    last_modified: str | None,
    release: _Release,
    new_token: bool,
    accept_file: bool,
) -> bool:
    """Whether the file OECD serves confirms the mirror for *release*, logging why not.

    The file's date and whether it has a *new_token* decide (`_fits_release`).
    *accept_file* confirms any file, with a warning when they do not.
    """
    if _fits_release(last_modified, release, new_token=new_token):
        return True
    served = (
        f"{dataset}: OECD published release {release}, and its file server "
        f"{'now' if new_token else 'still'} serves {token}, last modified "
        f"{last_modified or 'at an unknown time'}"
    )
    if accept_file:
        logger.warning(
            f"{served}. Confirming it for the release, as --accept-file asks."
        )
        return True
    logger.info(
        f"{served}, which does not date it for the release. Not current; the "
        "refresher asks again on each run."
    )
    return False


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
    accept_file: bool = False,
) -> _Release | None:
    """Record that OECD's file server still serves *entry*'s file for *release*.

    *now* is when OECD's file server was seen serving it. An entry already
    confirmed for *release* stays confirmed, with ``checked_at`` at *now*.
    Otherwise the file's date decides (`_confirm_file`): *last_modified*, the
    one OECD sent, else the entry's. An entry it does not confirm keeps its
    ``checked_at``, and its record's ``last_answer`` takes *now*.

    Returns:
        *release* when the entry is confirmed for it, else None.
    """
    previous = records.get(url)
    downloaded = previous.downloaded if previous is not None else None
    if previous is not None and previous.confirms(release):
        files[url] = dataclasses.replace(
            entry,
            checked_at=now,
            last_modified=_backfilled_last_modified(dataset, entry, last_modified),
        )
        logger.info(
            f"{dataset}: confirmed for OECD's release {release}, and OECD's file "
            f"server still serves {entry.token}; stamped checked_at."
        )
        return release
    if not _confirm_file(
        dataset,
        token=entry.token,
        last_modified=last_modified or entry.last_modified,
        release=release,
        new_token=False,
        accept_file=accept_file,
    ):
        records[url] = _ReleaseRecord(
            release=release,
            first_seen=first_seen,
            confirmed_at=None,
            downloaded=downloaded,
            last_answer=_last_answer(release, record=previous, at=now),
        )
        return None

    files[url] = dataclasses.replace(
        entry,
        label_release=label_release,
        checked_at=now,
        last_modified=_backfilled_last_modified(dataset, entry, last_modified),
    )
    records[url] = _ReleaseRecord(
        release=release, first_seen=first_seen, confirmed_at=now, downloaded=downloaded
    )
    logger.info(
        f"{dataset}: OECD's file server still serves {entry.token}; confirmed it "
        f"for OECD's release {release}."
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
    an entry the release counts as seen from its ``validFrom``.
    """
    if record is not None and record.release == release:
        return record.first_seen
    if entry is not None and record is None:
        try:
            return min(now, _parse_timestamp(release.valid_from))
        except ValueError:
            return now
    return now


def _last_answer(
    release: _Release, *, record: _ReleaseRecord | None, at: datetime
) -> datetime:
    """The later of *at* and the ``last_answer`` *record* holds for *release*."""
    if record is None or record.release != release or record.last_answer is None:
        return at
    return max(at, record.last_answer)


def _address_past_edge(url: str, *, at: datetime) -> str:
    """*url* with the time *at* in a ``refresh`` parameter.

    The edge cache of OECD's file server keeps one copy per address and can
    serve an old one for days. It has no copy for a new address, so OECD's own
    server answers. The probe and the download of a dataset share one address,
    so both see the same file.
    """
    parts = urlsplit(url)
    refresh = f"refresh={int(at.timestamp())}"
    query = f"{parts.query}&{refresh}" if parts.query else refresh
    return urlunsplit(parts._replace(query=query))


def _read_release(flow_url: str, *, releases: dict[str, _Release]) -> _Release:
    """OECD's current release of the dataflow at *flow_url*.

    Reads the dataflow's newest actual content constraint with
    `find_newest_constraint`, past the HTTP cache. *releases* holds the
    releases this run has read, by dataflow id, so datasets that share a
    dataflow share one read. A failed read is not kept.

    Raises:
        RefreshError: If OECD's answers do not settle which constraint is the
            newest, or it lacks a version or ``validFrom``.
    """
    dataflow_id = _extract_dataflow_id_from_flow_url(flow_url)
    if dataflow_id is None:
        raise RefreshError(f"{flow_url} names no dataflow.")
    if dataflow_id in releases:
        return releases[dataflow_id]
    lookup = find_newest_constraint(dataflow_id, force_refresh=True)
    if not lookup.confirmed or lookup.constraint is None:
        raise RefreshError(
            f"Could not read OECD's current release of {dataflow_id}: {lookup.problem}"
        )
    version = lookup.constraint.get("version")
    valid_from = lookup.constraint.get("validFrom")
    if not isinstance(version, str) or not isinstance(valid_from, str):
        raise RefreshError(
            f"The actual content constraint of {dataflow_id} has version "
            f"{version!r} and validFrom {valid_from!r}; expected two strings."
        )
    release = _Release(
        version=version,
        valid_from=valid_from,
        obs_count=_obs_count(lookup.constraint.get("annotations")),
    )
    releases[dataflow_id] = release
    return release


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
# Manual refresh: stage on a machine OECD serves, ingest in the job
# ---------------------------------------------------------------------------


class StageResult(typing.NamedTuple):
    """The datasets a stage staged, found waiting, and failed, in run order.

    A dataset the manifest confirms is in none of them.
    """

    staged: list[str]
    waiting: list[str]
    failed: list[str]


def stage_mirror(*, datasets: typing.Sequence[str], staging_bucket: str) -> StageResult:
    """Stage OECD's files for each of *datasets* the mirror lacks.

    Runs on a machine OECD's file server serves, with the user's gcloud login
    and no R2 credentials. A dataset the live manifest confirms for OECD's
    current release is skipped without a request to the file server. For any
    other, a new version token stages the checked download as
    ``oecd/<dataset>/<sha256><ext>``, and the token the manifest already
    holds stages a confirmation as ``oecd/<dataset>/confirm-<sha256>.json``.
    A file or a token dated too early for the release (`_fits_release`) is
    staged too, and the dataset is waiting: OECD's file server may not serve
    the release's file yet, so an ingest records the release and its first
    sighting without confirming it. An object already staged under the same
    name is left as it is.

    Args:
        datasets: `BULK_DATASETS` names to stage, in order.
        staging_bucket: The GCS bucket to stage in.

    Returns:
        The datasets staged, waiting, and failed.

    Raises:
        MirrorManifestError: If the live manifest is invalid.
        OSError: If the Worker does not answer with the manifest.
        requests.RequestException: If the manifest request fails.
    """
    files, records = _read_public_manifest()
    result = StageResult(staged=[], waiting=[], failed=[])
    releases: dict[str, _Release] = {}
    for dataset in datasets:
        try:
            outcome = _stage_dataset(
                dataset,
                files=files,
                records=records,
                staging_bucket=staging_bucket,
                releases=releases,
            )
        except Exception:
            logger.exception(f"{dataset}: staging failed.")
            result.failed.append(dataset)
            continue
        if outcome == "staged":
            result.staged.append(dataset)
        elif outcome == "waiting":
            result.waiting.append(dataset)
    return result


def _read_public_manifest() -> tuple[dict[str, MirrorFile], dict[str, _ReleaseRecord]]:
    """The live manifest's entries and release records, read through the Worker."""
    manifest, records = _parse_manifest_with_records(
        _get_manifest_bytes(manifest_url(base=DEFAULT_MIRROR_BASE_URL))
    )
    return dict(manifest.files), records


def _stage_dataset(
    dataset: str,
    *,
    files: dict[str, MirrorFile],
    records: dict[str, _ReleaseRecord],
    staging_bucket: str,
    releases: dict[str, _Release],
) -> typing.Literal["staged", "current", "waiting"]:
    """Stage *dataset*'s file, or a confirmation of the mirror's copy.

    Returns:
        "current" when the manifest confirms the dataset for OECD's current
        release and nothing is staged. "waiting" when what is staged is dated
        too early for the release, so an ingest will not confirm it.
        "staged" when any other object is staged.

    Raises:
        RefreshError: If the SDMX API does not return the release, OECD's file
            server refuses the version request or the download or answers
            without a version token, or gcloud fails to upload.
        BulkPayloadCorruptError: If the download is not a whole zip or
            parquet file.
    """
    flow_url, label = BULK_DATASETS[dataset]
    release = _read_release(flow_url, releases=releases)
    url, _label_release = _resolve_bulk_file(
        flow_url, label, release.version, bypass_annotation_cache=True
    )
    entry = files.get(url)
    record = records.get(url) if entry is not None else None
    if entry is not None and _current_without_probe(entry, record, release):
        logger.info(
            f"{dataset}: the mirror is confirmed for OECD's release {release}; "
            "nothing to stage."
        )
        return "current"

    # Taken before the probe, so it is no later than OECD's answer.
    staged_at = _now()
    address = _address_past_edge(url, at=staged_at)
    probe = _probe_bulk_file(address)
    if probe.refused:
        raise RefreshError(_stage_refusal(dataset, "version request", url))
    if probe.validator is None:
        raise RefreshError(f"OECD sent no version token for {url}.")
    probed, probed_kind = probe.validator
    prefix = f"{OBJECT_PREFIX}{dataset}/"

    if entry is not None and entry.token == probed:
        # An ingest applies a confirmation as `_unchanged_file` does, by the
        # file's date. One dated too early is still staged, so the ingest
        # records the release's first_seen even when no hourly run has.
        confirmed = record is not None and record.confirms(release)
        waiting = not confirmed and not _fits_release(
            probe.last_modified or entry.last_modified, release, new_token=False
        )
        confirmation = _StagedFile(
            url=url,
            token=probed,
            token_kind=probed_kind,
            last_modified=probe.last_modified,
            release=release,
            staged_at=staged_at,
        )
        body = (
            json.dumps(confirmation.dump(), indent=2, sort_keys=True) + "\n"
        ).encode()
        key = f"{prefix}confirm-{hashlib.sha256(body).hexdigest()}.json"
        with tempfile.TemporaryDirectory(prefix="oda-mirror-") as tmp:
            path = Path(tmp) / "confirmation.json"
            path.write_bytes(body)
            _stage_upload(path, bucket=staging_bucket, key=key, staged=confirmation)
        if waiting:
            logger.warning(
                f"{dataset}: OECD has published release {release}, but its file "
                f"server still serves {probed}, the file the mirror holds. OECD "
                "can update the release before its files; try again in a few "
                f"hours. Staged {key} so the mirror records when the release "
                "was first seen."
            )
            return "waiting"
        logger.info(
            f"{dataset}: OECD still serves {probed}, the file the mirror holds; "
            f"staged a confirmation for release {release} as {key}."
        )
        return "staged"

    extension = _extension(url)
    with tempfile.TemporaryDirectory(prefix="oda-mirror-") as tmp:
        path = Path(tmp) / f"download{extension}"
        try:
            delivery = _stream_to_file(address, _DOWNLOAD_HEADERS, path)
        except BulkDownloadHTTPError as e:
            if not _refused(e):
                raise
            raise RefreshError(_stage_refusal(dataset, "download", url)) from e
        if delivery is None or delivery.version is None:
            raise RefreshError(
                f"OECD served {url} with neither ETag nor Last-Modified."
            )
        validate_payload_or_raise(path)
        staged = _StagedFile(
            url=url,
            token=delivery.version,
            # As in `_refresh_dataset`, the kind is "etag" or "last_modified".
            token_kind=typing.cast(TokenKind, delivery.version_kind),
            last_modified=delivery.last_modified,
            release=release,
            probe_token=probed,
            sha256=file_sha256(path),
            size=path.stat().st_size,
            staged_at=staged_at,
        )
        key = f"{prefix}{staged.sha256}{extension}"
        _stage_upload(path, bucket=staging_bucket, key=key, staged=staged)
    logger.info(
        f"{dataset}: staged {staged.token} of {url} for release {release} as "
        f"{key} ({staged.size} bytes)."
    )
    new_token = entry is None or entry.token != staged.token
    if not _fits_release(staged.last_modified, release, new_token=new_token):
        logger.warning(
            f"{dataset}: that file was last modified {staged.last_modified}, too "
            f"early for release {release}. The mirror will publish it and wait "
            "for the release's file; try again in a few hours."
        )
        return "waiting"
    return "staged"


def _stage_refusal(dataset: str, request: str, url: str) -> str:
    """The message for a *request* OECD refused from the staging machine."""
    return (
        f"OECD's file server refused the {request} for {url} from this machine "
        f"too (a Cloudflare challenge, a 403 or a 429), so {dataset} is not "
        "staged. Run mirror/manual-refresh.sh again later or from another "
        "network, for example without a VPN."
    )


def _stage_upload(path: Path, *, bucket: str, key: str, staged: _StagedFile) -> None:
    """Upload *path* to *bucket* as *key* with *staged* as custom metadata.

    ``--no-clobber`` leaves an object already staged under *key* in place.
    Names are content addresses, so that object holds the same bytes.

    Raises:
        RefreshError: If gcloud exits non-zero.
    """
    destination = f"gs://{bucket}/{key}"
    status = _gcloud(
        [
            "storage",
            "cp",
            "--no-clobber",
            _custom_metadata_flag(staged.dump()),
            str(path),
            destination,
        ]
    )
    if status != 0:
        raise RefreshError(
            f"gcloud storage cp exited {status} uploading {destination}. A 403 "
            "or PERMISSION_DENIED above means the account gcloud uses cannot "
            "write to the staging bucket: check it with `gcloud auth list`, and "
            "ask a maintainer to add it to the manual refresh group."
        )


def _custom_metadata_flag(metadata: dict[str, str]) -> str:
    """``--custom-metadata`` for *metadata*, with a delimiter no value holds.

    Raises:
        RefreshError: If every candidate delimiter appears in *metadata*.
    """
    text = "".join(f"{key}{value}" for key, value in metadata.items())
    delimiter = next((d for d in _METADATA_DELIMITERS if d not in text), None)
    if delimiter is None:
        raise RefreshError(
            f"Every delimiter in {_METADATA_DELIMITERS} appears in {metadata!r}."
        )
    items = delimiter.join(f"{key}={value}" for key, value in metadata.items())
    return f"--custom-metadata=^{delimiter}^{items}"


def _gcloud(args: list[str]) -> int:
    """Run ``gcloud`` with *args*, its output going to this process's.

    Returns:
        gcloud's exit code.

    Raises:
        RefreshError: If gcloud is not on PATH.
    """
    try:
        return subprocess.run(["gcloud", *args], check=False).returncode
    except FileNotFoundError as e:
        raise RefreshError("gcloud is not on PATH.") from e


def print_status(*, datasets: typing.Sequence[str]) -> None:
    """Print each dataset's entry in the live manifest, one line per entry."""
    files, records = _read_public_manifest()
    for dataset in datasets:
        prefix = f"{OBJECT_PREFIX}{dataset}/"
        entries = [(u, e) for u, e in files.items() if e.object.startswith(prefix)]
        if not entries:
            print(f"{dataset}: not in the mirror")
        for url, entry in entries:
            record = records.get(url)
            if record is None:
                state = "no release record"
            elif record.confirmed_at is None:
                state = (
                    f"waiting for OECD's file for release {record.release}, first "
                    f"read at {_format_timestamp(record.first_seen)}"
                )
            else:
                state = (
                    f"confirmed for release {record.release} at "
                    f"{_format_timestamp(record.confirmed_at)}"
                )
            print(
                f"{dataset}: checked_at {_format_timestamp(entry.checked_at)}, "
                f"last_modified {entry.last_modified or 'unknown'}, {state}"
            )


def ingest_staged(
    client: S3Client,
    *,
    bucket: str,
    staging: _Staging,
    datasets: typing.Sequence[str],
) -> list[str]:
    """Publish the files and confirmations a manual refresh staged.

    Args:
        client: A boto3 S3 client pointed at R2.
        bucket: The bucket holding the mirror.
        staging: The staging bucket.
        datasets: `BULK_DATASETS` names to ingest, in order.

    Returns:
        The datasets that failed or had a staged object rejected, in run
        order. A failed dataset's entry and staged objects are unchanged.

    Raises:
        RefreshConflictError: If another run holds a live lease, in which
            case nothing is written, or the manifest or lease changed during
            this run, in which case nothing is published and every staged
            object is kept.
        MirrorManifestError: If the bucket's manifest exists but is invalid.
    """
    held = _acquire_lease(client, bucket=bucket)
    try:
        return _ingest(
            client, bucket=bucket, staging=staging, datasets=datasets, held=held
        )
    finally:
        _release_lease(client, bucket=bucket, held=held)


def _ingest(
    client: S3Client,
    *,
    bucket: str,
    staging: _Staging,
    datasets: typing.Sequence[str],
    held: _Held,
) -> list[str]:
    """`ingest_staged` under *held*."""
    current, records, manifest_etag = _read_manifest(client, bucket=bucket)
    files = dict(current.files) if current is not None else {}
    failed: list[str] = []
    confirmed: dict[str, _Release] = {}
    done: list[_StagedObject] = []
    releases: dict[str, _Release] = {}

    for dataset in datasets:
        try:
            outcome = _ingest_dataset(
                client,
                bucket=bucket,
                staging=staging,
                dataset=dataset,
                files=files,
                records=records,
                releases=releases,
            )
        except Exception:
            logger.exception(
                f"{dataset}: ingest failed; its entry and staged objects are unchanged."
            )
            failed.append(dataset)
            continue
        done.extend(outcome.delete)
        if outcome.rejected:
            failed.append(dataset)
        if outcome.release is not None:
            confirmed[dataset] = outcome.release

    manifest = _publish(
        client,
        bucket=bucket,
        files=files,
        records=records,
        manifest_etag=manifest_etag,
        held=held,
    )
    # A staged object left behind by a failed delete is applied again, to the
    # same effect, or rejected by the next ingest.
    for obj in done:
        try:
            staging.delete(obj)
        except Exception:
            logger.warning(
                f"Could not delete gs://{staging.name}/{obj.name}.", exc_info=True
            )
        else:
            logger.info(f"Deleted gs://{staging.name}/{obj.name}.")
    if not failed:
        _report_current(manifest, datasets=datasets, releases=confirmed)
    return failed


def _ingest_dataset(
    client: S3Client,
    *,
    bucket: str,
    staging: _Staging,
    dataset: str,
    files: dict[str, MirrorFile],
    records: dict[str, _ReleaseRecord],
    releases: dict[str, _Release],
) -> _IngestOutcome:
    """Apply the newest of *dataset*'s staged objects that passes every check.

    Objects that fail a check are rejected, and the dataset fails. Objects staged before
    the manifest entry's ``checked_at`` are skipped, and the dataset does not fail.
    Objects older than one that confirms the entry are superseded. A file or a
    confirmation that leaves the entry unconfirmed is applied but supersedes only older
    confirmations and older files dated too early for the release: the stage that
    uploaded an object last may have asked OECD first, so an older upload can be the
    release's file. All of them are deleted after the publish with the one applied. With
    nothing applied, the dataset is current when its entry is confirmed for OECD's
    current release, as in a refresh.

    Raises:
        RefreshError: If the SDMX API does not return the dataset's release,
            or the bucket does not hold an object an entry names.
    """
    flow_url, label = BULK_DATASETS[dataset]
    release = _read_release(flow_url, releases=releases)
    url, label_release = _resolve_bulk_file(
        flow_url, label, release.version, bypass_annotation_cache=True
    )
    now = _now()
    objects = sorted(
        staging.list(f"{OBJECT_PREFIX}{dataset}/"),
        key=lambda obj: obj.created,
        reverse=True,
    )
    rejected: list[_StagedObject] = []
    # Objects staged before the entry was last confirmed.
    stale: list[_StagedObject] = []
    # The newest object applied, when it left the entry unconfirmed, and the
    # older confirmations it supersedes.
    waiting: list[_StagedObject] = []

    with tempfile.TemporaryDirectory(prefix="oda-mirror-") as tmp:
        for index, obj in enumerate(objects):
            name = obj.name.removeprefix(f"{OBJECT_PREFIX}{dataset}/")
            confirmation = _STAGED_CONFIRMATION_RE.fullmatch(name) is not None
            if waiting and confirmation:
                logger.info(
                    f"{dataset}: gs://{staging.name}/{obj.name} is older than "
                    f"{waiting[0].name}; deleting it after the publish."
                )
                waiting.append(obj)
                continue
            try:
                result = _apply_staged(
                    client,
                    bucket=bucket,
                    staging=staging,
                    dataset=dataset,
                    obj=obj,
                    url=url,
                    release=release,
                    label_release=label_release,
                    files=files,
                    records=records,
                    now=now,
                    tmp=Path(tmp),
                    newer_waiting=bool(waiting),
                )
            except StagedObjectRejectedError as e:
                logger.error(
                    f"{dataset}: rejected gs://{staging.name}/{obj.name}: {e} "
                    "It is deleted after the publish."
                )
                rejected.append(obj)
                continue
            except StagedObjectSupersededError as e:
                logger.warning(
                    f"{dataset}: skipped gs://{staging.name}/{obj.name}: {e} "
                    "It is deleted after the publish."
                )
                stale.append(obj)
                continue
            if result is None:
                # An older staged file may still be the release's.
                waiting.append(obj)
                continue
            superseded = objects[index + 1 :]
            for old in superseded:
                logger.info(
                    f"{dataset}: gs://{staging.name}/{old.name} is older than "
                    f"{obj.name}; deleting it after the publish."
                )
            return _IngestOutcome(
                release=result,
                delete=[*rejected, *stale, *waiting, obj, *superseded],
                rejected=[o.name for o in rejected],
            )

    stamped = _stamp_if_confirmed(
        client,
        bucket=bucket,
        dataset=dataset,
        url=url,
        release=release,
        files=files,
        records=records,
        now=now,
    )
    if not stamped and not objects:
        logger.info(
            f"{dataset}: not confirmed for OECD's release {release}, and nothing "
            "is staged for it."
        )
    return _IngestOutcome(
        release=release if stamped else None,
        delete=[*rejected, *stale, *waiting],
        rejected=[o.name for o in rejected],
    )


def _apply_staged(
    client: S3Client,
    *,
    bucket: str,
    staging: _Staging,
    dataset: str,
    obj: _StagedObject,
    url: str,
    release: _Release,
    label_release: str | None,
    files: dict[str, MirrorFile],
    records: dict[str, _ReleaseRecord],
    now: datetime,
    tmp: Path,
    newer_waiting: bool,
) -> _Release | None:
    """Check staged *obj* and apply it to *dataset*'s entry.

    The entry's ``checked_at`` becomes *obj*'s stage time (`_stage_time`),
    when OECD's file server was seen serving the staged token. The
    Last-Modified the stage recorded decides whether the entry is confirmed
    (`_confirm_file`).

    With *newer_waiting*, an object uploaded after *obj* was applied and left
    the entry unconfirmed, so a staged file replaces the entry only if it fits
    *release* (`_fits_release`).

    Returns:
        *release* when the entry is confirmed for it, else None.

    Raises:
        StagedObjectRejectedError: If *obj* fails a check. Nothing changed.
        StagedObjectSupersededError: If *obj* was staged before the entry's
            ``checked_at``, or is a file dated too early for *release* that a
            newer object outdates. Nothing changed.
        RefreshError: If the bucket does not hold the upload, or the object
            the entry a confirmation names, at its size.
    """
    name = obj.name.removeprefix(f"{OBJECT_PREFIX}{dataset}/")
    if match := _STAGED_FILE_RE.fullmatch(name):
        staged = _parse_staged(obj.metadata, url=url, release=release)
        sha256, extension = match["sha256"], match["extension"]
        if extension != _extension(url):
            raise StagedObjectRejectedError(
                f"its extension {extension!r} is not that of {url}."
            )
        if staged.sha256 != sha256:
            raise StagedObjectRejectedError(
                f"its metadata gives SHA-256 {staged.sha256}, not {sha256}."
            )
        if staged.size != obj.size:
            raise StagedObjectRejectedError(
                f"it holds {obj.size} bytes, and its metadata gives {staged.size}."
            )
        staged_at = _stage_time(obj, staged, entry=files.get(url))
        held = files.get(url)
        if newer_waiting and not _fits_release(
            staged.last_modified,
            release,
            new_token=held is None or held.token != staged.token,
        ):
            raise StagedObjectSupersededError(
                f"it was last modified {staged.last_modified}, too early for "
                f"release {release}, and a newer staged object was applied."
            )
        key = f"{OBJECT_PREFIX}{dataset}/{sha256}{extension}"
        path = tmp / f"staged{extension}"
        try:
            _download_checked(staging, obj, path, sha256=sha256)
            try:
                validate_payload_or_raise(path)
            except BulkPayloadCorruptError as e:
                raise StagedObjectRejectedError(
                    f"it is not a whole zip or parquet file: {e}"
                ) from e
            _store_object(client, bucket=bucket, dataset=dataset, path=path, key=key)
        finally:
            path.unlink(missing_ok=True)
        entry = files.get(url)
        first_seen = _first_seen(
            release,
            record=records.get(url) if entry is not None else None,
            entry=entry,
            now=now,
        )
        return _replace_entry(
            dataset,
            url=url,
            files=files,
            records=records,
            entry=MirrorFile(
                token=staged.token,
                token_kind=staged.token_kind,
                label_release=(
                    label_release if staged.token == staged.probe_token else None
                ),
                object=key,
                size=obj.size,
                sha256=sha256,
                checked_at=staged_at,
                last_modified=staged.last_modified,
            ),
            release=release,
            first_seen=first_seen,
            now=now,
        )

    if match := _STAGED_CONFIRMATION_RE.fullmatch(name):
        if obj.size > _CONFIRMATION_MAX_BYTES:
            raise StagedObjectRejectedError(
                f"it holds {obj.size} bytes, more than a confirmation."
            )
        path = tmp / "confirmation.json"
        try:
            _download_checked(staging, obj, path, sha256=match["sha256"])
            body = path.read_bytes()
        finally:
            path.unlink(missing_ok=True)
        try:
            raw = json.loads(body)
        except ValueError as e:
            raise StagedObjectRejectedError(f"it is not JSON: {e}") from e
        if not isinstance(raw, dict):
            raise StagedObjectRejectedError("it is not a JSON object.")
        staged = _parse_staged(raw, url=url, release=release)
        entry = files.get(url)
        if entry is None:
            raise StagedObjectRejectedError(f"the manifest has no entry for {url}.")
        staged_at = _stage_time(obj, staged, entry=entry)
        if entry.token != staged.token:
            raise StagedObjectRejectedError(
                f"it confirms {staged.token}, but the mirror holds {entry.token}."
            )
        stored = _stored_size(client, bucket=bucket, key=entry.object)
        if stored != entry.size:
            raise RefreshError(
                f"{bucket} holds {entry.object} at {stored} bytes, not "
                f"{entry.size}, so a confirmation cannot stand in for the file. "
                "Run the refresher with R2 credentials from a machine OECD's "
                "file server serves."
            )
        record = records.get(url)
        # The release was seen no later than the stage, even when no run of
        # the hourly job has read it.
        first_seen = min(
            _first_seen(release, record=record, entry=entry, now=staged_at), staged_at
        )
        return _unchanged_file(
            dataset,
            url=url,
            entry=entry,
            files=files,
            records=records,
            release=release,
            first_seen=first_seen,
            label_release=label_release,
            last_modified=staged.last_modified,
            now=staged_at,
        )

    raise StagedObjectRejectedError(
        "its name is neither <sha256><extension> nor confirm-<sha256>.json."
    )


def _parse_staged(
    raw: typing.Mapping[str, object], *, url: str, release: _Release
) -> _StagedFile:
    """The staged facts in *raw*, checked against OECD's current *url* and *release*.

    Raises:
        StagedObjectRejectedError: If *raw* is invalid, or names another URL
            or release.
    """
    try:
        staged = _StagedFile.parse(raw)
    except ValueError as e:
        raise StagedObjectRejectedError(f"its metadata is invalid: {e}.") from e
    if staged.url != url:
        raise StagedObjectRejectedError(
            f"it was staged for {staged.url}, but OECD now names {url}."
        )
    if staged.release != release:
        raise StagedObjectRejectedError(
            f"it was staged for OECD's release {staged.release}, and OECD's "
            f"current release is {release}. Run mirror/manual-refresh.sh again."
        )
    return staged


def _stage_time(
    obj: _StagedObject, staged: _StagedFile, *, entry: MirrorFile | None
) -> datetime:
    """When *obj* was staged, checked against *entry*'s ``checked_at``.

    That is the ``staged-at`` the stage recorded, or the object's creation
    time when it recorded none or a later time: the stage's clock is the
    colleague's machine, and the bytes or the confirmation cannot predate
    the creation of the object that holds them.

    Raises:
        StagedObjectSupersededError: If *entry* was confirmed after that
            time, by a run that saw OECD's file server or the content
            constraint later than the stage did. Applying *obj* would roll
            the entry back.
    """
    staged_at = obj.created
    if staged.staged_at is not None:
        staged_at = min(staged_at, staged.staged_at)
    if entry is not None and staged_at < entry.checked_at:
        raise StagedObjectSupersededError(
            f"it was staged at {_format_timestamp(staged_at)}, before the "
            "mirror last confirmed its copy, at "
            f"{_format_timestamp(entry.checked_at)}."
        )
    return staged_at


def _download_checked(
    staging: _Staging, obj: _StagedObject, path: Path, *, sha256: str
) -> None:
    """Download *obj* to *path* and check its size and SHA-256.

    Raises:
        StagedObjectRejectedError: If the bytes have another size or SHA-256.
    """
    staging.download(obj, path)
    size = path.stat().st_size
    if size != obj.size:
        raise StagedObjectRejectedError(
            f"its download holds {size} bytes, not {obj.size}."
        )
    actual = file_sha256(path)
    if actual != sha256:
        raise StagedObjectRejectedError(
            f"its bytes have SHA-256 {actual}, not the {sha256} its name gives."
        )


def _staging_from_env() -> _Staging:
    """The staging bucket named by `STAGING_BUCKET_ENV_VAR`, through Cloud Storage."""
    return _GcsStaging(os.environ.get(STAGING_BUCKET_ENV_VAR) or DEFAULT_STAGING_BUCKET)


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
    manifest, records = _parse_manifest_with_records(response["Body"].read())
    return manifest, records, response["ETag"]


def _parse_manifest_with_records(
    body: bytes,
) -> tuple[MirrorManifest, dict[str, _ReleaseRecord]]:
    """The manifest in *body* and its entries' release records.

    Raises:
        MirrorManifestError: If the manifest or a release record is invalid.
    """
    manifest = parse_manifest(body)
    # `parse_manifest` has checked that every entry is a JSON object.
    raw_files = json.loads(body)["files"]
    records = {
        url: record
        for url, raw in raw_files.items()
        if (record := _ReleaseRecord.parse(raw, url=url)) is not None
    }
    return manifest, records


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
    """Run a refresh, prune, stage, ingest or status and return the exit code.

    ``--stage`` exits 0 when it staged something besides waiting
    objects and nothing failed, `EXIT_NOTHING_TO_STAGE` when every dataset is
    current, `EXIT_WAITING` when everything it staged is dated too early for
    its release, whose new file OECD's file server may not serve yet,
    `EXIT_PARTLY_STAGED` when it staged some and others failed, and 1 when it
    staged nothing and something failed. Every other mode exits 0 or 1.
    """
    parser = argparse.ArgumentParser(
        description="Refresh the R2 mirror of OECD bulk files."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Log what would change and write nothing to the bucket.",
    )
    parser.add_argument(
        "--accept-file",
        action="store_true",
        help=(
            "Confirm the file OECD serves for each --dataset whatever its date. "
            "For a release OECD posts no new file for."
        ),
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--prune",
        action="store_true",
        help=(
            "Delete objects the live manifest does not name and that are older "
            "than seven days, in place of a refresh."
        ),
    )
    mode.add_argument(
        "--stage",
        action="store_true",
        help=(
            "Download what the mirror lacks from OECD on this machine and stage "
            "it in the staging bucket with gcloud. Needs no R2 credentials."
        ),
    )
    mode.add_argument(
        "--ingest-staged",
        action="store_true",
        help="Check what --stage staged and publish it to the mirror.",
    )
    mode.add_argument(
        "--status",
        action="store_true",
        help="Print each dataset's entry in the live manifest.",
    )
    parser.add_argument(
        "--dataset",
        action="append",
        choices=sorted(BULK_DATASETS),
        help="Act on only this dataset. Repeat for more. Default: all.",
    )
    args = parser.parse_args(argv)
    if args.dry_run and (args.stage or args.ingest_staged or args.status):
        parser.error("--dry-run applies only to a refresh or a prune.")
    if args.accept_file and (
        args.prune or args.stage or args.ingest_staged or args.status
    ):
        parser.error("--accept-file applies only to a refresh.")
    if args.accept_file and not args.dataset:
        parser.error("--accept-file needs at least one --dataset.")

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    # The refresher reads OECD itself, bypassing its own mirror.
    os.environ[MIRROR_ENV_VAR] = "off"
    datasets = args.dataset or list(BULK_DATASETS)

    if args.stage or args.status:
        return _run_without_r2(stage=args.stage, datasets=datasets)
    return _run_with_r2(
        ingest=args.ingest_staged,
        prune=args.prune,
        dry_run=args.dry_run,
        accept_file=args.accept_file,
        datasets=datasets,
    )


def _run_without_r2(*, stage: bool, datasets: list[str]) -> int:
    """Run ``--stage``, or ``--status`` when *stage* is False."""
    try:
        if not stage:
            print_status(datasets=datasets)
            return 0
        result = stage_mirror(
            datasets=datasets,
            staging_bucket=(
                os.environ.get(STAGING_BUCKET_ENV_VAR) or DEFAULT_STAGING_BUCKET
            ),
        )
    except (OSError, requests.RequestException, MirrorManifestError) as e:
        logger.error(
            f"Could not read {manifest_url(base=DEFAULT_MIRROR_BASE_URL)}: {e}"
        )
        return 1
    return _stage_exit_code(result)


def _run_with_r2(
    *,
    ingest: bool,
    prune: bool,
    dry_run: bool,
    accept_file: bool,
    datasets: list[str],
) -> int:
    """Run ``--ingest-staged``, ``--prune`` or a refresh against R2."""
    client = _client_from_env()
    bucket = os.environ.get("R2_BUCKET") or DEFAULT_BUCKET
    try:
        if ingest:
            failed = ingest_staged(
                client, bucket=bucket, staging=_staging_from_env(), datasets=datasets
            )
        elif prune:
            prune_mirror(client, bucket=bucket, datasets=datasets, dry_run=dry_run)
            failed = []
        else:
            failed = refresh_mirror(
                client,
                bucket=bucket,
                datasets=datasets,
                dry_run=dry_run,
                accept_file=accept_file,
            )
    except RefreshConflictError as e:
        logger.error(str(e))
        return 1
    if failed:
        logger.error(f"Failed datasets: {', '.join(failed)}.")
        return 1
    return 0


def _stage_exit_code(result: StageResult) -> int:
    """The exit code of ``--stage`` for *result*."""
    staged, waiting, failed = result
    if waiting:
        logger.warning(
            "OECD has published a release but not yet its new file: "
            f"{', '.join(waiting)}. Try again in a few hours."
        )
    if failed:
        logger.error(f"Not staged: {', '.join(failed)}.")
        return EXIT_PARTLY_STAGED if staged or waiting else 1
    if staged:
        logger.info(f"Staged: {', '.join(staged)}.")
        return 0
    if waiting:
        return EXIT_WAITING
    logger.info("The mirror holds OECD's current release of every dataset checked.")
    return EXIT_NOTHING_TO_STAGE


if __name__ == "__main__":
    sys.exit(main())
