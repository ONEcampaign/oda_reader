"""Refresh the R2 mirror of OECD bulk files behind bulk.developmentfinance.org.

For each dataset in ``BULK_DATASETS`` the script resolves OECD's bulk-file
URL and probes its version token. When the token matches the manifest entry
and the bucket holds the entry's object at its recorded size, it stamps the
entry's ``checked_at`` and ``label_release``, and fills its ``last_modified``
from the probe when the entry lacks one. Otherwise it downloads the file
from OECD, checks that it is a whole zip or parquet file, uploads it to
``oecd/<dataset>/<sha256><ext>``, and replaces the entry. When the bucket
already holds that object it is copied onto itself in place of the upload, so
its write time is new and a prune keeps it. It writes the manifest last. A refresh deletes nothing,
so a replaced object stays in the bucket until a prune removes it.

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

A dataset OECD challenges, or that fails for any other reason, keeps its
entry unchanged, ``checked_at`` included. The script refreshes the other
datasets, writes the manifest, and exits 1. A run that publishes the manifest
with every dataset refreshed prints one JSON line to standard output whose
``event`` is ``oda_mirror_manifest_published``. The Cloud Run alert
``oda-mirror-refresh Job not succeeding`` counts these lines.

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

from oda_reader.download.download_tools import (
    BULK_DATASETS,
    _probe_bulk_file,
    _resolve_bulk_file,
    _stream_to_file,
)
from oda_reader.download.mirror import (
    MANIFEST_KEY,
    MIRROR_ENV_VAR,
    OBJECT_PREFIX,
    MirrorFile,
    MirrorManifest,
    TokenKind,
    dump_manifest,
    file_sha256,
    parse_manifest,
)
from oda_reader.exceptions import validate_payload_or_raise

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
# The `event` of the JSON line a complete publish prints. The log-based metric
# in mirror/cloudrun/deploy.sh matches on it.
PUBLISHED_EVENT = "oda_mirror_manifest_published"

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
    current, manifest_etag = _read_manifest(client, bucket=bucket)
    files = dict(current.files) if current is not None else {}
    failed: list[str] = []

    for dataset in datasets:
        try:
            _refresh_dataset(
                client, bucket=bucket, dataset=dataset, files=files, dry_run=dry_run
            )
        except Exception:
            # One dataset's failure does not stop the others. The run still
            # exits non-zero.
            logger.exception(f"{dataset}: refresh failed; its entry is unchanged.")
            failed.append(dataset)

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
            Body=dump_manifest(manifest).encode(),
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
    if not failed:
        _log_published(manifest, datasets=datasets)
    return failed


def _log_published(manifest: MirrorManifest, *, datasets: typing.Sequence[str]) -> None:
    """Print the JSON line that records a publish with every dataset refreshed.

    Cloud Run parses a JSON line on standard output into ``jsonPayload``, which
    the log-based metric behind the "not succeeding" alert filters on.
    """
    line = {
        "severity": "INFO",
        "message": f"Published {MANIFEST_KEY} with every dataset refreshed.",
        "event": PUBLISHED_EVENT,
        "generated_at": manifest.generated_at.isoformat(),
        "datasets": list(datasets),
        "entries": len(manifest.files),
    }
    print(json.dumps(line), flush=True)


def _refresh_dataset(
    client: S3Client,
    *,
    bucket: str,
    dataset: str,
    files: dict[str, MirrorFile],
    dry_run: bool,
) -> None:
    """Bring *dataset*'s entry in *files* up to date with OECD, in place.

    Raises:
        RefreshError: If OECD refuses the version request or answers it
            without a version token, or the bucket does not hold the entry's object at the downloaded size.
        BulkPayloadCorruptError: If the download is not a whole zip or
            parquet file.
    """
    flow_url, label = BULK_DATASETS[dataset]
    url, label_release = _resolve_bulk_file(
        flow_url, label, bypass_annotation_cache=True
    )
    current = files.get(url)

    probe = _probe_bulk_file(url)
    probed = probe.token
    if probe.refused:
        raise RefreshError(
            f"OECD's file server refused the version request for {url} "
            "(a Cloudflare challenge, a 403 or a 429)."
        )
    if probed is None:
        raise RefreshError(f"OECD sent no version token for {url}.")

    if current is not None and current.token == probed:
        stored = _stored_size(client, bucket=bucket, key=current.object)
        if stored == current.size:
            files[url] = dataclasses.replace(
                current,
                label_release=label_release,
                checked_at=_now(),
                last_modified=_backfilled_last_modified(
                    dataset, current, probe.last_modified
                ),
            )
            logger.info(f"{dataset}: unchanged at {probed}; stamped checked_at.")
            return
        logger.warning(
            f"{dataset}: unchanged at {probed}, but {bucket} holds "
            f"{current.object} at {stored} bytes, not {current.size}; "
            "downloading again."
        )

    if dry_run:
        held = current.token if current is not None else "nothing"
        logger.info(f"{dataset}: would download {url} ({probed}; mirror holds {held}).")
        return

    started = _now()
    extension = _extension(url)
    with tempfile.TemporaryDirectory(prefix="oda-mirror-") as tmp:
        path = Path(tmp) / f"download{extension}"
        delivery = _stream_to_file(url, _DOWNLOAD_HEADERS, path)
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

    files[url] = MirrorFile(
        token=token,
        token_kind=token_kind,
        # The annotation's release names the probed file; bytes under any
        # other token may be a different release.
        label_release=label_release if token == probed else None,
        object=key,
        size=size,
        sha256=sha256,
        checked_at=started,
        last_modified=delivery.last_modified,
    )
    logger.info(f"{dataset}: mirror now holds {token} for {url}.")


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
    manifest, manifest_etag = _read_manifest(client, bucket=bucket)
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
) -> tuple[MirrorManifest | None, str | None]:
    """The bucket's manifest and its ETag, or two Nones when it has none yet."""
    try:
        response = client.get_object(Bucket=bucket, Key=MANIFEST_KEY)
    except client.exceptions.NoSuchKey:
        logger.info(f"No {MANIFEST_KEY} in {bucket}; starting an empty manifest.")
        return None, None
    return parse_manifest(response["Body"].read()), response["ETag"]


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
