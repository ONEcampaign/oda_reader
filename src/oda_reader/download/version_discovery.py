"""Dataflow resolution via the OECD SDMX metadata endpoint.

``{host}dataflow/OECD.DCD.FSD/{dataflow_id}/{version}?references=datastructure``
returns a dataflow's version and the data structure it references.
:func:`resolve_dataflow` reads both, so a caller knows which version it is
reading and the order of that version's key dimensions.

The OECD publishes a new dataflow version before it loads the version's data,
and until then a data query for it answers 404. The dataflow's "actual"
content constraint, ``{host}contentconstraint/OECD.DCD.FSD/CR_A_{dataflow_id}
/latest``, names the dataflow version that has data and says when that data was
loaded. :func:`find_newest_constraint` reads it, and a data query reads the version
it names. When the constraint cannot be read, the query reads the last version
known to have data, else the ``latest`` dataflow. Bulk files are listed in the
annotations of the ``latest`` dataflow, whether or not its data is loaded.
:func:`read_latest_listing` returns them.

The OECD's edge caches can hold an old answer to ``latest`` for 30 days.
_http_primitives asks for both ``latest`` addresses past them, and raises
``UnconfirmedAnswerError`` when an answer may still be an old copy.

HTTP calls are made through the project's shared requests-cache session and
are subject to the global rate limiter. Both come from _http_primitives to
avoid a circular import with common.py.
"""

import contextlib
import json
import logging
import xml.etree.ElementTree as ET
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from time import monotonic
from typing import Any, cast

from requests import RequestException, Response

from oda_reader._http_primitives import Answer, UnconfirmedAnswerError, get_answer

logger = logging.getLogger(__name__)

AGENCY_ID = "OECD.DCD.FSD"
PUBLIC_REST_HOST = "https://sdmx.oecd.org/public/rest/"
DCD_PUBLIC_REST_HOST = "https://sdmx.oecd.org/dcd-public/rest/"


@dataclass(frozen=True)
class DataflowStructure:
    """A resolved dataflow version and its key dimensions.

    Attributes:
        dataflow_id: The SDMX dataflow identifier, e.g. ``DSD_DAC1@DF_DAC1``.
        version: The dataflow version the server resolved, e.g. ``"1.8"``.
        dimensions: Key dimension IDs in key position order, excluding the
            time dimension.
        data_loaded: When the OECD last loaded the version's data, which it can
            do without a new version. ``None`` when the OECD does not say, as
            for a superseded version.
    """

    dataflow_id: str
    version: str
    dimensions: tuple[str, ...]
    data_loaded: datetime | None = None


@dataclass(frozen=True)
class DataflowListing(DataflowStructure):
    """The newest version of a dataflow published, with the OECD's answer.

    Attributes:
        text: The SDMX-ML structure message the other attributes were read from.
            Its annotations list the current bulk files.
        made_at: When the OECD made that answer.
    """

    text: str = field(default="", repr=False)
    made_at: datetime | None = field(default=None, repr=False, compare=False)


_CONSTRAINT_ACCEPT = "application/vnd.sdmx.structure+json;version=1.0"

# The version the OECD resolves to the newest one published.
LATEST_PUBLISHED = "latest"

# How old an answer in the HTTP cache may be, matching its expiry there.
_HTTP_CACHE_DAY = timedelta(days=1)

# How long a lookup stands in this process. It then reads the HTTP cache again, so
# that a long-lived process sees a release little more than a day late.
_TTL_SECONDS = 3600

# How long a lookup stands when the OECD did not confirm it.
_UNCONFIRMED_TTL_SECONDS = 300

# In-process cache: (dataflow_id, requested version, LATEST_PUBLISHED, or None
# for the latest with data) to the structure, the monotonic time it expires and
# whether the OECD confirmed it.
_structure_cache: dict[
    tuple[str, str | None], tuple[DataflowStructure, float, bool]
] = {}

# Set by clear_version_cache. The first lookup of each key after the clear
# bypasses the HTTP cache. A key resolved since then is in _structure_cache.
_bypass_http_cache_until_resolved = False


def sdmx_rest_host(dataflow_id: str) -> str:
    """Return the SDMX REST root that serves a dataflow's data and structure.

    CRS, CPA and Multisystem dataflows live on the ``dcd-public`` host. The
    ``public`` host returns their dataflows without the data structure and
    serves no data for them.

    Args:
        dataflow_id: The SDMX dataflow identifier, e.g. ``DSD_CRS@DF_CRS``.

    Returns:
        str: The REST root, ending in ``/``.
    """
    if "CRS" in dataflow_id or "MULTI" in dataflow_id:
        return DCD_PUBLIC_REST_HOST
    return PUBLIC_REST_HOST


def _build_metadata_url(dataflow_id: str, version: str) -> str:
    """Return the dataflow URL that also returns the referenced data structure."""
    return (
        f"{sdmx_rest_host(dataflow_id)}dataflow/{AGENCY_ID}/{dataflow_id}"
        f"/{version}?references=datastructure"
    )


def _utc(timestamp: str | None) -> datetime | None:
    return (
        None if timestamp is None else datetime.fromisoformat(timestamp).astimezone(UTC)
    )


def _version_numbers(version: str) -> tuple[int, ...]:
    """Return a version's parts as integers, so that 1.10 follows 1.9."""
    return tuple(int(part) for part in version.split("."))


def _attached_versions(constraint: dict[str, Any], dataflow_id: str) -> list[str]:
    """Return the dataflow versions a content constraint is attached to.

    They come from URNs such as ``...Dataflow=OECD.DCD.FSD:DSD_CRS@DF_CRS(1.7)``.
    """
    urn_prefix = f"Dataflow={AGENCY_ID}:{dataflow_id}("
    return [
        urn.partition(urn_prefix)[2].removesuffix(")")
        for urn in constraint["constraintAttachment"]["dataflows"]
        if urn_prefix in urn
    ]


def _loaded_version(
    constraint: dict[str, Any], dataflow_id: str
) -> tuple[str, datetime | None]:
    """Return the version a constraint says has data and when it was loaded."""
    versions = _attached_versions(constraint, dataflow_id)
    return max(versions, key=_version_numbers), _utc(constraint.get("validFrom"))


def _recency(dated: tuple[str, datetime | None]) -> tuple[tuple[int, ...], datetime]:
    """Return a sort key that puts a newer version, then a later time, last."""
    version, time = dated
    return _version_numbers(version), time or datetime.min.replace(tzinfo=UTC)


# What a failed request or an answer of another form raises.
_UNREADABLE = (
    RequestException,
    ConnectionError,
    ValueError,
    KeyError,
    TypeError,
    AttributeError,
)


def _read_latest[T](
    url: str,
    headers: dict[str, str],
    parse: Callable[[Answer], T],
    *,
    force_refresh: bool,
) -> tuple[list[T], Exception | None]:
    """Read a ``latest`` address, and say what is wrong with the answer.

    Args:
        url: The address.
        headers: Headers to send.
        parse: Turns an answer into the result, or raises one of `_UNREADABLE`.
        force_refresh: If True, read past the HTTP cache.

    Returns:
        The results, and the error that leaves them unconfirmed. Without an error
        the one result is the OECD's current answer. With one they are its
        answer, if it gave a readable one, then the HTTP cache's, however old.
    """
    found: list[T] = []
    problem: Exception | None = None
    try:
        try:
            answer = get_answer(
                url,
                headers=headers,
                force_refresh=force_refresh,
                newer_than=datetime.now(UTC) - _HTTP_CACHE_DAY,
            )
            if answer.from_cache and answer.status > 299:
                # The OECD may have published it since the failure was cached.
                answer = get_answer(url, headers=headers, force_refresh=True)
        except UnconfirmedAnswerError as error:
            problem = error
            answer = Answer.of(cast(Response, error.response))
        found.append(parse(answer))
    except _UNREADABLE as error:
        problem = error

    if problem is not None:
        with contextlib.suppress(*_UNREADABLE):
            answer = get_answer(
                url, headers=headers, force_refresh=False, only_if_cached=True
            )
            found.append(parse(answer))
    return found, problem


@dataclass(frozen=True)
class ConstraintLookup:
    """The actual content constraint read for a dataflow.

    Attributes:
        constraint: The constraint as the OECD's SDMX-JSON holds it, with its
            ``version``, ``validFrom`` and ``annotations``. ``None`` when none
            could be read.
        problem: Why a newer constraint may exist, or ``None`` when the OECD
            gave its current answer.
    """

    constraint: dict[str, Any] | None
    problem: str | None = None

    @property
    def confirmed(self) -> bool:
        """Whether the constraint is the OECD's current one."""
        return self.problem is None


def find_newest_constraint(
    dataflow_id: str, *, force_refresh: bool = False
) -> ConstraintLookup:
    """Find the actual content constraint of the newest version with data.

    Reads ``CR_A_{dataflow_id}/latest``, past the OECD's edge cache.

    The result is unconfirmed when the request fails, the answer holds no
    constraint, or the answer may be an old copy from the edge cache. It then
    holds the newer of that answer and the one in the HTTP cache, however old.
    These failures are returned, not raised.

    Args:
        dataflow_id: The SDMX dataflow identifier, e.g. ``DSD_CRS@DF_CRS``.
        force_refresh: If ``True``, read past the HTTP cache. Otherwise an answer
            up to a day old is used.

    Returns:
        ConstraintLookup: The constraint, and whether it is confirmed.
    """
    url = (
        f"{sdmx_rest_host(dataflow_id)}contentconstraint/{AGENCY_ID}"
        f"/CR_A_{dataflow_id}/{LATEST_PUBLISHED}"
    )

    def recency(constraint: dict[str, Any]) -> tuple[tuple[int, ...], datetime]:
        return _recency(_loaded_version(constraint, dataflow_id))

    def parse(answer: Answer) -> dict[str, Any]:
        if answer.status != 200:
            raise ValueError(f"{url} answered HTTP {answer.status}")
        loaded = [
            constraint
            for constraint in json.loads(answer.text)["data"]["contentConstraints"]
            if constraint.get("type") == "Actual"
            and _attached_versions(constraint, dataflow_id)
        ]
        if not loaded:
            raise ValueError(f"{url} names no dataflow version")
        return max(loaded, key=recency)

    found, problem = _read_latest(
        url, {"Accept": _CONSTRAINT_ACCEPT}, parse, force_refresh=force_refresh
    )
    return ConstraintLookup(
        max(found, key=recency, default=None),
        None if problem is None else repr(problem),
    )


def _loaded_data(
    dataflow_id: str,
    *,
    force_refresh: bool,
    held: DataflowStructure | None = None,
) -> tuple[tuple[str, datetime | None] | None, bool]:
    """Return the version with data, when it was loaded, and if that is confirmed.

    An unconfirmed result is logged. When *held*, the structure this process last
    resolved, has a data date, the result is at least as new as it. The version
    and date are ``None`` when no version is known to have data.
    """
    lookup = find_newest_constraint(dataflow_id, force_refresh=force_refresh)
    loaded = (
        None
        if lookup.constraint is None
        else _loaded_version(lookup.constraint, dataflow_id)
    )
    if not lookup.confirmed:
        known = [] if loaded is None else [loaded]
        if held is not None and held.data_loaded is not None:
            known.append((held.version, held.data_loaded))
        loaded = max(known, key=_recency, default=None)
        reading = (
            "the newest version published, which may have no data yet"
            if loaded is None
            else f"version {loaded[0]}, the last one known to have data"
        )
        logger.warning(
            f"Could not confirm which version of dataflow '{dataflow_id}' has data: "
            f"{lookup.problem}. Until it is confirmed, the latest version is {reading}."
        )
    return loaded, lookup.confirmed


def _local_name(element: ET.Element) -> str:
    """Return an element's tag without its XML namespace."""
    return element.tag.rpartition("}")[2]


def _find(parent: ET.Element, name: str, **attrib: str) -> ET.Element | None:
    """Return the first descendant with local name *name* and attributes *attrib*."""
    for element in parent.iter():
        if _local_name(element) == name and all(
            element.get(key) == value for key, value in attrib.items()
        ):
            return element
    return None


def _parse_dataflow_structure(xml_text: str, dataflow_id: str) -> DataflowStructure:
    """Read the dataflow version and its key dimensions from a metadata response.

    The dimensions come from the ``DimensionList`` of the data structure the
    dataflow's ``Structure/Ref`` names. ``Dimension`` elements elsewhere (for
    example inside ``AttributeRelationship``) refer to dimensions and are
    ignored.

    Args:
        xml_text: SDMX-ML 2.1 structure message.
        dataflow_id: The dataflow requested, used to find it and in errors.

    Returns:
        DataflowStructure: The dataflow version and ordered dimension IDs.

    Raises:
        ValueError: If the XML is malformed, or lacks the dataflow, its data
            structure, or key dimensions with ``id`` and ``position``.
    """
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as error:
        raise ValueError(
            f"Metadata response for dataflow '{dataflow_id}' is not valid XML."
        ) from error

    dataflow = _find(root, "Dataflow", id=dataflow_id)
    if dataflow is None or "version" not in dataflow.attrib:
        raise ValueError(
            f"Metadata response has no versioned dataflow '{dataflow_id}'."
        )
    version = dataflow.attrib["version"]

    structure = _find(dataflow, "Structure")
    ref = _find(structure, "Ref") if structure is not None else None
    if ref is None or "id" not in ref.attrib or "version" not in ref.attrib:
        raise ValueError(f"Dataflow '{dataflow_id}' {version} names no data structure.")

    dsd = _find(
        root, "DataStructure", id=ref.attrib["id"], version=ref.attrib["version"]
    )
    dimension_list = _find(dsd, "DimensionList") if dsd is not None else None
    if dimension_list is None:
        raise ValueError(
            f"Metadata response for dataflow '{dataflow_id}' {version} lacks the "
            f"dimensions of data structure '{ref.attrib['id']}' "
            f"{ref.attrib['version']}."
        )

    positioned: list[tuple[int, str]] = []
    for element in dimension_list:
        if _local_name(element) != "Dimension":
            continue
        if "id" not in element.attrib or "position" not in element.attrib:
            raise ValueError(
                f"Data structure '{ref.attrib['id']}' {ref.attrib['version']} of "
                f"dataflow '{dataflow_id}' has a dimension without an id or position."
            )
        positioned.append((int(element.attrib["position"]), element.attrib["id"]))

    if not positioned:
        raise ValueError(
            f"Data structure '{ref.attrib['id']}' {ref.attrib['version']} of "
            f"dataflow '{dataflow_id}' has no key dimensions."
        )

    return DataflowStructure(
        dataflow_id=dataflow_id,
        version=version,
        dimensions=tuple(dimension_id for _, dimension_id in sorted(positioned)),
    )


def _resolve(
    key: tuple[str, str | None],
    read: Callable[[bool], tuple[DataflowStructure, bool]],
    *,
    refresh: bool,
) -> DataflowStructure:
    """Return the structure cached under *key*, or *read* it and cache it.

    *read* takes whether to bypass the HTTP cache, and returns the structure
    and whether the OECD confirmed it. An unconfirmed one stands for five
    minutes, and the lookup after it bypasses the HTTP cache.
    """
    bypass_http_cache = refresh or _bypass_http_cache_until_resolved
    cached = _structure_cache.get(key)
    if cached is not None and not refresh:
        structure, expires_at, confirmed = cached
        if monotonic() < expires_at:
            return structure
        bypass_http_cache = not confirmed

    structure, confirmed = read(bypass_http_cache)
    lifetime = _TTL_SECONDS if confirmed else _UNCONFIRMED_TTL_SECONDS
    _structure_cache[key] = (structure, monotonic() + lifetime, confirmed)
    logger.info(
        f"Resolved dataflow '{key[0]}' {key[1] or 'latest'} to {structure.version}"
    )
    return structure


def _parse_metadata(
    answer: Answer, dataflow_id: str, version: str
) -> DataflowStructure:
    """Read the answer to a lookup of a dataflow *version*, or raise its error."""
    if answer.status == 404 and version != LATEST_PUBLISHED:
        raise ConnectionError(
            f"Dataflow '{dataflow_id}' has no version {version}. Omit "
            "dataflow_version to read the latest version."
        )
    if answer.status > 299:
        raise ConnectionError(
            f"Metadata endpoint returned HTTP {answer.status} for "
            f"dataflow '{dataflow_id}' version {version}: {answer.text[:200]}"
        )
    return _parse_dataflow_structure(answer.text, dataflow_id)


def _read_structure(
    dataflow_id: str, version: str, *, force_refresh: bool
) -> DataflowStructure:
    """Read an explicit *version* of a dataflow."""
    url = _build_metadata_url(dataflow_id, version)
    answer = get_answer(url, headers={}, force_refresh=force_refresh)
    if answer.from_cache and answer.status > 299:
        # The OECD may have published the version since the failure was cached.
        answer = get_answer(url, headers={}, force_refresh=True)
    return _parse_metadata(answer, dataflow_id, version)


def _read_listing(
    dataflow_id: str, *, force_refresh: bool, held: DataflowListing | None = None
) -> tuple[DataflowListing, bool]:
    """Read the newest version published, and say if the OECD confirmed it.

    An unconfirmed result is logged. It is the newest of the OECD's answer,
    *held*, which this process last resolved, and the HTTP cache's answer. It has
    the highest version, and of one version the answer the OECD made last.

    Raises:
        requests.RequestException, ConnectionError, ValueError: If the OECD's
            answer cannot be read and no earlier one is known.
    """

    def parse(answer: Answer) -> DataflowListing:
        structure = _parse_metadata(answer, dataflow_id, LATEST_PUBLISHED)
        return DataflowListing(
            structure.dataflow_id,
            structure.version,
            structure.dimensions,
            text=answer.text,
            made_at=answer.made_at,
        )

    found, problem = _read_latest(
        _build_metadata_url(dataflow_id, LATEST_PUBLISHED),
        {},
        parse,
        force_refresh=force_refresh,
    )
    if problem is None:
        return found[0], True
    if held is not None:
        found.append(held)
    if not found:
        raise problem
    newest = max(
        found, key=lambda listing: _recency((listing.version, listing.made_at))
    )
    logger.warning(
        f"Could not confirm the latest version of dataflow '{dataflow_id}': "
        f"{problem!r}. Until it is confirmed, the latest version is "
        f"{newest.version}, the newest one known."
    )
    return newest, False


def resolve_dataflow(
    dataflow_id: str, version: str | None = None, *, refresh: bool = False
) -> DataflowStructure:
    """Resolve the dataflow version a data query reads and its key dimensions.

    The latest version is the newest one with data. A version the OECD has
    published but not yet loaded is passed over until its data is there.

    Results are cached in-process by ``(dataflow_id, version)`` for one hour. The
    HTTP cache keeps the lookup of the version with data for one day and that of
    a version's structure for seven. When the OECD does not confirm which version
    has data, the last one known to have it is used, else the newest published,
    and the OECD is asked again after five minutes. Call
    :func:`clear_version_cache` to see a release published within the day.

    Args:
        dataflow_id: The SDMX dataflow identifier, e.g. ``DSD_DAC1@DF_DAC1``.
        version: The dataflow version to read, e.g. ``"1.5"``. ``None`` reads
            the latest version with data.
        refresh: If ``True``, skip the in-process cache and the HTTP cache and
            read the OECD's current answer, then store it.

    Returns:
        DataflowStructure: The resolved version, its dimension IDs in key
        position order and when its data was loaded.

    Raises:
        ConnectionError: If the metadata endpoint returns a non-2xx status,
            including a 404 for an explicit version the OECD does not publish.
        ValueError: If the response lacks the dataflow or its key dimensions.
    """

    key = (dataflow_id, version)

    def read(force_refresh: bool) -> tuple[DataflowStructure, bool]:
        held = _structure_cache[key][0] if key in _structure_cache else None
        loaded, confirmed = _loaded_data(
            dataflow_id, force_refresh=force_refresh, held=held
        )
        loaded_version, loaded_at = loaded or (None, None)
        wanted = version or loaded_version or LATEST_PUBLISHED
        if not confirmed and held is not None and held.version == wanted:
            structure = held
        elif wanted == LATEST_PUBLISHED:
            structure, listed = _read_listing(dataflow_id, force_refresh=force_refresh)
            confirmed = confirmed and listed
        else:
            # The structure of a version does not change, so when the OECD is not
            # answering, the HTTP cache's is as good.
            structure = _read_structure(
                dataflow_id, wanted, force_refresh=force_refresh and confirmed
            )
        if structure.version == loaded_version:
            structure = replace(structure, data_loaded=loaded_at)
        return structure, confirmed

    return _resolve(key, read, refresh=refresh)


def read_latest_listing(dataflow_id: str, *, refresh: bool = False) -> DataflowListing:
    """Read the newest version of a dataflow the OECD has published.

    Its annotations list the current bulk files. Its data may not be loaded for
    queries yet. :func:`resolve_dataflow` returns the version to query.

    The answer is cached in-process for one hour and in the HTTP cache for one
    day. When the OECD does not confirm it, the newest one known is returned with
    a warning, and the OECD is asked again after five minutes.

    Args:
        dataflow_id: The SDMX dataflow identifier, e.g. ``DSD_DAC1@DF_DAC1``.
        refresh: If ``True``, bypass the cached answers, as in
            :func:`resolve_dataflow`.

    Returns:
        DataflowListing: The version, its dimension IDs, and the text of the
        answer they were read from.

    Raises:
        ConnectionError: If the metadata endpoint returns a non-2xx status and
            no earlier answer is known.
        ValueError: If the response lacks the dataflow or its key dimensions and
            no earlier answer is known.
    """
    key = (dataflow_id, LATEST_PUBLISHED)

    def read(force_refresh: bool) -> tuple[DataflowStructure, bool]:
        held = _structure_cache[key][0] if key in _structure_cache else None
        return _read_listing(
            dataflow_id,
            force_refresh=force_refresh,
            held=cast(DataflowListing | None, held),
        )

    return cast(DataflowListing, _resolve(key, read, refresh=refresh))


def discover_latest_version(dataflow_id: str, *, refresh: bool = False) -> str:
    """Return the latest version of a dataflow the OECD has published.

    Arguments, caching and errors are those of :func:`read_latest_listing`.

    Returns:
        str: The latest version string, e.g. ``"1.7"``.
    """
    return read_latest_listing(dataflow_id, refresh=refresh).version


def clear_version_cache() -> None:
    """Clear the in-process dataflow cache and bypass HTTP-cached metadata.

    After the call, the next lookup of each dataflow and version reaches the
    OECD, whether or not this process resolved it before. Later lookups use
    the caches as usual. Call this to see a new dataflow version, or data the
    OECD has loaded, within the day.

    Example:
        >>> from oda_reader import clear_version_cache
        >>> clear_version_cache()
    """
    global _bypass_http_cache_until_resolved

    _structure_cache.clear()
    _bypass_http_cache_until_resolved = True
    logger.info("Version discovery cache cleared.")
