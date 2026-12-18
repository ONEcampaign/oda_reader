"""Dataflow resolution via the OECD SDMX metadata endpoint.

``{host}dataflow/OECD.DCD.FSD/{dataflow_id}/{version}?references=datastructure``
returns a dataflow's version and the data structure it references.
:func:`resolve_dataflow` reads both, so a caller knows which version it is
reading and the order of that version's key dimensions.

The OECD publishes a new dataflow version before it loads the version's data,
and until then a data query for it answers 404. The dataflow's "actual"
content constraint, ``{host}contentconstraint/OECD.DCD.FSD/CR_A_{dataflow_id}
/latest``, names the dataflow version that has data and says when that data was
loaded. A data query reads that version. When the constraint cannot be read, it
reads the last version known to have data, else the ``latest`` dataflow. Bulk files are listed in the
annotations of the ``latest`` dataflow, whether or not its data is loaded.

HTTP calls are made through the project's shared requests-cache session and
are subject to the global rate limiter — both sourced from _http_primitives
to avoid a circular import with common.py.
"""

import contextlib
import json
import logging
import xml.etree.ElementTree as ET
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from time import monotonic

from requests import RequestException

from oda_reader._http_primitives import get_response_text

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


_CONSTRAINT_ACCEPT = "application/vnd.sdmx.structure+json;version=1.0"

# The version the OECD resolves to the newest one published.
LATEST_PUBLISHED = "latest"

# A lookup is repeated after a day, matching the HTTP cache expiry of the latest
# version, so a long-lived process sees a new release or newly loaded data.
_TTL_SECONDS = 86400

# How long a lookup stands when the OECD's answer did not say which version has
# data.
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


def _read_constraint(
    dataflow_id: str, *, force_refresh: bool = False, newer_than: datetime | None = None
) -> tuple[str, datetime | None]:
    """Return the version of a dataflow that has data and when it was loaded.

    Reads the dataflow URN the actual content constraint is attached to, such
    as ``...Dataflow=OECD.DCD.FSD:DSD_CRS@DF_CRS(1.7)``, and its ``validFrom``.

    Raises:
        requests.RequestException: If the request fails.
        ValueError: If the OECD answers with an error or names no version.
    """
    status_code, text, _ = get_response_text(
        f"{sdmx_rest_host(dataflow_id)}contentconstraint/{AGENCY_ID}"
        f"/CR_A_{dataflow_id}/latest",
        headers={"Accept": _CONSTRAINT_ACCEPT},
        force_refresh=force_refresh,
        newer_than=newer_than,
    )
    if status_code != 200:
        raise ValueError(f"HTTP {status_code}")
    urn_prefix = f"Dataflow={AGENCY_ID}:{dataflow_id}("
    loaded = [
        (
            urn.partition(urn_prefix)[2].removesuffix(")"),
            _utc(constraint.get("validFrom")),
        )
        for constraint in json.loads(text)["data"]["contentConstraints"]
        if constraint.get("type") == "Actual"
        for urn in constraint["constraintAttachment"]["dataflows"]
        if urn_prefix in urn
    ]
    if not loaded:
        raise ValueError("the content constraint names no version")
    return max(loaded, key=lambda item: [int(part) for part in item[0].split(".")])


def _loaded_data(
    dataflow_id: str, *, force_refresh: bool
) -> tuple[tuple[str, datetime | None] | None, bool]:
    """Return what `_read_constraint` reads, and whether the OECD confirmed it.

    When the OECD does not answer, the last answer cached is returned, however
    old, or ``None`` without one. Either is unconfirmed, and logged.
    """
    unreadable = (RequestException, ValueError, KeyError, TypeError, AttributeError)
    a_day_ago = datetime.now(UTC) - timedelta(seconds=_TTL_SECONDS)
    try:
        loaded = _read_constraint(
            dataflow_id, force_refresh=force_refresh, newer_than=a_day_ago
        )
    except unreadable as error:
        problem = repr(error)
    else:
        return loaded, True

    last_known = None
    with contextlib.suppress(*unreadable):
        last_known = _read_constraint(dataflow_id)
    reading = (
        "the newest version published, which may have no data yet"
        if last_known is None
        else f"version {last_known[0]}, the last one known to have data"
    )
    logger.warning(
        f"Could not read which version of dataflow '{dataflow_id}' has data: "
        f"{problem}. Until it can be read, the latest version is {reading}."
    )
    return last_known, False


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


def _read_structure(
    dataflow_id: str, version: str, *, force_refresh: bool
) -> DataflowStructure:
    """Read a dataflow *version*, or ``"latest"`` for the newest one published."""
    url = _build_metadata_url(dataflow_id, version)
    status_code, text, from_cache = get_response_text(
        url, headers={}, force_refresh=force_refresh
    )
    if from_cache and status_code > 299:
        # The OECD may have published the version since the failure was cached.
        status_code, text, _ = get_response_text(url, headers={}, force_refresh=True)

    if status_code == 404 and version != LATEST_PUBLISHED:
        raise ConnectionError(
            f"Dataflow '{dataflow_id}' has no version {version}. Omit "
            "dataflow_version to read the latest version."
        )
    if status_code > 299:
        raise ConnectionError(
            f"Metadata endpoint returned HTTP {status_code} for "
            f"dataflow '{dataflow_id}' version {version}: {text[:200]}"
        )
    return _parse_dataflow_structure(text, dataflow_id)


def resolve_dataflow(
    dataflow_id: str, version: str | None = None, *, refresh: bool = False
) -> DataflowStructure:
    """Resolve the dataflow version a data query reads and its key dimensions.

    The latest version is the newest one with data. A version the OECD has
    published but not yet loaded is passed over until its data is there.

    Results are cached in-process by ``(dataflow_id, version)`` for one day. The
    HTTP cache keeps the lookup of the version with data for one day and that of
    a version's structure for seven. When the OECD does not say which version
    has data, the last one known to have it is used, else the newest published,
    and the OECD is asked again after five minutes. Call :func:`clear_version_cache` to see a release
    published within the day.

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

    def read(force_refresh: bool) -> tuple[DataflowStructure, bool]:
        loaded, confirmed = _loaded_data(dataflow_id, force_refresh=force_refresh)
        loaded_version, loaded_at = loaded or (None, None)
        structure = _read_structure(
            dataflow_id,
            version or loaded_version or LATEST_PUBLISHED,
            force_refresh=force_refresh,
        )
        if structure.version == loaded_version:
            structure = replace(structure, data_loaded=loaded_at)
        return structure, confirmed

    return _resolve((dataflow_id, version), read, refresh=refresh)


def discover_latest_version(dataflow_id: str, *, refresh: bool = False) -> str:
    """Return the latest version of a dataflow the OECD has published.

    The annotations of this version list the current bulk files. Its data may
    not be loaded for queries yet. :func:`resolve_dataflow` returns the version
    to query.

    Args:
        dataflow_id: The SDMX dataflow identifier, e.g. ``DSD_DAC1@DF_DAC1``.
        refresh: If ``True``, bypass the cached latest version, as in
            :func:`resolve_dataflow`.

    Returns:
        str: The latest version string, e.g. ``"1.7"``.

    Raises:
        ConnectionError: If the metadata endpoint returns a non-2xx status.
        ValueError: If the response lacks the dataflow or its key dimensions.
    """

    def read(force_refresh: bool) -> tuple[DataflowStructure, bool]:
        structure = _read_structure(
            dataflow_id, LATEST_PUBLISHED, force_refresh=force_refresh
        )
        return structure, True

    return _resolve((dataflow_id, LATEST_PUBLISHED), read, refresh=refresh).version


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
