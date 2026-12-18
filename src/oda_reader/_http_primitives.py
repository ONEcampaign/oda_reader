"""Shared HTTP primitives used by both common.py and version_discovery.py.

This module exists to break the circular import that would arise if
version_discovery.py imported from common.py while common.py imports
discover_latest_version from version_discovery.py.

This module must not import from common.py or version_discovery.py to avoid
circular imports.
"""

import copy
import logging
import re
import time
from collections import deque
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
from typing import Any, NamedTuple, cast
from urllib.parse import urljoin, urlsplit

import requests
import requests_cache
from requests_cache.cache_keys import create_key

from oda_reader._cache.config import get_http_cache_path

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Same-origin redirect following
# ---------------------------------------------------------------------------

# `requests` follows redirects transparently by default, so a compromised or
# misbehaving server could hand a request off to an arbitrary off-origin
# host without anything here noticing. `get_response_text`/
# `get_response_content` are used against many different hosts (OECD's SDMX
# API, the AidData Excel download, ...), so there's no single host
# allowlist to check against here the way download_tools.py's bulk-file
# fetch has -- same-origin is the invariant that holds for all of them.
_MAX_REDIRECT_HOPS = 5


def _same_origin(url: str, *, reference: str) -> bool:
    """True if *url* shares scheme and host with *reference*."""
    a, b = urlsplit(url), urlsplit(reference)
    return (a.scheme, a.netloc) == (b.scheme, b.netloc)


def _get_same_origin(
    getter: Callable[..., requests.Response],
    url: str,
    headers: dict,
    **kwargs: object,
) -> requests.Response:
    """GET *url* via *getter*, following only same-origin redirects.

    *getter* is a bound `session.get` or the module-level `requests.get`,
    called with `allow_redirects=False` so every hop can be checked before
    being followed -- otherwise a same-host URL that server-side-redirects
    to a different host would be followed silently. A cross-origin
    redirect, or a same-origin chain that exceeds `_MAX_REDIRECT_HOPS`, is
    returned as-is, unfollowed; callers already treat a 3xx status like any
    other non-2xx response, so no separate error path is needed here.

    Args:
        getter: `session.get` or `requests.get`.
        url: The URL to fetch.
        headers: Headers to send with every hop.
        **kwargs: Extra keyword arguments passed through to every hop (e.g.
            `force_refresh` for a `CachedSession`).

    Returns:
        requests.Response: The terminal response -- either non-redirect, or
            an unfollowed redirect that failed the same-origin/hop-cap check.
    """
    origin = url
    for hop in range(_MAX_REDIRECT_HOPS + 1):
        response = getter(url, headers=headers, allow_redirects=False, **kwargs)
        status = response.status_code
        if status is None or not (300 <= status < 400):
            return response
        location = response.headers.get("Location")
        if not location or hop == _MAX_REDIRECT_HOPS:
            return response
        target = urljoin(url, location)
        if not _same_origin(target, reference=origin):
            return response
        url = target
    return response  # pragma: no cover -- loop above always returns first


# ---------------------------------------------------------------------------
# Rate limiter
# ---------------------------------------------------------------------------


class RateLimiter:
    """Simple blocking rate limiter.

    Parameters correspond to the maximum number of calls allowed within
    ``period`` seconds. ``wait`` pauses execution when the limit has been
    reached.
    """

    def __init__(self, max_calls: int = 20, period: float = 60.0) -> None:
        self.max_calls = max_calls
        self.period = period
        self._calls: deque[float] = deque()

    def wait(self) -> None:
        """Block until a new call is allowed."""
        now = time.monotonic()
        while self._calls and now - self._calls[0] >= self.period:
            self._calls.popleft()
        if len(self._calls) >= self.max_calls:
            sleep_for = self.period - (now - self._calls[0])
            time.sleep(max(sleep_for, 0))
            self._calls.popleft()
        self._calls.append(time.monotonic())


API_RATE_LIMITER = RateLimiter()

# ---------------------------------------------------------------------------
# Bulk-download headers and session
# ---------------------------------------------------------------------------

USER_AGENT = (
    f"oda-reader/{version('oda_reader')} (+https://github.com/ONEcampaign/oda_reader)"
)

# Headers for requests to OECD's bulk-file host. The client names itself in
# User-Agent. webfs-dcd.oecd.org's Cloudflare front end challenges a request
# that carries no navigation hint, so it also sends Upgrade-Insecure-Requests.
DEFAULT_HEADERS: dict[str, str] = {
    "User-Agent": USER_AGENT,
    "Upgrade-Insecure-Requests": "1",
}

# A plain (uncached) session for streaming bulk-download bodies, distinct
# from the CachedSession below: a 1+ GB body must never enter the HTTP
# cache. Reusing one Session still buys connection-pooling across the retry
# attempts in download_tools._stream_to_file. It intentionally does not
# carry a __cf_bm cookie over from the annotation fetch -- that cookie is
# host-scoped, the annotation fetch hits sdmx.oecd.org through the
# CachedSession below while this hits webfs-dcd.oecd.org, and there was
# never a cross-host cookie dependency to preserve.
_BULK_STREAM_SESSION: requests.Session | None = None


def _get_bulk_stream_session() -> requests.Session:
    """Get or create the module-level plain session used for bulk file streams."""
    global _BULK_STREAM_SESSION
    if _BULK_STREAM_SESSION is None:
        _BULK_STREAM_SESSION = requests.Session()
    return _BULK_STREAM_SESSION


# ---------------------------------------------------------------------------
# Addresses the OECD's edge caches hold no old copy for
# ---------------------------------------------------------------------------

# Edge caches in front of the OECD's servers answer by address, and can hold an
# answer for 30 days. Two addresses keep their form when the answer changes.
# They name the newest dataflow published and the constraint that names the
# version with data.
_LATEST_STRUCTURE_URL = re.compile(
    r"/rest/(?:dataflow|contentconstraint)/OECD\.DCD\.FSD/[^/?]+"
    r"(?=/latest(?:\?references=datastructure)?$)"
)

# The second id `_address_past_edge` adds.
_STAMP_ID = re.compile(r"\+T\d{10}(?P<to_the_second>\d{4})?(?=/latest)")

# An address stamped with the hour is used for an hour, so an older answer means
# the stamp no longer gets past the edge cache.
_MAX_EDGE_AGE_SECONDS = 7200

# The same for an address stamped with the second, which is used once.
_MAX_EDGE_AGE_TO_THE_SECOND_SECONDS = 60


class UnconfirmedAnswerError(requests.RequestException):
    """The OECD answered, but possibly with an old copy from an edge cache.

    ``response`` holds the answer. The HTTP cache does not store it, so a
    confirmed answer stored earlier is still there.
    """


def _utc_now() -> datetime:
    """The current time. Tests replace it."""
    return datetime.now(UTC)


def edge_stamp(*, to_the_second: bool = False) -> str:
    """Return the UTC time as digits, to make an address the edge has no copy for.

    Args:
        to_the_second: If True, the stamp changes every second, so the request
            reaches the OECD. Otherwise it changes every hour, and users who ask
            within the hour share the edge's copy.
    """
    return _utc_now().strftime("%Y%m%d%H%M%S" if to_the_second else "%Y%m%d%H")


def _address_past_edge(url: str, *, to_the_second: bool) -> str:
    """Return the address to send for *url*, stamped if it names a latest structure.

    The stamp is a second id, ``T<time>``, joined to the first by ``+``. The OECD
    leaves out of its answer an id it does not have. Any other URL is returned
    unchanged.
    """
    if match := _LATEST_STRUCTURE_URL.search(url):
        stamp = edge_stamp(to_the_second=to_the_second)
        return f"{url[: match.end()]}+T{stamp}{url[match.end() :]}"
    return url


def _plain_address(address: str) -> str:
    """Return *address* without the stamp `_address_past_edge` adds."""
    return _STAMP_ID.sub("", address)


def _edge_age(response: requests.Response) -> int:
    """Seconds the answer had spent in an edge cache when it was received."""
    age = response.headers.get("Age", "")
    return int(age) if age.isdecimal() else 0


def _made_at(response: requests.Response) -> datetime:
    """When the OECD made an answer, which is the time received less its edge age."""
    received = getattr(response, "created_at", None) or datetime.now(UTC)
    return received - timedelta(seconds=_edge_age(response))


def _refuse_made_before(newer_than: datetime | None) -> dict[str, Any]:
    """Return the request arguments that refuse an answer made before *newer_than*.

    They hold a hook that raises `UnconfirmedAnswerError` as the answer arrives,
    before the HTTP cache can store it.
    """
    if newer_than is None:
        return {}

    def refuse(response: requests.Response, **_kwargs: Any) -> None:
        made_at = _made_at(response)
        if made_at < newer_than:
            _ = response.content  # read before the connection closes
            raise UnconfirmedAnswerError(
                f"{response.url}: the OECD's edge cache answered with a copy made at "
                f"{made_at:%Y-%m-%d %H:%M} UTC, before {newer_than:%Y-%m-%d %H:%M} UTC",
                response=response,
            )

    return {"hooks": {"response": refuse}}


def _send_past_edge(
    address: str, send: Callable[[str], requests.Response]
) -> requests.Response:
    """Send a request for *address*, and for the plain one if its stamp is refused.

    The response or error from a stamped address carries the plain URL, which is
    the one to log and to store.

    Args:
        address: The address, stamped or not.
        send: Sends a request for the address it is given.

    Raises:
        UnconfirmedAnswerError: If the answer may be an old copy.
    """
    stamp = _STAMP_ID.search(address)
    if stamp is None:
        return send(address)
    url = _plain_address(address)
    max_age = (
        _MAX_EDGE_AGE_TO_THE_SECOND_SECONDS
        if stamp["to_the_second"]
        else _MAX_EDGE_AGE_SECONDS
    )

    try:
        response = send(address)
    except requests.RequestException as error:
        error.args = (_plain_address(str(error)),)
        raise
    problem = None
    if response.status_code in (400, 404):
        status = response.status_code
        API_RATE_LIMITER.wait()
        response = send(url)
        if response.status_code == 200:
            problem = (
                f"the OECD answered HTTP {status} to the address that avoids its "
                "edge cache, and the answer to the plain address can be 30 days old"
            )
    elif response.status_code == 200 and _edge_age(response) > max_age:
        problem = (
            f"the OECD's edge cache answered with a copy {_edge_age(response)} "
            "seconds old"
        )
    response.url = url
    cast(Any, response.request).url = url
    if problem is not None:
        raise UnconfirmedAnswerError(f"{url}: {problem}", response=response)
    return response


# ---------------------------------------------------------------------------
# HTTP cache session
# ---------------------------------------------------------------------------


class _NotCachedError(requests.RequestException):
    """A request that may only be answered from the cache has no answer there."""


class _NetworkSession(requests.Session):
    """The session a `_HttpSession` sends through when its cache has no answer."""

    def send(
        self, request: requests.PreparedRequest, **kwargs: Any
    ) -> requests.Response:
        # requests-cache sends an `only_if_cached` request when the entry it
        # holds was stored for other values of the headers named in `Vary`.
        if "only-if-cached" in (request.headers or {}).get("Cache-Control", ""):
            raise _NotCachedError(request=request)

        def send(address: str) -> requests.Response:
            sent = request.copy()
            sent.url = address
            return super(_NetworkSession, self).send(sent, **kwargs)

        return _send_past_edge(request.url or "", send)


class _HttpSession(requests_cache.CachedSession, _NetworkSession):
    """A cached session that sends nothing for an ``only_if_cached`` request."""


# Global HTTP cache session (initialized lazily)
_HTTP_SESSION: requests_cache.CachedSession | None = None
_CACHE_ENABLED: bool = True

# The 404 body of a data query on a dataflow version whose data the OECD has not
# loaded yet. It ends when the data arrives, so it is never cached.
NO_DATA_LOADED = "doesn't contain a mapping set"


def _cache_key(request: Any, **kwargs: Any) -> str:
    """Return the cache key of *request*'s plain address, whatever its stamp."""
    if _STAMP_ID.search(request.url or ""):
        request = copy.copy(request)
        request.url = _plain_address(request.url)
    return create_key(request, **kwargs)


def _is_cacheable(response: requests.Response) -> bool:
    """False for a 404 that must not outlast the OECD loading a dataflow's data.

    Such a 404 answers a data query on a version with no data yet, or a lookup
    of the ``latest`` content constraint.
    """
    url = response.url or ""
    return response.status_code != 404 or not (
        ("/contentconstraint/" in url and _LATEST_STRUCTURE_URL.search(url))
        or NO_DATA_LOADED in response.text
    )


def _get_http_session() -> requests_cache.CachedSession:
    """Get or create the global HTTP cache session.

    Responses are cached for 7 days (604800 seconds), except lookups of the
    latest dataflow and content constraint, which expire after 1 day.
    Uses filesystem backend to handle large responses (>2GB).

    Returns:
        CachedSession: requests-cache session with 7-day expiration.
    """
    global _HTTP_SESSION

    if _HTTP_SESSION is None:
        cache_path = str(get_http_cache_path())

        _HTTP_SESSION = _HttpSession(
            cache_name=cache_path,
            backend="filesystem",
            expire_after=604800,  # 7 days
            urls_expire_after={_LATEST_STRUCTURE_URL: 86400},  # 1 day
            key_fn=_cache_key,
            allowable_codes=(200, 404),  # SDMX answers a query with no data with 404
            filter_fn=_is_cacheable,
            stale_if_error=True,  # Use stale cache if API errors
        )

    return _HTTP_SESSION


def _read_cached(
    url: str, headers: dict, **kwargs: Any
) -> requests_cache.CachedResponse | None:
    """Return the cached response to a GET of *url*, however old, or ``None``."""
    try:
        response = _get_http_session().get(
            url, headers=headers, only_if_cached=True, **kwargs
        )
    except _NotCachedError:
        return None
    if response.status_code == 504:
        return None
    return cast(requests_cache.CachedResponse, response)


def _get_through_cache(
    url: str,
    *,
    headers: dict,
    force_refresh: bool = False,
    newer_than: datetime | None = None,
    **kwargs: Any,
) -> requests.Response:
    """GET *url* from the HTTP cache, or from the OECD past its edge cache.

    An entry made before *newer_than* (`_made_at`) is fetched again, and a failed
    fetch raises instead of falling back to it. The same holds for an expired
    entry of a latest structure, or one that was already old when the edge served
    it. Any other entry that has expired is the fallback.

    An answer from the network made before *newer_than* is not stored. It raises
    `UnconfirmedAnswerError`, unless there is a fallback. An answer to a stamped
    address is judged by `_send_past_edge` alone.

    Each request sent takes a slot of the rate limiter.
    """
    address = _address_past_edge(url, to_the_second=force_refresh)
    if not force_refresh:
        cached = _read_cached(url, headers, **kwargs)
        if cached is not None:
            outdated = newer_than is not None and _made_at(cached) < newer_than
            if address != url:
                # `stale_if_error` would hide that the answer is unconfirmed.
                outdated |= (
                    cached.is_expired or _edge_age(cached) > _MAX_EDGE_AGE_SECONDS
                )
            if not outdated and not cached.is_expired:
                return cached
            force_refresh = outdated
    if address == url:
        kwargs |= _refuse_made_before(newer_than)
    API_RATE_LIMITER.wait()
    return _get_http_session().get(
        address, headers=headers, force_refresh=force_refresh, **kwargs
    )


def _get_uncached(
    url: str,
    *,
    force_refresh: bool = False,
    newer_than: datetime | None = None,
    **kwargs: Any,
) -> requests.Response:
    """GET *url* past the OECD's edge cache, without the HTTP cache.

    An answer made before *newer_than* raises, as in `_get_through_cache`.
    """
    address = _address_past_edge(url, to_the_second=force_refresh)
    if address == url:
        kwargs |= _refuse_made_before(newer_than)
    API_RATE_LIMITER.wait()
    return _send_past_edge(
        address,
        lambda address: requests.get(address, **kwargs),
    )


def _get_response(
    url: str,
    headers: dict,
    *,
    force_refresh: bool = False,
    newer_than: datetime | None = None,
) -> tuple[requests.Response, bool]:
    """GET *url*, and say whether the response came from the HTTP cache.

    *force_refresh* and *newer_than* are those of `_get_through_cache`.
    """
    if not _CACHE_ENABLED:
        logger.info(f"Fetching data from API (cache disabled): {url}")
        response = _get_same_origin(
            _get_uncached,
            url,
            headers,
            force_refresh=force_refresh,
            newer_than=newer_than,
        )
        return response, False

    response = _get_same_origin(
        _get_through_cache,
        url,
        headers,
        force_refresh=force_refresh,
        newer_than=newer_than,
    )
    from_cache = getattr(response, "from_cache", False)
    if from_cache:
        logger.info(f"Loading data from HTTP cache: {url}")
    else:
        logger.info(f"Fetching data from API: {url}")
    return response, from_cache


class Answer(NamedTuple):
    """An answer of the OECD's.

    Attributes:
        status: The HTTP status code.
        text: The body.
        from_cache: Whether it came from the HTTP cache.
        made_at: When the OECD made it (`_made_at`).
    """

    status: int
    text: str
    from_cache: bool
    made_at: datetime

    @classmethod
    def of(cls, response: requests.Response, *, from_cache: bool = False) -> "Answer":
        """Read the answer from *response*."""
        return cls(
            cast(int, response.status_code),
            response.text,
            from_cache,
            _made_at(response),
        )


def get_answer(
    url: str,
    headers: dict,
    *,
    force_refresh: bool = False,
    newer_than: datetime | None = None,
    only_if_cached: bool = False,
) -> Answer:
    """GET request returning the answer and when the OECD made it.

    The answer comes from the HTTP cache when it holds one. Each request sent
    takes a slot of the global rate limiter. A request for the latest version of
    a dataflow or its content constraint goes to an address the OECD's edge
    cache holds no old copy for. *url* is the plain address, which keys the HTTP
    cache and appears in logs.

    Args:
        url: The URL to fetch.
        headers: Headers to include in the request.
        force_refresh: If True, bypass any cached response for this URL and
            always hit the network, overwriting the cache entry with the
            fresh response. Used to recover from a stale cached response
            that keeps pointing at a dead resource between the cache's
            normal expiry.
        newer_than: If given, a cached response the OECD made before this time
            is fetched again, and one its edge cache still holds is refused.
            The response's ``Age`` header says how long the edge held it.
        only_if_cached: If True, send no request. The answer is the cached
            response, however old, or status 504 without one.

    Returns:
        Answer: The answer.

    Raises:
        UnconfirmedAnswerError: If the answer is older than *newer_than*, or
            *url* names a latest structure and the answer may be an old copy. It
            carries the answer, which is not cached.
        requests.RequestException: If a response older than *newer_than* cannot
            be fetched again.
    """
    if only_if_cached:
        cached = _read_cached(url, headers) if _CACHE_ENABLED else None
        if cached is None:
            return Answer(504, "", False, datetime.now(UTC))
        return Answer.of(cached, from_cache=True)

    response, from_cache = _get_response(
        url, headers, force_refresh=force_refresh, newer_than=newer_than
    )
    return Answer.of(response, from_cache=from_cache)


def get_response_text(
    url: str,
    headers: dict,
    *,
    force_refresh: bool = False,
    newer_than: datetime | None = None,
) -> tuple[int, str, bool]:
    """GET request returning status code, text content, and cache hit status.

    Arguments, caching and errors are those of `get_answer`.

    Returns:
        tuple[int, str, bool]: Status code, text content, and whether from cache.
    """
    answer = get_answer(
        url, headers, force_refresh=force_refresh, newer_than=newer_than
    )
    return answer.status, answer.text, answer.from_cache


def get_response_content(url: str, headers: dict) -> tuple[int, bytes, bool]:
    """GET request returning status code, raw content, and cache hit status.

    The answer comes from the HTTP cache when it holds one. Each request sent
    takes a slot of the global rate limiter.

    Args:
        url: The URL to fetch.
        headers: Headers to include in the request.

    Returns:
        tuple[int, bytes, bool]: Status code, content bytes, and whether from cache.
    """
    response, from_cache = _get_response(url, headers)
    return cast(int, response.status_code), response.content, from_cache
