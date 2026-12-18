"""Shared HTTP primitives used by both common.py and version_discovery.py.

This module exists to break the circular import that would arise if
version_discovery.py imported from common.py while common.py imports
discover_latest_version from version_discovery.py.

This module must not import from common.py or version_discovery.py to avoid
circular imports.
"""

import logging
import re
import time
from collections import deque
from collections.abc import Callable
from datetime import datetime
from importlib.metadata import version
from typing import Any, cast
from urllib.parse import urljoin, urlsplit

import requests
import requests_cache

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
        return super().send(request, **kwargs)


class _HttpSession(requests_cache.CachedSession, _NetworkSession):
    """A cached session that sends nothing for an ``only_if_cached`` request."""


# Global HTTP cache session (initialized lazily)
_HTTP_SESSION: requests_cache.CachedSession | None = None
_CACHE_ENABLED: bool = True

# A latest-version lookup must see a new dataflow release within a day. A content
# constraint says when its version's data was loaded, which changes when the OECD
# loads it again, and its 404 ends when the OECD first loads the version. A
# dataflow's explicit version never changes, so it keeps the 7-day default.
_LATEST_DATAFLOW_URL = re.compile(
    r"/rest/dataflow/OECD\.DCD\.FSD/[^/?]+/latest\?references=datastructure$"
    r"|/rest/contentconstraint/OECD\.DCD\.FSD/[^/?]+/[^/?]+$"
)

# The constraint that names the version with data.
_LATEST_CONSTRAINT_URL = re.compile(
    r"/rest/contentconstraint/OECD\.DCD\.FSD/[^/?]+/latest$"
)

# The 404 body of a data query on a dataflow version whose data the OECD has not
# loaded yet. It ends when the data arrives, so it is never cached.
NO_DATA_LOADED = "doesn't contain a mapping set"


def _is_cacheable(response: requests.Response) -> bool:
    """False for a 404 that must not outlast the OECD loading a dataflow's data.

    Such a 404 answers a data query on a version with no data yet, or a lookup
    of the ``latest`` content constraint. The 404 of a numbered constraint is
    cached for a day, so a search for a newer version runs once a day.
    """
    return response.status_code != 404 or not (
        _LATEST_CONSTRAINT_URL.search(response.url or "")
        or NO_DATA_LOADED in response.text
    )


def _get_http_session() -> requests_cache.CachedSession:
    """Get or create the global HTTP cache session.

    Responses are cached for 7 days (604800 seconds), except latest-version
    dataflow lookups and content constraints, which expire after 1 day.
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
            urls_expire_after={_LATEST_DATAFLOW_URL: 86400},  # 1 day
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
    """GET *url* from the HTTP cache, or with one rate-limited request.

    An entry created before *newer_than* is fetched again, and a failed fetch
    raises instead of falling back to it. An entry that has only expired is the
    fallback.
    """
    if not force_refresh:
        cached = _read_cached(url, headers, **kwargs)
        if cached is not None:
            outdated = newer_than is not None and cached.created_at < newer_than
            if not outdated and not cached.is_expired:
                return cached
            force_refresh = outdated
    API_RATE_LIMITER.wait()
    return _get_http_session().get(
        url, headers=headers, force_refresh=force_refresh, **kwargs
    )


def _get_uncached(url: str, **kwargs: Any) -> requests.Response:
    """GET *url* with one rate-limited request."""
    API_RATE_LIMITER.wait()
    return requests.get(url, **kwargs)


def _get_response(
    url: str, headers: dict, **cache_options: Any
) -> tuple[requests.Response, bool]:
    """GET *url*, and say whether the response came from the HTTP cache.

    *cache_options* are those of `_get_through_cache`.
    """
    if not _CACHE_ENABLED:
        logger.info(f"Fetching data from API (cache disabled): {url}")
        return _get_same_origin(_get_uncached, url, headers), False

    response = _get_same_origin(_get_through_cache, url, headers, **cache_options)
    from_cache = getattr(response, "from_cache", False)
    if from_cache:
        logger.info(f"Loading data from HTTP cache: {url}")
    else:
        logger.info(f"Fetching data from API: {url}")
    return response, from_cache


def get_response_text(
    url: str,
    headers: dict,
    *,
    force_refresh: bool = False,
    newer_than: datetime | None = None,
    only_if_cached: bool = False,
) -> tuple[int, str, bool]:
    """GET request returning status code, text content, and cache hit status.

    The answer comes from the HTTP cache when it holds one. Each request sent
    takes a slot of the global rate limiter.

    Args:
        url: The URL to fetch.
        headers: Headers to include in the request.
        force_refresh: If True, bypass any cached response for this URL and
            always hit the network, overwriting the cache entry with the
            fresh response. Used to recover from a stale cached response
            that keeps pointing at a dead resource between the cache's
            normal expiry.
        newer_than: If given, a response cached before this time is fetched
            again.
        only_if_cached: If True, send no request. The answer is the cached
            response, however old, or status 504 without one.

    Returns:
        tuple[int, str, bool]: Status code, text content, and whether from cache.

    Raises:
        requests.RequestException: If a response older than *newer_than* cannot
            be fetched again.
    """
    if only_if_cached:
        cached = _read_cached(url, headers) if _CACHE_ENABLED else None
        if cached is None:
            return 504, "", False
        return cached.status_code, cached.text, True

    response, from_cache = _get_response(
        url, headers, force_refresh=force_refresh, newer_than=newer_than
    )
    return cast(int, response.status_code), response.text, from_cache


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
