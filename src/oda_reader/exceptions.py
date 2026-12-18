"""Typed exceptions for the oda_reader boundary contract."""

import os
import re
import typing
import zipfile
import zlib
from html.parser import HTMLParser
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

import pyarrow.parquet as pq

BULK_PAYLOAD_CORRUPT_HINT = (
    "Call the bulk_download function again to refetch (the corrupt entry "
    "has been removed), run oda_data.cache.clear('raw') to wipe the raw "
    "cache, or call with use_raw_cache=False to bypass."
)

_HTTP_BODY_PREVIEW = 500
_CODELIST_BODY_PREVIEW = 64 * 1024  # bytes


class BulkPayloadCorruptError(Exception):
    """Raised when a downloaded bulk payload fails integrity validation.

    Attributes:
        path: The path of the payload that failed. It has already been
            removed from disk by the time this exception is raised. A fresh
            download that fails leaves the cached copy it was meant to
            replace in place; a cached copy that fails at read time is
            removed from the cache.
        reason: A short human-readable description of which check failed
            (e.g. "is_zipfile() returned False",
            "testzip() reported member 'crs.parquet'").
    """

    def __init__(self, path: Path, *, reason: str) -> None:
        self.path: Path = path
        self.reason: str = reason
        super().__init__(
            f"Bulk payload {path} failed integrity validation ({reason}) "
            f"and was removed. "
            f"{BULK_PAYLOAD_CORRUPT_HINT}"
        )


class BulkDownloadHTTPError(ConnectionError):
    """Raised for a non-2xx response or a Cloudflare challenge response.

    Subclasses ``ConnectionError`` for backward compatibility with callers
    that catch the previous untyped exception.

    Attributes:
        status_code: The HTTP status code returned by the server.
        url: The URL that was requested.
        body: A truncated preview of the response body (max 500 chars).
        retry_after: Seconds the server asked the client to wait, from the
            response's ``Retry-After`` header, or ``None`` when it sent none.
    """

    def __init__(
        self,
        *,
        status_code: int,
        url: str,
        body: str,
        retry_after: float | None = None,
    ) -> None:
        self.status_code = status_code
        self.url = url
        self.body = body[:_HTTP_BODY_PREVIEW]
        self.retry_after = retry_after
        super().__init__(f"HTTP {status_code} from {url}: {self.body}")


class BulkDownloadChallengeError(BulkDownloadHTTPError):
    """Raised when Cloudflare requires an interactive challenge for a bulk file.

    Cloudflare can attach the challenge marker to a response with any status,
    including 2xx. Inspect ``status_code`` alongside this exception type.

    A browser clears the challenge. The message names the file to download
    and prints the ``register_bulk_file`` call that puts it in the cache.

    Attributes:
        cf_ray: The Cloudflare Ray ID supplied by the response, when present.
            OECD support can use it to investigate the request.
        filename: The file name a browser saves the download under, taken
            from the last segment of ``url``.
        dataset: The ``register_bulk_file`` dataset name for ``url``, when
            the download came from a named bulk reader such as
            ``bulk_download_crs``. ``None`` otherwise.
        version: The file host's version token (ETag, else Last-Modified)
            read just before the download, when the probe succeeded.
            Registering with it lets later online reads keep the file until
            OECD republishes.
        browser_url: The address to open in a browser. It is ``url``, or with
            ``version`` the address that token was read from, which has a
            ``refresh`` parameter to get past the host's edge cache.
    """

    def __init__(
        self,
        *,
        status_code: int,
        url: str,
        body: str,
        cf_ray: str | None,
        dataset: str | None = None,
        version: str | None = None,
    ) -> None:
        self.cf_ray = cf_ray
        self.dataset = dataset
        self.version = version
        self.browser_url = url
        super().__init__(status_code=status_code, url=url, body=body)

    @property
    def filename(self) -> str:
        """The last path segment of ``url``, percent-decoded."""
        return _url_filename(self.url)

    def __str__(self) -> str:
        ray_hint = (
            f"If the browser download also fails, give Cloudflare Ray ID "
            f"{self.cf_ray} to OECD support."
            if self.cf_ray
            else "If the browser download also fails, contact OECD support and "
            "include the URL and the time of the request."
        )
        call = _register_call(
            path=f"~/Downloads/{self.filename}",
            dataset=self.dataset,
            url=self.url,
            version=self.version,
        )
        return (
            f"Cloudflare presented an interactive challenge for {self.url}. "
            f"Open {self.browser_url} in a browser to download {self.filename}, then "
            "register the file so oda-reader reads it from the cache:\n\n"
            f"    import oda_reader\n    {call}\n\n{ray_hint}"
        )


class BulkFileNotCachedError(Exception):
    """Raised when a bulk read or `release` needs a cached file and finds none.

    Offline reads raise it with no request made. Online, `release` raises it
    when neither the file host nor the mirror sends a token and the cache
    holds no copy of the file OECD publishes now. There is no HTTP response
    or status code to report either way.

    Attributes:
        dataset: The ``register_bulk_file`` dataset name, when the read came
            from a named bulk reader such as ``bulk_download_crs``.
        url: The URL passed to the read, when one was.
    """

    def __init__(self, *, dataset: str | None, url: str | None) -> None:
        self.dataset = dataset
        self.url = url
        path = (
            f"~/Downloads/{_url_filename(url)}"
            if url
            else "<path to the downloaded file>"
        )
        call = _register_call(path=path, dataset=dataset, url=url, version=None)
        target = f"dataset {dataset!r}" if dataset else (url or "this file")
        super().__init__(
            f"The bulk file cache holds no copy of {target}. Read it once "
            "online, or download it in a browser and register "
            f"it:\n\n    import oda_reader\n    {call}"
        )


def _url_filename(url: str) -> str:
    """The last path segment of *url*, percent-decoded."""
    return PurePosixPath(unquote(urlsplit(url).path)).name


def _register_call(
    *, path: str, dataset: str | None, url: str | None, version: str | None
) -> str:
    """Format the ``register_bulk_file`` call an error message prints."""
    # repr() keeps the call valid Python when a value holds quotes, as an
    # ETag such as "abc123" does.
    args = [repr(path)]
    args += [
        f"{name}={value!r}"
        for name, value in (("dataset", dataset), ("url", url), ("version", version))
        if value
    ]
    return f"oda_reader.register_bulk_file({', '.join(args)})"


_ZIP_MAGIC = b"PK\x03\x04"
_PARQUET_MAGIC = b"PAR1"


def validate_payload_or_raise(path: Path) -> None:
    """Validate a downloaded bulk payload by magic bytes; unlink and raise on failure.

    Dispatches on the file's leading 4 bytes: ``PK\\x03\\x04`` (zip) gets the
    existing ``is_zipfile`` + ``testzip`` integrity walk; ``PAR1`` (a bare
    parquet file, not zipped -- CRS.parquet and CRS-reduced.parquet are
    served this way) gets a footer-magic check plus a metadata read, which is
    cheap because it only touches the trailing footer rather than the whole
    file. Anything else is corrupt or an unrecognised payload type.

    Args:
        path: Path to the downloaded payload to validate.

    Raises:
        BulkPayloadCorruptError: If the payload fails validation for its
            detected type, or its type isn't recognised at all. The file is
            unlinked before raising so callers can simply retry.
    """
    with path.open("rb") as f:
        header = f.read(4)

    if header == _ZIP_MAGIC:
        _validate_zip(path)
        return

    if header == _PARQUET_MAGIC:
        _validate_bare_parquet(path)
        return

    path.unlink(missing_ok=True)
    raise BulkPayloadCorruptError(path, reason=f"unrecognised magic bytes {header!r}")


def _validate_zip(path: Path) -> None:
    """is_zipfile + testzip integrity walk for a zip payload.

    Any exception that ``testzip()`` itself raises (BadZipFile from a damaged
    central directory, zlib.error from a corrupt compressed member) is
    converted into BulkPayloadCorruptError so callers see a single boundary
    exception and the corrupt file is always removed.
    """
    if not zipfile.is_zipfile(path):
        path.unlink(missing_ok=True)
        raise BulkPayloadCorruptError(path, reason="is_zipfile() returned False")
    try:
        with zipfile.ZipFile(path) as zf:
            bad_member = zf.testzip()
    except (zipfile.BadZipFile, zlib.error) as e:
        path.unlink(missing_ok=True)
        raise BulkPayloadCorruptError(
            path, reason=f"testzip() raised {type(e).__name__}: {e}"
        ) from e
    if bad_member is not None:
        path.unlink(missing_ok=True)
        raise BulkPayloadCorruptError(
            path, reason=f"testzip() reported member {bad_member!r}"
        )


def _validate_bare_parquet(path: Path) -> None:
    """Footer-magic + metadata-read integrity check for a bare parquet payload.

    Deliberately cheap: only the trailing footer is read here, not the whole
    file, matching ``testzip``'s cost profile at 1+ GB scale. This will not
    catch mid-file corruption the way a zip CRC walk would -- the extraction
    path (``_consume_bare_parquet`` in download_tools.py) has a second,
    read-time check for that.
    """
    try:
        with path.open("rb") as f:
            f.seek(-4, os.SEEK_END)
            footer_magic = f.read(4)
    except OSError as e:
        path.unlink(missing_ok=True)
        raise BulkPayloadCorruptError(
            path, reason=f"could not read trailing magic: {e}"
        ) from e

    if footer_magic != _PARQUET_MAGIC:
        path.unlink(missing_ok=True)
        raise BulkPayloadCorruptError(
            path, reason=f"trailing magic bytes {footer_magic!r} != b'PAR1'"
        )

    try:
        pf = pq.ParquetFile(path)
        try:
            _ = pf.metadata
        finally:
            pf.close()
    except Exception as e:
        # POSIX permits unlinking an open file; Windows doesn't. The
        # `finally: pf.close()` above covers a `ParquetFile` that
        # constructed successfully but failed reading `.metadata`. A garbage
        # footer more often fails *inside* the constructor itself (pyarrow
        # parses metadata eagerly while opening), before `pf` is ever bound,
        # so there's no object here to close. In that case the still-open
        # native file is referenced only by this except block's own
        # traceback (the constructor frame's locals), which stays alive for
        # as long as `e` does. Dropping the traceback releases that
        # reference so the file is actually closed before we unlink it.
        e.__traceback__ = None
        path.unlink(missing_ok=True)
        raise BulkPayloadCorruptError(
            path, reason=f"{type(e).__name__} raised reading parquet footer: {e}"
        ) from e


# Thin alias: this *is* the generalized validator now, not a zip-only
# remnant kept around for compatibility. Callers that still import the old
# name get zip-or-parquet dispatch for free.
validate_zip_or_raise = validate_payload_or_raise


# --- oda_reader.codelists exceptions -----------------------------------


class _HiddenTokenFinder(HTMLParser):
    """Collects the exact source text of every ASP.NET hidden-token input.

    An ASP.NET hidden token is a ``<input type="hidden">`` whose ``name``
    starts with ``__`` (``__VIEWSTATE``, ``__EVENTVALIDATION``, and so on).
    Only the raw tag text is kept, so redaction can do a targeted
    string-replace on that exact substring without touching surrounding
    markup.
    """

    def __init__(self) -> None:
        super().__init__()
        self.tags: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag != "input":
            return
        attr_map = dict(attrs)
        if (attr_map.get("type") or "").lower() != "hidden":
            return
        name = attr_map.get("name") or ""
        if not name.startswith("__"):
            return
        raw_tag = self.get_starttag_text()
        if raw_tag is not None:
            self.tags.append(raw_tag)


# Matches a `value` attribute in any of its three valid HTML forms:
# double-quoted, single-quoted, or unquoted. IGNORECASE because attribute
# names are case-insensitive in HTML (`VALUE=`, `Value=` are both legal).
# The leading `(?<![\w-])` is a left boundary: without it "value" also
# matches inside `data-value=` or any other attribute name that merely ends
# in "value" (`\b` does not help here -- "-" is a non-word character, so
# `\bvalue` still matches inside "data-value").
_VALUE_ATTR_RE = re.compile(
    r'(?<![\w-])value\s*=\s*(?:"[^"]*"|\'[^\']*\'|[^\s>]*)', re.IGNORECASE
)
# Same match, but with the value's own text captured, used only to verify
# post-substitution that no original value text survived redaction.
_VALUE_CONTENT_RE = re.compile(
    r'(?<![\w-])value\s*=\s*(?:"([^"]*)"|\'([^\']*)\'|([^\s>]*))', re.IGNORECASE
)


def _captured_values(raw_tag: str) -> list[str]:
    """Every value-attribute's text in *raw_tag*, whichever quote style matched."""
    return [
        next((g for g in match.groups() if g), "")
        for match in _VALUE_CONTENT_RE.finditer(raw_tag)
    ]


def _redact_hidden_token_values(body: bytes) -> bytes:
    """Replace the ``value`` of every hidden ASP.NET token input with a placeholder.

    Removes live ``__VIEWSTATE`` (or similar hidden token) values from any
    body an exception is about to carry, so they never reach a log aggregator
    or an issue tracker. A no-op on non-HTML bodies, such as a JSON envelope
    failure, since no hidden-input tag can match.

    Args:
        body: The raw response bytes to redact.

    Returns:
        The bytes with every hidden ``__``-prefixed input's value replaced
        by a placeholder derived from its name. If parsing itself raises,
        the original bytes are withheld -- a bounded placeholder is
        returned instead, since fanning out the unparsed body would be the
        one path that could leak a live token unredacted. The same fail-closed
        rule applies per tag: if a tag is recognised as carrying a
        ``__``-prefixed name but its value cannot be located and substituted
        (no ``value`` attribute at all, or an unrecognised form), the whole
        tag is withheld rather than emitted with a live value still attached.
    """
    text = body.decode("utf-8", errors="replace")
    finder = _HiddenTokenFinder()
    try:
        finder.feed(text)
    except Exception:
        return b"[body withheld: redaction failed to parse it]"
    for raw_tag in finder.tags:
        # IGNORECASE: `NAME="__VIEWSTATE"` is valid HTML, and attribute
        # names are case-insensitive generally -- the parser lowercases
        # them for `_HiddenTokenFinder`'s own matching, but this regex runs
        # over the tag's original-case raw text.
        name_match = re.search(
            r'name\s*=\s*["\']?(__[^"\'\s>]*)', raw_tag, flags=re.IGNORECASE
        )
        if name_match is None:
            continue
        placeholder = f"PLACEHOLDER_{name_match.group(1)}"
        original_values = _captured_values(raw_tag)
        # A replacement function, not a string: raw_tag is untrusted server
        # content, and a string replacement would let a backslash in
        # placeholder (i.e. in the token's own name) be misread as a regex
        # backreference by re.sub. No count= limit: a malformed tag can
        # carry more than one value-shaped attribute (a duplicate `value=`,
        # or another attribute merely ending in "value" that still slips
        # past the boundary above in some form we didn't anticipate), and
        # every one of them must be substituted, not just the first.
        redacted_tag, substitutions = _VALUE_ATTR_RE.subn(
            lambda _m, _p=placeholder: f'value="{_p}"', raw_tag
        )
        # The guarantee is "no live token text survives in this tag", and
        # counting substitutions is only a proxy for that -- so verify the
        # outcome directly: none of the values captured before substitution
        # may still appear anywhere in the result. Recognised as a hidden
        # __-prefixed token but the value couldn't be safely eliminated --
        # withhold the whole tag rather than risk emitting a live value in
        # a form the regex above didn't anticipate. Fail closed, matching
        # the parse-failure path above.
        if substitutions == 0 or any(
            value and value in redacted_tag for value in original_values
        ):
            redacted_tag = (
                f"<!-- [tag withheld: could not redact {name_match.group(1)}] -->"
            )
        text = text.replace(raw_tag, redacted_tag)
    return text.encode("utf-8")


def _prepare_body(body: bytes | None) -> bytes | None:
    """Redact hidden ASP.NET tokens, then bound the result to 64 KiB.

    Applied to every ``body`` an exception stores, at construction time, so
    a ``stage="hidden-field"`` failure never carries a live ``__VIEWSTATE``
    outward, and so no exception ever holds an unbounded response.
    """
    if body is None:
        return None
    return _redact_hidden_token_values(body)[:_CODELIST_BODY_PREVIEW]


class CodelistError(Exception):
    """Base for every failure raised by oda_reader.codelists.

    All five codelist exceptions inherit from ``Exception`` directly, via
    this base, rather than from a builtin like ``ConnectionError`` or
    ``OSError``. ``BulkDownloadHTTPError``'s ``ConnectionError`` base is a
    migration accommodation for callers of a previous untyped exception; a
    new class has no such callers to accommodate. And the builtin is an
    ``OSError``, so a consumer's ``except OSError`` guarding a fetch
    followed by a file write would otherwise swallow a codelist failure as
    a disk problem.

    Attributes:
        is_retryable: True only on CodelistFetchError. Lets a caller branch
            without knowing the subclass list.
        codelist_id: Which codelist was being handled, or None before that
            is known.
    """

    is_retryable: bool = False

    def __init__(self, *, message: str, codelist_id: str | None = None) -> None:
        self.codelist_id = codelist_id
        super().__init__(message)


class CodelistFetchError(CodelistError):
    """The OECD codelist app could not be reached, or failed transiently.

    Retryable. Raised after all internal retries are exhausted.

    Attributes:
        url: The URL that was being requested.
        stage: Which step of the handshake failed: fetching the page,
            selecting the codelist, or downloading the payload.
        attempts: Total attempts made, including the one that raised.
        status_code: The HTTP status code of the final attempt, or None for
            a transport-level failure (timeout, connection reset).
        codelist_id: Which codelist was being handled, or None.
    """

    is_retryable = True

    def __init__(
        self,
        *,
        url: str,
        stage: typing.Literal["page", "select", "download"],
        attempts: int,
        status_code: int | None = None,
        codelist_id: str | None = None,
    ) -> None:
        self.url = url
        self.stage = stage
        self.attempts = attempts
        self.status_code = status_code
        message = (
            f"Codelist fetch failed at {stage} stage after {attempts} attempt(s): {url}"
        )
        if status_code is not None:
            message += f" (last status {status_code})"
        if codelist_id is not None:
            message += f" [codelist_id={codelist_id}]"
        super().__init__(message=message, codelist_id=codelist_id)


class CodelistSourceError(CodelistError):
    """The source is gone, has moved, or is refusing us.

    Not retryable. Raised for a 404, a 403, an unexpected redirect, or a
    200 response that is plainly not CodesList.aspx (a maintenance or
    error page).

    Attributes:
        url: The URL that was requested.
        stage: Which step of the handshake produced the failure: fetching
            the page, selecting the codelist, or downloading the payload.
        status_code: The HTTP status code, or None (e.g. a refused
            redirect has no meaningful status here).
        final_url: The URL actually reached, if it differs from url.
        location: The Location header of a refused redirect, or None.
        body: A bounded (64 KiB), token-redacted preview of the response
            bytes, or None.
        codelist_id: Which codelist was being handled, or None.
    """

    def __init__(
        self,
        *,
        url: str,
        stage: typing.Literal["page", "select", "download"],
        status_code: int | None = None,
        final_url: str | None = None,
        location: str | None = None,
        body: bytes | None = None,
        codelist_id: str | None = None,
    ) -> None:
        self.url = url
        self.stage = stage
        self.status_code = status_code
        self.final_url = final_url
        self.location = location
        self.body = _prepare_body(body)
        message = f"Codelist source error at {stage} stage: {url}"
        if status_code is not None:
            message += f" (status {status_code})"
        if location is not None:
            message += f" (redirected to {location})"
        if codelist_id is not None:
            message += f" [codelist_id={codelist_id}]"
        super().__init__(message=message, codelist_id=codelist_id)


class CodelistShapeError(CodelistError):
    """We obtained our document and its structure is not what we expect.

    Not retryable. A human must look at the page or the payload.

    Attributes:
        stage: Which part of the shape check failed: a required hidden
            field, the JSON envelope, or a row within it.
        detail: What specifically was wrong.
        body: A bounded (64 KiB), token-redacted preview of the offending
            bytes, or None.
        url: The handshake URL the offending document came from, or None.
        codelist_id: Which codelist was being handled, or None.
    """

    def __init__(
        self,
        *,
        stage: typing.Literal["hidden-field", "envelope", "row"],
        detail: str,
        body: bytes | None = None,
        url: str | None = None,
        codelist_id: str | None = None,
    ) -> None:
        self.stage = stage
        self.detail = detail
        self.body = _prepare_body(body)
        self.url = url
        message = f"Codelist shape error at {stage} stage: {detail}"
        if url is not None:
            message += f" ({url})"
        if codelist_id is not None:
            message += f" [codelist_id={codelist_id}]"
        super().__init__(message=message, codelist_id=codelist_id)


class CodelistValidationError(CodelistError):
    """We parsed the input and the result cannot be a valid codelist, or the
    caller handed us something we cannot honour.

    Not retryable. Covers absolute self-consistency gates (e.g. zero rows
    for a requested codelist) and argument validation.

    Attributes:
        detail: Which gate failed, with the observed values.
        codelist_id: Which codelist was being handled, or None.
    """

    def __init__(self, *, detail: str, codelist_id: str | None = None) -> None:
        self.detail = detail
        message = f"Codelist validation error: {detail}"
        if codelist_id is not None:
            message += f" [codelist_id={codelist_id}]"
        super().__init__(message=message, codelist_id=codelist_id)


# --- oda_reader.crdf exceptions ----------------------------------------


class CRDFSchemaError(Exception):
    """Raised when a CRDF workbook or folder does not match a known layout.

    The OECD maintains the CRDF folder by hand and has renamed files and
    columns before, so the reader raises on any layout it cannot map.

    Attributes:
        source: The URL or path being read.
        sheet: The worksheet name, or None when the problem concerns the whole workbook or folder.
        layout: The known layout closest to the headers found, or None.
        unmapped: Headers present in the sheet that the layout does not map.
        missing: Headers the layout expects that the sheet lacks.
        detail: What was wrong, in words.
    """

    def __init__(
        self,
        *,
        source: str,
        detail: str,
        sheet: str | None = None,
        layout: str | None = None,
        unmapped: tuple[str, ...] = (),
        missing: tuple[str, ...] = (),
    ) -> None:
        self.source = source
        self.sheet = sheet
        self.layout = layout
        self.unmapped = unmapped
        self.missing = missing
        self.detail = detail
        where = f"{source} [{sheet}]" if sheet else source
        message = f"{where}: {detail}"
        if layout is not None:
            message += f" Closest known layout: {layout}."
        if unmapped:
            message += f" Unmapped columns: {list(unmapped)}."
        if missing:
            message += f" Missing columns: {list(missing)}."
        super().__init__(message)
