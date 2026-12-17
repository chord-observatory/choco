"""One way to make an HTTP request from the web process.

Every caller once made its own request, each with its own retry and its
own idea of what to catch; this is the one place those live.  It is the
standard library's ``urllib`` (until 2026-12 it was ``requests``: one
dependency and its four fewer to pin and audit, for the few things choco
asks of HTTP).

Failures are ``OSError``, whatever the layer that failed: a refused or
reset connection, a timeout, a TLS error, a reply cut short.  A reply with
an error status raises :class:`HTTPError` (an OSError too) unless the
caller accepts that status.
"""

from __future__ import annotations

import base64
import gzip
import http.client
import json as json_mod
import logging
import ssl
import urllib.error
import urllib.parse
import urllib.request
import zlib

import gevent

logger = logging.getLogger(__name__)

#: Pause between a failed attempt and its retry.  A monitor polls every
#: 30 s, so a single dropped request would otherwise show a service as
#: down for a whole interval; one retry a second later turns a blip back
#: into a non-event while a real outage still fails within ~2*timeout.
RETRY_DELAY_S = 1.0


class Response:
    """A reply: ``status_code``, ``headers`` (names in any case), the body
    as ``content`` (bytes), ``text`` and ``json()``."""

    def __init__(self, url: str, status_code: int, headers, content: bytes):
        self.url = url
        self.status_code = status_code
        self.headers = headers
        self.content = content
        #: What ``text`` decodes with: the reply's charset, else UTF-8.  A
        #: caller that knows better sets it.
        self.encoding = headers.get_content_charset() or "utf-8"

    @property
    def text(self) -> str:
        try:
            return self.content.decode(self.encoding, "replace")
        except LookupError:         # a charset Python does not know
            return self.content.decode("utf-8", "replace")

    def json(self):
        """The body as JSON; ``ValueError`` when it is not."""
        return json_mod.loads(self.content)

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise HTTPError(f"{self.status_code} for {self.url}", self)


class HTTPError(OSError):
    """A reply with an error status; ``response`` is the reply."""

    def __init__(self, message: str, response: Response):
        super().__init__(message)
        self.response = response


def _decoded(body: bytes, encoding: str | None) -> bytes:
    """*body* without its Content-Encoding (fpga_master gzips its metrics)."""
    encoding = (encoding or "").strip().lower()
    try:
        if encoding == "gzip":
            return gzip.decompress(body)
        if encoding == "deflate":
            return zlib.decompress(body)
    except (OSError, EOFError, zlib.error) as e:
        raise OSError(f"bad {encoding} body: {e}") from e
    return body


def _request(method: str, url: str, headers: dict, body: bytes | None,
             timeout: float, verify: bool) -> Response:
    """One request and its whole reply; an error status is a reply."""
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    context = None if verify else ssl._create_unverified_context()
    try:
        try:
            reply = urllib.request.urlopen(req, timeout=timeout, context=context)
        except urllib.error.HTTPError as e:
            reply = e               # the reply, with its status, headers and body
        with reply:
            content = reply.read()
            return Response(url, reply.status, reply.headers,
                            _decoded(content, reply.headers.get("Content-Encoding")))
    except http.client.HTTPException as e:
        # a reply cut short or not HTTP at all: not an OSError by itself
        raise OSError(f"{type(e).__name__}: {e}") from e


def fetch(method: str, url: str, *, timeout: float, retries: int = 0,
          retry_delay: float | None = None, accept_statuses=(),
          check: bool = True, params: dict | None = None, json=None,
          headers: dict | None = None, auth: tuple[str, str] | None = None,
          verify: bool = True) -> Response:
    """One request, with *retries* further attempts after a failure.

    *params* go into the query string (a list value as one pair an item), *json* is the body (sent as
    ``application/json``), *auth* is ``(user, password)`` for HTTP Basic,
    and ``verify=False`` accepts any certificate (the switch's own).

    An error status raises unless it is in *accept_statuses* or *check*
    is off (the caller reads the status itself).  *retry_delay* is the
    pause between attempts (default :data:`RETRY_DELAY_S`); the node
    probes pass 0, since connection-refused is instant and a blackhole
    already costs the timeout.  Raises ``OSError`` after the last attempt.
    """
    if params:
        url += ("&" if "?" in url else "?") + urllib.parse.urlencode(params, doseq=True)
    sent = {"Accept": "*/*", "Accept-Encoding": "gzip, deflate", "User-Agent": "choco", **(headers or {})}
    body = None
    if json is not None:
        body = json_mod.dumps(json).encode()
        sent["Content-Type"] = "application/json"
    elif method == "POST":
        body = b""                  # a POST says how long its body is, even when empty
    if auth is not None:
        sent["Authorization"] = "Basic " + base64.b64encode(":".join(auth).encode()).decode()
    delay = RETRY_DELAY_S if retry_delay is None else retry_delay
    for attempt in range(retries + 1):
        try:
            resp = _request(method, url, sent, body, timeout, verify)
            if check and resp.status_code not in accept_statuses:
                resp.raise_for_status()
            return resp
        except OSError as e:
            if attempt >= retries:
                raise
            logger.debug(f"{method} {url}: {type(e).__name__}: {e}; retrying")
            if delay:
                gevent.sleep(delay)
    raise AssertionError("unreachable")
