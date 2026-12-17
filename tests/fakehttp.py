"""The HTTP layer for tests: register replies, then read the calls made.

It stands where ``choco.http`` sends a request (``http._request``), so
``fetch`` itself (the retry, the status check, the query and the body) is
exercised.  The names follow the ``responses`` package, which these suites
were written with: ``from tests import fakehttp as responses``.

- ``@activate`` on a test: replies registered before or in it are served,
  everything is forgotten after it.
- ``get(url, json=... | body=..., status=200, headers=None, content_type=None)``,
  ``post(...)``, ``add(method, url, ...)``: a reply.  A ``body`` that is an
  exception is raised.  Several replies for one URL are served in order,
  the last one for good (a reply already used gives way to one added later).  A URL registered without a query matches any.
- ``add_callback(method, url, callback)``: ``callback(request)`` returns
  ``(status, headers, body)``.
- ``calls``: each has ``request`` (``method``, ``url``, ``headers``, ``body``).  A
  registration returns its reply, which has its own ``calls`` and ``call_count``.
- A request nothing was registered for raises ``ConnectionError``.
"""

import functools
import json as json_mod
from http.client import HTTPMessage
from types import SimpleNamespace
from unittest import mock
from urllib.parse import parse_qsl, urlsplit

from choco import http as choco_http

GET, POST = "GET", "POST"
calls: list = []
_replies: list = []


class Reply:
    """A registered reply; ``calls`` are the requests it answered."""

    def __init__(self, method, url, body, status, headers, content_type, callback):
        self.method, self.url, self.body, self.status = method, url, body, status
        self.headers, self.content_type, self.callback = headers or {}, content_type or "text/plain", callback
        self.calls: list = []

    @property
    def call_count(self) -> int:
        return len(self.calls)


def add(method, url, *, json=None, body=b"", status=200, headers=None, content_type=None, callback=None):
    if json is not None:
        body, content_type = json_mod.dumps(json).encode(), content_type or "application/json"
    elif isinstance(body, str):
        body = body.encode()
    reply = Reply(method, url, body, status, headers, content_type, callback)
    _replies.append(reply)
    return reply


def get(url, **kw):
    return add(GET, url, **kw)


def post(url, **kw):
    return add(POST, url, **kw)


def add_callback(method, url, callback, content_type=None):
    return add(method, url, callback=callback, content_type=content_type)


def reset():
    calls.clear()
    _replies.clear()


def _matches(reply, method, url) -> bool:
    want, got = urlsplit(reply.url), urlsplit(url)
    if reply.method != method or (want.scheme, want.netloc, want.path) != (got.scheme, got.netloc, got.path):
        return False
    return not want.query or sorted(parse_qsl(want.query)) == sorted(parse_qsl(got.query))


def _serve(method, url, headers, body, timeout, verify):
    request = SimpleNamespace(method=method, url=url, headers=dict(headers), body=body)
    call = SimpleNamespace(request=request)
    calls.append(call)
    found = [r for r in _replies if _matches(r, method, url)]
    if not found:
        raise ConnectionError(f"no reply registered for {method} {url}")
    reply = found[0]
    if len(found) > 1:
        # in order: a reply steps aside for the next, the last one stays
        _replies.remove(reply)
        if reply.calls:
            reply = found[1]
    reply.calls.append(call)
    status, extra, content = reply.status, reply.headers, reply.body
    if reply.callback is not None:
        status, extra, content = reply.callback(request)
        content = content.encode() if isinstance(content, str) else content
    if isinstance(content, BaseException):
        raise content
    message = HTTPMessage()
    message["Content-Type"] = reply.content_type
    for name, value in (extra or {}).items():
        del message[name]
        message[name] = str(value)
    return choco_http.Response(url, status, message, content)


def activate(test):
    """Serve the registered replies for the length of *test*."""
    @functools.wraps(test)
    def wrapper(*args, **kwargs):
        try:
            with mock.patch.object(choco_http, "_request", _serve):
                return test(*args, **kwargs)
        finally:
            reset()
    return wrapper
