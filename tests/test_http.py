"""choco.http against a real local server: the part the suites' stand-in
(tests/fakehttp.py) replaces."""
import base64
import gzip
import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from choco.http import HTTPError, fetch


class Handler(BaseHTTPRequestHandler):
    seen: list = []

    def log_message(self, *args):
        pass

    def _reply(self, status, body, **headers):
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name.replace("_", "-"), value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _serve(self):
        length = int(self.headers.get("Content-Length") or 0)
        Handler.seen.append({"method": self.command, "path": self.path, "headers": dict(self.headers),
                             "body": self.rfile.read(length)})
        if self.path.startswith("/json"):
            self._reply(200, b'{"running": true}', Content_Type="application/json")
        elif self.path == "/gzip":
            self._reply(200, gzip.compress(b"metric 1\n"), Content_Encoding="gzip", Content_Type="text/plain")
        elif self.path == "/missing":
            self._reply(404, b'{"error": "no such buffer"}', Content_Type="application/json")
        elif self.path == "/latin":
            self._reply(200, "5 µs".encode("latin-1"), Content_Type="text/plain; charset=iso-8859-1")
        elif self.path == "/dot":
            self._reply(200, "a × b".encode(), Content_Type="text/vnd.graphviz")
        elif self.path == "/short":
            self.send_response(200)
            self.send_header("Content-Length", "100")
            self.end_headers()
            self.wfile.write(b"cut")
        else:
            self._reply(200, b"ok")

    do_GET = do_POST = _serve


@pytest.fixture(scope="module")
def base():
    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()


@pytest.fixture(autouse=True)
def forget():
    Handler.seen.clear()


def test_a_reply_is_read_as_json_text_and_bytes(base):
    resp = fetch("GET", f"{base}/json", timeout=5)
    assert resp.status_code == 200 and resp.json() == {"running": True}
    assert resp.text == '{"running": true}' and resp.content == b'{"running": true}'
    assert resp.headers["content-type"] == "application/json"


def test_params_json_and_auth_are_sent(base):
    fetch("POST", f"{base}/json", timeout=5, params={"name": "a b", "len": 0}, json={"x": 1},
          auth=("choco-ro", "pw"), headers={"X-Extra": "1"})
    sent = Handler.seen[0]
    assert sent["method"] == "POST" and sent["path"] == "/json?name=a+b&len=0"
    assert json.loads(sent["body"]) == {"x": 1} and sent["headers"]["Content-Type"] == "application/json"
    assert sent["headers"]["Authorization"] == "Basic " + base64.b64encode(b"choco-ro:pw").decode()
    assert sent["headers"]["X-Extra"] == "1"


def test_a_list_parameter_is_one_pair_an_item(base):
    """node_exporter's ``collect[]``: sent as the list's repr, it answers 400."""
    fetch("GET", f"{base}/metrics", timeout=5, params={"collect[]": ["netdev", "textfile"]})
    assert Handler.seen[0]["path"] == "/metrics?collect%5B%5D=netdev&collect%5B%5D=textfile"


def test_a_post_without_a_body_says_so(base):
    fetch("POST", f"{base}/x", timeout=5)
    assert Handler.seen[0]["headers"]["Content-Length"] == "0"


def test_a_gzipped_body_is_unpacked(base):
    assert fetch("GET", f"{base}/gzip", timeout=5).text == "metric 1\n"


def test_text_takes_the_replys_charset_else_utf8(base):
    assert fetch("GET", f"{base}/latin", timeout=5).text == "5 µs"
    assert fetch("GET", f"{base}/dot", timeout=5).text == "a × b"


def test_an_error_status_raises_with_the_reply(base):
    with pytest.raises(HTTPError) as e:
        fetch("GET", f"{base}/missing", timeout=5)
    assert isinstance(e.value, OSError) and e.value.response.status_code == 404
    assert e.value.response.json() == {"error": "no such buffer"}


def test_an_accepted_or_unchecked_status_is_returned(base):
    assert fetch("GET", f"{base}/missing", timeout=5, accept_statuses=(404,)).status_code == 404
    assert fetch("GET", f"{base}/missing", timeout=5, check=False).json() == {"error": "no such buffer"}


def test_a_reply_cut_short_is_an_oserror(base):
    with pytest.raises(OSError):
        fetch("GET", f"{base}/short", timeout=5)


def test_a_refused_connection_is_an_oserror_and_is_retried():
    with socket.socket() as s:          # a port nothing listens on
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    with pytest.raises(OSError):
        fetch("GET", f"http://127.0.0.1:{port}/", timeout=2, retries=1, retry_delay=0)


def test_a_silent_server_times_out_as_an_oserror():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        s.listen(1)
        with pytest.raises(OSError):
            fetch("GET", f"http://127.0.0.1:{s.getsockname()[1]}/", timeout=0.3)


def test_a_failed_attempt_is_tried_again(base, monkeypatch):
    from choco import http
    real, attempts = http._request, []

    def flaky(*args):
        attempts.append(1)
        if len(attempts) == 1:
            raise ConnectionResetError("reset by peer")
        return real(*args)
    monkeypatch.setattr(http, "_request", flaky)
    assert fetch("GET", f"{base}/json", timeout=5, retries=1, retry_delay=0).status_code == 200
    assert len(attempts) == 2
