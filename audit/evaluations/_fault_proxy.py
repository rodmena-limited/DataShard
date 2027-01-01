"""HTTP proxy in front of the moto S3 server that injects faults per request.

`rule(method, path)` is asked for every request and returns one of:
  None            forward the request and return the answer
  an int          answer with that status without forwarding
  "lose-answer"   forward the request, then close the connection without an answer

`clock_offset` seconds are added to the `Date` and `Last-Modified` of each answer and to the
times in a listing, so the server's clock can differ from the one of this host.
"""
import http.client
import re
import threading
from datetime import datetime, timedelta
from email.utils import format_datetime, parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

_HOP_HEADERS = {"connection", "keep-alive", "transfer-encoding", "content-length"}


class FaultProxy:
    def __init__(self, upstream):
        self.upstream = urlparse(upstream)
        self.rule = lambda method, path: None
        self.injected = []
        self.clock_offset = 0
        proxy = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def _body(self):
                if "chunked" not in self.headers.get("Transfer-Encoding", "").lower():
                    return self.rfile.read(int(self.headers.get("Content-Length") or 0))
                parts = []
                while True:
                    size = int(self.rfile.readline().split(b";")[0], 16)
                    parts.append(self.rfile.read(size))
                    self.rfile.readline()
                    if size == 0:
                        return b"".join(parts)

            def _serve(self):
                body = self._body()
                fault = proxy.rule(self.command, unquote(self.path))
                if fault is not None:
                    proxy.injected.append((fault, self.command, unquote(self.path)))
                if isinstance(fault, int):
                    payload = b"<Error><Code>InternalError</Code><Message>injected</Message></Error>"
                    self._answer(fault, [("Content-Type", "application/xml")], payload)
                    return
                up = http.client.HTTPConnection(proxy.upstream.hostname, proxy.upstream.port, timeout=30)
                headers = {k: v for k, v in self.headers.items() if k.lower() not in _HOP_HEADERS | {"expect"}}
                headers["Content-Length"] = str(len(body))
                up.request(self.command, self.path, body=body, headers=headers)
                answer = up.getresponse()
                payload = answer.read()
                up.close()
                if fault == "lose-answer":
                    self.close_connection = True
                    return
                length = answer.getheader("Content-Length") if self.command == "HEAD" else None
                kept = [(k, proxy.shifted(k, v)) for k, v in answer.getheaders() if k.lower() not in _HOP_HEADERS]
                if proxy.clock_offset and b"<LastModified>" in payload:
                    payload = re.sub(rb"(?<=<LastModified>)[^<]+", proxy.shifted_listing, payload)
                self._answer(answer.status, kept, payload, length)

            def _answer(self, status, headers, payload, length=None):
                self.send_response_only(status)
                for k, v in headers:
                    self.send_header(k, v)
                self.send_header("Content-Length", length if length is not None else str(len(payload)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(payload)

            do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = _serve

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}"

    def shifted(self, header, value):
        if not self.clock_offset or header.lower() not in ("date", "last-modified"):
            return value
        return format_datetime(parsedate_to_datetime(value) + timedelta(seconds=self.clock_offset), usegmt=True)

    def shifted_listing(self, match):
        then = datetime.fromisoformat(match.group().decode().replace("Z", "+00:00"))
        then += timedelta(seconds=self.clock_offset)
        return then.strftime("%Y-%m-%dT%H:%M:%S.000Z").encode()

    def close(self):
        self._server.shutdown()
        self._server.server_close()
