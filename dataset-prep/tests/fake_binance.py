"""A local stand-in for data.binance.vision: HEAD, GET and Range, with switchable faults.

Everything runs on 127.0.0.1 in a thread (stdlib only). The faults are the ones the
downloader must survive: a connection cut part-way, a server that ignores Range, a body that
does not match its checksum, a 429, a missing file.
"""

import hashlib
import random
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

BASE_PATH = "/data/spot"


@dataclass
class Req:
    method: str
    path: str
    range: str | None
    user_agent: str | None


@dataclass
class State:
    files: dict[str, bytes] = field(default_factory=dict)
    log: list[Req] = field(default_factory=list)
    cut: dict[str, list[int]] = field(
        default_factory=dict
    )  # path -> byte counts to send, one per request
    ignore_range: bool = False
    corrupt: dict[str, int] = field(default_factory=dict)  # path -> how many GETs serve a bad body
    fail_once: dict[str, list[int]] = field(
        default_factory=dict
    )  # path -> statuses to answer first
    retry_after: str | None = None  # a Retry-After header on the fail_once answers
    stall: dict[str, float] = field(default_factory=dict)  # path -> seconds to hang mid-body
    no_length_head: set[str] = field(default_factory=set)  # paths whose HEAD has no Content-Length
    redirect: dict[str, str] = field(default_factory=dict)  # path -> Location


def archive_path(symbol: str, period: str, kind: str = "monthly") -> str:
    return f"{BASE_PATH}/{kind}/aggTrades/{symbol}/{symbol}-aggTrades-{period}.zip"


def make_archive(
    state: State, symbol: str, period: str, size: int = 200_000, kind: str = "monthly"
) -> bytes:
    """Add an archive and its .CHECKSUM to the server and return the body."""
    body = random.Random(f"{symbol}{period}").randbytes(size)  # noqa: S311
    path = archive_path(symbol, period, kind)
    state.files[path] = body
    name = path.rsplit("/", 1)[1]
    state.files[path + ".CHECKSUM"] = f"{hashlib.sha256(body).hexdigest()}  {name}\n".encode()
    return body


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: "FakeServer"

    def log_message(self, *args: Any) -> None:
        pass

    def do_HEAD(self) -> None:
        self._serve(head=True)

    def do_GET(self) -> None:
        self._serve(head=False)

    def _reply(self, status: int, body: bytes = b"", headers: dict[str, str] | None = None) -> None:
        self.send_response(status)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if body and self.command != "HEAD":
            self.wfile.write(body)

    def _serve(self, head: bool) -> None:
        st = self.server.state
        st.log.append(
            Req(self.command, self.path, self.headers.get("Range"), self.headers.get("User-Agent"))
        )
        queued = st.fail_once.get(self.path)
        if queued:
            extra = {"Retry-After": st.retry_after} if st.retry_after else {}
            self._reply(queued.pop(0), b"", {"Content-Length": "0", **extra})
            return
        if self.path in st.redirect:
            self._reply(302, b"", {"Content-Length": "0", "Location": st.redirect[self.path]})
            return
        body = st.files.get(self.path)
        if body is None:
            self._reply(404, b"", {"Content-Length": "0"})
            return
        if head:
            length = {} if self.path in st.no_length_head else {"Content-Length": str(len(body))}
            self._reply(200, b"", {**length, "Accept-Ranges": "bytes"})
            return
        start, status = 0, 200
        rng = self.headers.get("Range")
        if rng and not st.ignore_range and rng.startswith("bytes="):
            start = int(rng[6:].split("-")[0])
            if start >= len(body):
                self._reply(
                    416, b"", {"Content-Length": "0", "Content-Range": f"bytes */{len(body)}"}
                )
                return
            status = 206
        data = body[start:]
        if st.corrupt.get(self.path, 0) > 0:
            st.corrupt[self.path] -= 1
            data = bytes([data[0] ^ 0xFF]) + data[1:]
        headers = {"Content-Length": str(len(data)), "Accept-Ranges": "bytes"}
        if status == 206:
            headers["Content-Range"] = f"bytes {start}-{len(body) - 1}/{len(body)}"
        cuts = st.cut.get(self.path)
        send = data
        if cuts:
            send = data[: cuts.pop(0)]
        self.send_response(status)
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        if self.path in st.stall:
            self.wfile.write(send[:10])
            self.wfile.flush()
            time.sleep(st.stall[self.path])  # hang mid-body: the client's read must time out
            self.close_connection = True
            return
        self.wfile.write(send)
        if len(send) < len(data):
            self.wfile.flush()
            self.close_connection = True  # the cut: fewer bytes than promised, then hang up


class FakeServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.state = State()
        self._thread = threading.Thread(
            target=lambda: self.serve_forever(poll_interval=0.01), daemon=True
        )

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_address[1]}{BASE_PATH}"

    def __enter__(self) -> "FakeServer":
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.shutdown()
        self.server_close()
