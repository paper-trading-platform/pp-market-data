"""The one small HTTP layer. Fixtures replace it in tests and in `--offline-fixtures`."""

import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlsplit

import requests

USER_AGENT = "paper-trading-uni-project-probe/0.1"  # generic: no name, no email
TIMEOUT_S = 20
MIN_GAP_S = 1.0
MAX_RETRIES = 3


class RequestTimeout(Exception):
    """The request did not finish within the timeout."""


class RequestFailed(Exception):
    """The request failed. The message never contains a URL or a key."""


class BudgetExceeded(Exception):
    """The download budget (--max-mb) was reached."""


@dataclass(frozen=True)
class Response:
    status: int
    headers: dict[str, str]  # keys lower-cased
    body: bytes
    elapsed_ms: float


class HttpClient(Protocol):
    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        max_bytes: int | None = None,
    ) -> Response: ...

    def ws_collect(
        self, url: str, send: list[str], max_messages: int, timeout: float
    ) -> list[str]: ...


class RealClient:
    def __init__(
        self,
        session: requests.Session | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._session = session or requests.Session()
        self._clock = clock
        self._sleep = sleep
        self._last: dict[str, float] = {}

    def _throttle(self, host: str) -> None:
        last = self._last.get(host)
        if last is not None:
            wait = MIN_GAP_S - (self._clock() - last)
            if wait > 0:
                self._sleep(wait)
        self._last[host] = self._clock()

    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        max_bytes: int | None = None,
    ) -> Response:
        host = urlsplit(url).netloc
        merged = {"User-Agent": USER_AGENT, **(headers or {})}
        attempt = 0
        while True:
            self._throttle(host)
            started = self._clock()
            try:
                raw = self._session.request(
                    method,
                    url,
                    params=dict(params or {}),
                    headers=merged,
                    timeout=TIMEOUT_S,
                    stream=True,
                )
            except requests.Timeout as e:
                raise RequestTimeout(f"timed out after {TIMEOUT_S} s") from e
            except requests.RequestException as e:
                raise RequestFailed(type(e).__name__) from e
            if raw.status_code in (429, 500, 502, 503, 504) and attempt < MAX_RETRIES:
                raw.close()
                self._sleep(2.0**attempt)
                attempt += 1
                continue
            chunks: list[bytes] = []
            size = 0
            try:
                if method != "HEAD":
                    for chunk in raw.iter_content(65536):
                        size += len(chunk)
                        if max_bytes is not None and size > max_bytes:
                            raise BudgetExceeded("download budget reached")
                        chunks.append(chunk)
            except requests.Timeout as e:
                raise RequestTimeout(f"timed out after {TIMEOUT_S} s") from e
            except requests.RequestException as e:
                raise RequestFailed(type(e).__name__) from e
            finally:
                raw.close()
            elapsed = (self._clock() - started) * 1000
            return Response(
                raw.status_code,
                {k.lower(): v for k, v in raw.headers.items()},
                b"".join(chunks),
                elapsed,
            )

    def ws_collect(self, url: str, send: list[str], max_messages: int, timeout: float) -> list[str]:
        # imported late: only --live needs websockets
        from websockets.exceptions import ConnectionClosed
        from websockets.sync.client import connect

        out: list[str] = []
        deadline = self._clock() + timeout
        try:
            with connect(url, open_timeout=timeout, user_agent_header=USER_AGENT) as ws:
                for m in send:
                    ws.send(m)
                while len(out) < max_messages:
                    left = deadline - self._clock()
                    if left <= 0:
                        break
                    try:
                        msg = ws.recv(timeout=left)
                    except (TimeoutError, ConnectionClosed):
                        break  # keep what arrived: a closing server often sends its reason first
                    out.append(msg if isinstance(msg, str) else msg.decode("utf-8", "replace"))
        except OSError as e:
            raise RequestFailed(type(e).__name__) from e
        except Exception as e:  # websockets raises its own hierarchy
            raise RequestFailed(type(e).__name__) from e
        return out


@dataclass
class FixtureClient:
    """Replays canned responses. Routes are matched in order on method, URL and params."""

    routes: list[dict[str, Any]]
    ws: dict[str, list[str]] = field(default_factory=dict)
    day: str | None = None
    base: Path | None = None

    @classmethod
    def from_dir(cls, path: Path) -> "FixtureClient":
        spec = json.loads((path / "routes.json").read_text(encoding="utf-8"))
        return cls(spec["routes"], spec.get("ws", {}), spec.get("date"), path)

    def _body(self, r: Mapping[str, Any]) -> bytes:
        if "body_bytes" in r:
            body: bytes = r["body_bytes"]
            return body
        if "body_file" in r and self.base is not None:
            return (self.base / str(r["body_file"])).read_bytes()
        return str(r.get("body_text", "")).encode()

    @staticmethod
    def _matches(r: Mapping[str, Any], method: str, url: str, params: Mapping[str, str]) -> bool:
        if r.get("method", "GET") != method or r["url"] != url:
            return False
        want: Mapping[str, str] = r.get("params", {})
        if any(params.get(k) != v for k, v in want.items()):
            return False
        return not any(k in params for k in r.get("absent", []))

    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,  # noqa: ARG002
        max_bytes: int | None = None,
    ) -> Response:
        p = dict(params or {})
        found = next((r for r in self.routes if self._matches(r, method, url, p)), None)
        head_from_get = False
        if found is None and method == "HEAD":
            found = next((r for r in self.routes if self._matches(r, "GET", url, p)), None)
            head_from_get = found is not None
        if found is None:
            raise RequestFailed("no fixture for this request")
        if found.get("timeout"):
            raise RequestTimeout(f"timed out after {TIMEOUT_S} s")
        body = self._body(found)
        hdrs = {k.lower(): str(v) for k, v in found.get("headers", {}).items()}
        if head_from_get:
            hdrs.setdefault("content-length", str(len(body)))
            body = b""
        elif method != "HEAD" and max_bytes is not None and len(body) > max_bytes:
            raise BudgetExceeded("download budget reached")
        return Response(int(found.get("status", 200)), hdrs, body, float(found.get("ms", 100)))

    def ws_collect(
        self,
        url: str,
        send: list[str],  # noqa: ARG002
        max_messages: int,
        timeout: float,  # noqa: ARG002
    ) -> list[str]:
        if url not in self.ws:
            raise RequestFailed("no fixture for this websocket")
        return list(self.ws[url])[:max_messages]
