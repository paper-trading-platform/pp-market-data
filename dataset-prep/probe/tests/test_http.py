from typing import Any

import pytest
import requests

from probe.http import RealClient, RequestTimeout

UA = "paper-trading-uni-project-probe/0.1"


class FakeResp:
    def __init__(self, status: int, body: bytes = b"ok", headers: dict[str, str] | None = None):
        self.status_code = status
        self.headers = headers or {}
        self._body = body

    def iter_content(self, chunk_size: int = 65536) -> Any:
        yield self._body

    def close(self) -> None: ...


class FakeSession:
    def __init__(self, *responses: FakeResp | Exception):
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kw: Any) -> FakeResp:
        self.calls.append({"method": method, "url": url, **kw})
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


class Clock:
    def __init__(self) -> None:
        self.t = 0.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.sleeps.append(s)
        self.t += s


def client(*responses: FakeResp | Exception) -> tuple[RealClient, FakeSession, Clock]:
    s, c = FakeSession(*responses), Clock()
    return RealClient(session=s, clock=c.now, sleep=c.sleep), s, c  # type: ignore[arg-type]


def test_user_agent_and_timeout() -> None:
    cl, s, _ = client(FakeResp(200))
    cl.request("GET", "https://a.test/x")
    assert s.calls[0]["headers"]["User-Agent"] == UA
    assert s.calls[0]["timeout"] == 20


def test_retries_429_and_5xx_with_backoff_up_to_three() -> None:
    cl, s, c = client(FakeResp(429), FakeResp(503), FakeResp(200))
    assert cl.request("GET", "https://a.test/x").status == 200
    assert len(s.calls) == 3
    cl2, s2, _ = client(*[FakeResp(500)] * 5)
    assert cl2.request("GET", "https://a.test/x").status == 500
    assert len(s2.calls) == 4  # first try plus three retries
    assert c.sleeps  # the backoff slept through the injected sleep


def test_one_second_between_requests_to_same_host() -> None:
    cl, _, c = client(FakeResp(200), FakeResp(200))
    cl.request("GET", "https://a.test/x")
    cl.request("GET", "https://a.test/y")
    assert sum(c.sleeps) >= 1.0


def test_different_hosts_are_not_throttled() -> None:
    cl, _, c = client(FakeResp(200), FakeResp(200))
    cl.request("GET", "https://a.test/x")
    cl.request("GET", "https://b.test/x")
    assert c.sleeps == []


def test_timeout_becomes_request_timeout() -> None:
    cl, _, _ = client(requests.Timeout("slow"))
    with pytest.raises(RequestTimeout):
        cl.request("GET", "https://a.test/x")


def test_headers_are_lowercased() -> None:
    cl, _, _ = client(FakeResp(200, headers={"X-RateLimit-Limit": "200"}))
    assert cl.request("GET", "https://a.test/x").headers["x-ratelimit-limit"] == "200"


def test_ws_keeps_messages_when_server_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    from websockets.exceptions import ConnectionClosedError
    from websockets.sync import client as ws_client

    class FakeWs:
        def __init__(self) -> None:
            self.msgs = ['[{"T":"error","msg":"auth failed"}]']

        def __enter__(self) -> "FakeWs":
            return self

        def __exit__(self, *a: object) -> None: ...

        def send(self, m: str) -> None: ...

        def recv(self, timeout: float | None = None) -> str:
            if self.msgs:
                return self.msgs.pop(0)
            raise ConnectionClosedError(None, None)

    monkeypatch.setattr(ws_client, "connect", lambda *a, **k: FakeWs())
    cl, _, _ = client()
    assert cl.ws_collect("wss://a.test", [], 5, 15) == ['[{"T":"error","msg":"auth failed"}]']
