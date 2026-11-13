"""Run context: the client, the keys, the budget. Keys live here and nowhere else."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from urllib.parse import urlencode

from probe.http import BudgetExceeded, HttpClient, Response

KEY_NAMES = (
    "APCA_API_KEY_ID",
    "APCA_API_SECRET_KEY",
    "STOOQ_APIKEY",
    "TIINGO_API_KEY",
    "POLYGON_API_KEY",
    "ALPHAVANTAGE_API_KEY",
)


@dataclass
class Fetched:
    resp: Response
    url: str  # the URL as sent, without secret parameters


@dataclass
class Context:
    client: HttpClient
    env: Mapping[str, str]
    day: date
    max_bytes: int
    symbols: int = 30
    months: int = 12
    used_bytes: int = 0

    def key(self, name: str) -> str | None:
        return self.env.get(name) or None

    def has_keys(self, names: tuple[str, ...]) -> bool:
        return all(self.key(n) for n in names)

    @property
    def remaining(self) -> int:
        return max(self.max_bytes - self.used_bytes, 0)

    def redact(self, text: str) -> str:
        for name in KEY_NAMES:
            v = self.key(name)
            if v:
                text = text.replace(v, "[redacted]")
        return text

    def get(
        self,
        url: str,
        *,
        method: str = "GET",
        params: Mapping[str, str] | None = None,
        secret_params: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        secret_headers: Mapping[str, str] | None = None,
    ) -> Fetched:
        if method != "HEAD" and self.remaining <= 0:
            raise BudgetExceeded("download budget reached")
        resp = self.client.request(
            method,
            url,
            params={**(params or {}), **(secret_params or {})},
            headers={**(headers or {}), **(secret_headers or {})},
            max_bytes=None if method == "HEAD" else self.remaining,
        )
        self.used_bytes += len(resp.body)
        public = url + ("?" + urlencode(params) if params else "")
        return Fetched(resp, public)
