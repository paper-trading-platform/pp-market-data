"""Resumable, checksum-verified downloader for Binance public data (plan A).

A person runs it, not an agent. It fetches the monthly (or daily) `aggTrades` archives
from data.binance.vision, one file at a time:

- each archive's `.CHECKSUM` is fetched first; the zip goes to `<name>.zip.part` and is
  resumed with an HTTP `Range` request if a try was cut. A server that answers a `Range`
  request with the whole file (status 200) makes the file start over, never append;
- the SHA-256 of the finished file must match, then it is renamed into place and the
  checksum is kept next to it as `<name>.zip.CHECKSUM`. A wrong body is deleted and
  fetched again, three times at most;
- a file that is already here and matches its saved checksum is skipped without any
  request; a month the server does not publish (404) is reported as missing;
- at least one second between requests to the real host, a 20 second timeout, a backoff on
  429 and 5xx, and a generic User-Agent (no name, no e-mail).

Standard library only. No secrets: the data is public.
"""

import hashlib
import re
import shutil
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, timedelta
from http.client import HTTPException
from pathlib import Path
from typing import IO, Any
from urllib.parse import urlsplit

DEFAULT_BASE_URL = "https://data.binance.vision/data/spot"
REAL_HOST = "data.binance.vision"
USER_AGENT = "paper-trading-uni-project-download/0.1"  # generic: no name, no e-mail
TIMEOUT_S = 20
MIN_GAP_S = 1.0
RETRY_STATUSES = (429, 500, 502, 503, 504)
BLOCK_STATUSES = (403, 418)  # the host is refusing us: stop, do not retry
RETRY_AFTER_CAP_S = 120
MAX_RETRIES = 3  # backoff retries of one request
MAX_BAD_BODIES = 3  # downloads whose checksum was wrong
MAX_CUTS = 4  # tries that ended early (a cut connection) before the file is given up on
MAX_FAILED_IN_A_ROW = 3  # then the run stops: the host may be throttling or blocking us
MIN_RATE_BPS = 16 * 1024  # slower than this over RATE_WINDOW_S counts as a stalled body
RATE_WINDOW_S = 60.0
MAX_FILES = 5000
CHUNK = 1 << 16
DISK_MARGIN = 1 << 30  # keep 1 GB free beyond what the download needs

_BLOCKED_HINT = (
    "Stopping: the host has blocked or is throttling this client; wait, then run the same "
    "command again."
)
_DISK_HINT = "Stopping; fix it and run the same command again."
_STREAK_HINT = (
    "The host may be throttling or blocking this client, or the network is down; finished "
    "files are kept, run the same command again later."
)
_MONTH = re.compile(r"([0-9]{4})-([0-9]{2})")
_HASH = re.compile(r"[0-9a-fA-F]{64}")


class Unreachable(Exception):
    """The host could not be reached at all (nothing has worked yet)."""

    def __init__(self, netloc: str, reason: str) -> None:
        super().__init__(f"{netloc} ({reason})")
        self.netloc = netloc
        self.reason = reason


class _Gone(Exception):
    """A request that fails for good (after its retries): the text says why."""


class _Cut(Exception):
    """A transfer that ended early: a cut connection, a stall or a crawl. The part is kept
    and the file is resumed."""


class _Blocked(Exception):
    """The host is refusing this client (403, 418): the whole run stops."""


class _SameHostRedirect(urllib.request.HTTPRedirectHandler):
    """Follow a redirect only to the same host and only over http(s)."""

    def __init__(self, host: str) -> None:
        self.host = host

    def redirect_request(
        self, req: Any, fp: Any, code: Any, msg: Any, headers: Any, newurl: str
    ) -> Any:
        target = urlsplit(newurl)
        if target.scheme not in ("http", "https") or (target.hostname or "").lower() != self.host:
            return None  # the 3xx is then returned as it is, and counts as a failure
        return super().redirect_request(req, fp, code, msg, headers, newurl)


# ---------------------------------------------------------------- what to fetch


@dataclass(frozen=True)
class FileSpec:
    symbol: str
    period: str  # YYYY-MM, or YYYY-MM-DD for daily
    daily: bool

    @property
    def name(self) -> str:
        return f"{self.symbol}-aggTrades-{self.period}.zip"

    @property
    def path(self) -> str:
        return f"{'daily' if self.daily else 'monthly'}/aggTrades/{self.symbol}/{self.name}"


def periods(start: str, end: str, daily: bool) -> list[str]:
    """Every month (or day) from start to end, inclusive."""
    try:
        if daily:
            if len(start) != 10 or len(end) != 10:
                raise ValueError("daily periods are YYYY-MM-DD")
            d, last = date.fromisoformat(start), date.fromisoformat(end)
            if d > last:
                raise ValueError(f"--from {start} is after --to {end}")
            if (last - d).days >= MAX_FILES:
                raise ValueError(f"too many files: more than {MAX_FILES} days")
            out = []
            while d <= last:
                out.append(d.isoformat())
                d += timedelta(days=1)
            return out
        a, b = _MONTH.fullmatch(start), _MONTH.fullmatch(end)
        if not a or not b:
            raise ValueError("monthly periods are YYYY-MM")
        (ya, ma), (yb, mb) = (int(a[1]), int(a[2])), (int(b[1]), int(b[2]))
        if not (1 <= ma <= 12 and 1 <= mb <= 12):
            raise ValueError("a month is 01 to 12")
        if (ya, ma) > (yb, mb):
            raise ValueError(f"--from {start} is after --to {end}")
        if (yb - ya) * 12 + (mb - ma) >= MAX_FILES:
            raise ValueError(f"too many files: more than {MAX_FILES} months")
        out = []
        y, m = ya, ma
        while (y, m) <= (yb, mb):
            out.append(f"{y:04d}-{m:02d}")
            y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        return out
    except ValueError as e:
        raise ValueError(f"bad period {start!r} to {end!r}: {e}") from e


@dataclass
class Entry:
    spec: FileSpec
    state: str  # "present", "fetch", "missing" or "unknown" (the size could not be read)
    size: int = 0  # bytes on the server
    have: int = 0  # bytes of a partial file already here
    note: str = ""

    @property
    def remaining(self) -> int:
        return max(self.size - self.have, 0) if self.state != "present" else 0


@dataclass
class Summary:
    fetched: int = 0
    skipped: int = 0
    missing: int = 0
    failed: int = 0
    bytes: int = 0
    seconds: float = 0.0
    not_fetched: int = 0  # left out because --max-gb would be exceeded
    aborted: bool = False  # stopped early: blocked, a disk error, or too many failures in a row
    interrupted: bool = False  # Ctrl+C
    problems: list[str] = field(default_factory=list)


def sha256_of(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def _read_hash(text: str) -> str | None:
    first = text.split()[0] if text.split() else ""
    return first.lower() if _HASH.fullmatch(first) else None


# ---------------------------------------------------------------- the downloader


class _Resp:
    def __init__(self, status: int, headers: Any, raw: Any) -> None:
        self.status = status
        self.headers = headers
        self.raw = raw

    def read(self, n: int) -> bytes:
        """Up to n bytes, returning as soon as some arrive (read1), so a slow body is seen."""
        reader = getattr(self.raw, "read1", self.raw.read)
        data: bytes = reader(n)
        return data

    def close(self) -> None:
        self.raw.close()


class Downloader:
    def __init__(
        self,
        base_url: str,
        dest: Path,
        *,
        min_gap: float = MIN_GAP_S,
        timeout: float = TIMEOUT_S,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        say: Callable[[str], None] = lambda _m: None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.dest = Path(dest)
        parts = urlsplit(self.base_url)
        host = (parts.hostname or "").lower()
        if parts.scheme not in ("http", "https") or not host:
            raise ValueError(f"the base URL must be http(s)://host/...: {base_url!r}")
        self.netloc = f"{host}:{parts.port}" if parts.port else host
        # the real host is never hit faster than one request a second
        self.min_gap = max(min_gap, MIN_GAP_S) if host == REAL_HOST else min_gap
        self._opener = urllib.request.build_opener(_SameHostRedirect(host))
        self.timeout = timeout
        self._clock = clock
        self._sleep = sleep
        self._say = say
        self._last: float | None = None
        self._worked = False

    # -------------------------------------------------------- one request

    def _request(self, method: str, url: str, headers: dict[str, str] | None = None) -> _Resp:
        """One HTTP request with the gap, the retries and the backoff. A 4xx other than 429
        is returned as it is; a 429 or 5xx that outlasts the retries is returned too."""
        attempt = 0
        while True:
            if self._last is not None:
                wait = self.min_gap - (self._clock() - self._last)
                if wait > 0:
                    self._sleep(wait)
            self._last = self._clock()
            req = urllib.request.Request(  # noqa: S310  http(s) only, built from the base URL
                url, method=method, headers={"User-Agent": USER_AGENT, **(headers or {})}
            )
            try:
                raw = self._opener.open(req, timeout=self.timeout)
                self._worked = True
                return _Resp(raw.status, raw.headers, raw)
            except urllib.error.HTTPError as e:
                self._worked = True
                if e.code in RETRY_STATUSES and attempt < MAX_RETRIES:
                    delay = self._delay(attempt, e.headers.get("Retry-After"))
                    e.close()
                    self._sleep(delay)
                    attempt += 1
                    continue
                return _Resp(e.code, e.headers, e)
            except (urllib.error.URLError, OSError, HTTPException) as e:
                reason = type(getattr(e, "reason", e)).__name__
                if not self._worked:
                    raise Unreachable(self.netloc, reason) from e
                if attempt < MAX_RETRIES:
                    self._backoff(attempt)
                    attempt += 1
                    continue
                raise _Gone(f"cannot reach {self.netloc} ({reason})") from e

    def _delay(self, attempt: int, retry_after: str | None = None) -> float:
        """The backoff before a retry: it doubles, and a Retry-After in seconds is honoured
        (up to two minutes)."""
        delay: float = max(self.min_gap, 0.01) * 2**attempt
        if retry_after and retry_after.strip().isdigit():
            delay = max(delay, min(int(retry_after), RETRY_AFTER_CAP_S))
        return delay

    def _backoff(self, attempt: int) -> None:
        self._sleep(self._delay(attempt))

    def _text(self, url: str) -> tuple[int, str]:
        resp = self._request("GET", url)
        try:
            return resp.status, resp.read(1 << 16).decode("utf-8", "replace")
        except (OSError, HTTPException) as e:  # a stall or a reset while reading the body
            raise _Gone(f"reading from {self.netloc} failed ({type(e).__name__})") from e
        finally:
            resp.close()

    # -------------------------------------------------------- planning

    def _local(self, spec: FileSpec) -> tuple[Path, Path, Path]:
        final = self.dest / spec.symbol / spec.name
        return final, final.with_name(spec.name + ".CHECKSUM"), final.with_name(spec.name + ".part")

    def _verified_here(self, spec: FileSpec) -> bool:
        final, side, _ = self._local(spec)
        if not (final.is_file() and side.is_file()):
            return False
        saved = _read_hash(side.read_text(encoding="utf-8", errors="replace"))
        return saved is not None and sha256_of(final) == saved

    def plan(self, files: list[FileSpec]) -> list[Entry]:
        """What a run would do. A file already here that matches its saved checksum needs no
        request; every other file costs one HEAD request for its size."""
        entries = []
        for spec in files:
            if self._local(spec)[0].is_file():
                self._say(f"checking {spec.name} (already here)")
            if self._verified_here(spec):
                entries.append(Entry(spec, "present", note="verified"))
                continue
            _, _, part = self._local(spec)
            have = part.stat().st_size if part.is_file() else 0
            try:
                resp = self._request("HEAD", f"{self.base_url}/{spec.path}")
            except _Gone as e:
                entries.append(Entry(spec, "unknown", have=have, note=str(e)))
                continue
            resp.close()
            if resp.status == 404:
                entries.append(Entry(spec, "missing", note="not published"))
            elif resp.status == 200 and int(resp.headers.get("Content-Length", "0") or 0) > 0:
                entries.append(Entry(spec, "fetch", int(resp.headers["Content-Length"]), have))
            elif resp.status == 200:
                entries.append(Entry(spec, "unknown", have=have, note="the server gave no size"))
            else:
                entries.append(Entry(spec, "unknown", have=have, note=f"HTTP {resp.status}"))
        return entries

    # -------------------------------------------------------- running

    def run(self, entries: list[Entry], max_bytes: int | None = None) -> Summary:
        s = Summary()
        started = self._clock()
        in_a_row = 0
        try:
            for i, e in enumerate(entries):
                if e.state == "present":
                    s.skipped += 1
                    continue
                if e.state == "missing":
                    s.missing += 1
                    s.problems.append(f"missing: {e.spec.name} is not published")
                    continue
                if max_bytes is not None and s.bytes + e.remaining > max_bytes:
                    self._stop_for_budget(s, entries[i:], e.spec.name)
                    break
                try:
                    outcome, got, note = self._fetch(e.spec)
                except _Blocked as b:
                    self._abort(s, f"failed: {e.spec.name}: {b}. {_BLOCKED_HINT}")
                    break
                except OSError as err:  # a local error: the disk is full, a file is locked...
                    self._abort(
                        s, f"failed: {e.spec.name}: cannot write to disk ({err}). {_DISK_HINT}"
                    )
                    break
                s.bytes += got
                if outcome == "fetched":
                    s.fetched += 1
                    in_a_row = 0
                elif outcome == "missing":
                    s.missing += 1
                    s.problems.append(f"missing: {e.spec.name} {note}")
                    in_a_row = 0
                else:
                    s.failed += 1
                    s.problems.append(f"failed: {e.spec.name}: {note}")
                    in_a_row += 1
                    if in_a_row >= MAX_FAILED_IN_A_ROW:
                        self._abort(
                            s, f"stopped: {in_a_row} files in a row failed. {_STREAK_HINT}", False
                        )
                        break
                rest = entries[i + 1 :]
                if (
                    max_bytes is not None
                    and s.bytes >= max_bytes
                    and any(x.state in ("fetch", "unknown") for x in rest)
                ):
                    self._stop_for_budget(
                        s, rest, None
                    )  # a size was unknown: checked after the fact
                    break
        except KeyboardInterrupt:
            s.interrupted = True
            s.problems.append(
                "interrupted: partial files are kept; run the same command again to resume"
            )
        s.seconds = self._clock() - started
        return s

    @staticmethod
    def _abort(s: Summary, message: str, count_failed: bool = True) -> None:
        s.failed += 1 if count_failed else 0
        s.aborted = True
        s.problems.append(message)

    @staticmethod
    def _stop_for_budget(s: Summary, rest: list[Entry], name: str | None) -> None:
        s.not_fetched = sum(1 for x in rest if x.state in ("fetch", "unknown"))
        why = f"would be exceeded by {name}" if name else "is reached"
        s.problems.append(f"stopped: the --max-gb budget {why}; {s.not_fetched} files not fetched")

    def _fetch(self, spec: FileSpec) -> tuple[str, int, str]:
        """(outcome, bytes received this run, note). Outcomes: fetched, missing, failed."""
        final, side, part = self._local(spec)
        final.parent.mkdir(parents=True, exist_ok=True)
        try:
            status, text = self._text(f"{self.base_url}/{spec.path}.CHECKSUM")
        except _Gone as e:
            return "failed", 0, str(e)
        if status in BLOCK_STATUSES:
            raise _Blocked(f"HTTP {status} from {self.netloc}")
        if status == 404:
            return "missing", 0, "(its checksum file is not published)"
        expected = _read_hash(text) if status == 200 else None
        if expected is None:
            return "failed", 0, f"the checksum file is not usable (HTTP {status})"
        self._say(f"fetching {spec.name}")
        received = bad = cuts = 0
        while True:
            try:
                result = self._transfer(spec, part)
            except _Gone as e:
                return "failed", received, str(e)
            if isinstance(result, str):  # "gone": the archive is not on the server
                return "failed", received, "the archive is not on the server"
            got, how = result
            received += got
            if how == "cut":
                cuts += 1
                if cuts > MAX_CUTS:
                    return (
                        "failed",
                        received,
                        f"the connection was cut {cuts} times (partial file kept)",
                    )
                self._backoff(cuts - 1)
                continue
            if not part.is_file():
                return "failed", received, "the downloaded file vanished"
            if sha256_of(part) == expected:
                part.replace(final)
                side.write_text(f"{expected}  {spec.name}\n", encoding="utf-8", newline="\n")
                self._say(f"fetched {spec.name} ({final.stat().st_size} bytes)")
                return "fetched", received, ""
            part.unlink()
            bad += 1
            if bad >= MAX_BAD_BODIES:
                return "failed", received, f"checksum does not match after {bad} downloads"
            self._backoff(bad - 1)

    def _transfer(self, spec: FileSpec, part: Path) -> tuple[int, str] | str:
        """One GET of the archive into `part`, resuming it when it has bytes. Returns
        (bytes received, "done" or "cut"), or "gone" when the server does not have the file."""
        have = part.stat().st_size if part.is_file() else 0
        headers = {"Range": f"bytes={have}-"} if have else {}
        resp = self._request("GET", f"{self.base_url}/{spec.path}", headers)
        try:
            if resp.status in BLOCK_STATUSES:
                raise _Blocked(f"HTTP {resp.status} from {self.netloc}")
            if resp.status == 404:
                return "gone"
            if resp.status == 416:  # the part is as long as the file, or longer
                return (0, "done") if have else "gone"
            if resp.status not in (200, 206):
                raise _Gone(f"HTTP {resp.status}")
            mode = "ab"
            if resp.status == 200:
                mode = "wb"  # the whole file came back (no Range support): start over
            elif not _starts_at(resp.headers.get("Content-Range", ""), have):
                part.unlink(missing_ok=True)
                return (0, "cut")
            promised = int(resp.headers.get("Content-Length", "-1") or -1)
            got = 0
            try:
                with part.open(mode) as out:  # an OSError here is local: it is not caught
                    got = _copy(resp, out, self._clock)
            except _Cut:
                return (_size_after(part, have, mode), "cut")
            return (got, "cut" if 0 <= promised != got else "done")
        finally:
            resp.close()


def _starts_at(content_range: str, start: int) -> bool:
    m = re.match(r"bytes (\d+)-", content_range)
    return m is not None and int(m.group(1)) == start


def _copy(resp: _Resp, out: IO[bytes], clock: Callable[[], float] = time.monotonic) -> int:
    """Stream the body into `out`. A read that fails, or a body that crawls below
    MIN_RATE_BPS over a RATE_WINDOW_S window, raises _Cut (the caller resumes). A failed
    write is a local error and propagates as an OSError."""
    got = 0
    window_start, window_bytes = clock(), 0
    while True:
        try:
            chunk = resp.read(CHUNK)
        except (OSError, HTTPException) as e:
            raise _Cut(type(e).__name__) from e
        if not chunk:
            return got
        out.write(chunk)
        got += len(chunk)
        window_bytes += len(chunk)
        now = clock()
        if now - window_start >= RATE_WINDOW_S:
            if window_bytes < MIN_RATE_BPS * (now - window_start):
                raise _Cut("the body is arriving too slowly")
            window_start, window_bytes = now, 0


def _size_after(part: Path, have: int, mode: str) -> int:
    size = part.stat().st_size if part.is_file() else 0
    return max(size - (have if mode == "ab" else 0), 0)


# ---------------------------------------------------------------- disk space


def free_bytes(path: Path) -> int:
    """Free space on the disk that holds `path` (or its nearest parent that exists)."""
    p = path
    while not p.exists() and p != p.parent:
        p = p.parent
    return int(shutil.disk_usage(p).free)
