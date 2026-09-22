"""Shared asynchronous HTTP client for source ingestion.

One implementation of timeouts, retries (exponential backoff with full jitter,
Retry-After), bounded concurrency and request pacing, used by every source.
Only GET is supported: ingestion never writes to a source.
"""

import asyncio
import email.utils
import logging
import random
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import TracebackType
from typing import Self

import httpx2

logger = logging.getLogger(__name__)

# 408 Request Timeout, 429 Too Many Requests and the transient 5xx family.
RETRYABLE_STATUSES = frozenset({408, 429, 500, 502, 503, 504})

type Sleep = Callable[[float], Awaitable[None]]
type WallClock = Callable[[], datetime]
type MonotonicClock = Callable[[], float]
type QueryParams = Mapping[str, str | int]


def utc_now() -> datetime:
    return datetime.now(UTC)


class HttpFetchError(Exception):
    """A request could not be completed (retries exhausted or not retryable)."""

    def __init__(
        self,
        message: str,
        *,
        category: str,
        url: str,
        attempts: int,
        status: int | None = None,
    ) -> None:
        super().__init__(message)
        self.category = category
        self.url = url
        self.attempts = attempts
        self.status = status


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 5
    backoff_base_seconds: float = 1.0
    backoff_max_seconds: float = 60.0
    retry_after_max_seconds: float = 300.0
    retryable_statuses: frozenset[int] = RETRYABLE_STATUSES

    def is_retryable_status(self, status: int) -> bool:
        return status in self.retryable_statuses

    def backoff_seconds(self, attempt: int, rng: random.Random) -> float:
        """Full-jitter exponential backoff before retrying after failed `attempt` (1-based)."""
        ceiling = min(self.backoff_max_seconds, self.backoff_base_seconds * 2 ** (attempt - 1))
        return rng.uniform(0, ceiling)


def parse_retry_after(value: str | None, now: datetime) -> float | None:
    """Seconds to wait per a Retry-After header (delta-seconds or HTTP-date); None if unusable."""
    if value is None:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - now).total_seconds())


@dataclass
class RequestStats:
    """Counters aggregated for the run manifest."""

    logical_requests: int = 0
    attempts: int = 0
    retries: int = 0
    bytes_received: int = 0
    responses_by_status: Counter[int] = field(default_factory=Counter)
    transport_errors: Counter[str] = field(default_factory=Counter)


@dataclass(frozen=True)
class HttpResponse:
    url: str
    status: int
    content_type: str | None
    body: bytes
    attempts: int
    fetched_at: datetime
    elapsed_ms: int


class HttpClient:
    def __init__(
        self,
        *,
        user_agent: str,
        connect_timeout: float,
        read_timeout: float,
        total_timeout: float,
        retry: RetryPolicy,
        max_concurrency: int,
        min_interval_seconds: float,
        run_id: str,
        source: str,
        max_requests: int | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
        sleep: Sleep = asyncio.sleep,
        wall_clock: WallClock = utc_now,
        monotonic: MonotonicClock = time.monotonic,
        rng: random.Random | None = None,
    ) -> None:
        self._client = httpx2.AsyncClient(
            headers={"User-Agent": user_agent, "Accept": "application/json"},
            timeout=httpx2.Timeout(read_timeout, connect=connect_timeout),
            limits=httpx2.Limits(
                max_connections=max_concurrency, max_keepalive_connections=max_concurrency
            ),
            follow_redirects=False,
            transport=transport,
        )
        self._total_timeout = total_timeout
        self._retry = retry
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._min_interval = min_interval_seconds
        self._pace_lock = asyncio.Lock()
        self._next_start = 0.0
        self._run_id = run_id
        self._source = source
        self._max_requests = max_requests
        self._sleep = sleep
        self._wall_clock = wall_clock
        self._monotonic = monotonic
        self._rng = rng if rng is not None else random.Random()  # noqa: S311
        self.stats = RequestStats()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self._client.aclose()

    async def _pace(self) -> None:
        """Space request starts at least `min_interval_seconds` apart (across all tasks)."""
        if self._min_interval <= 0:
            return
        async with self._pace_lock:
            wait = self._next_start - self._monotonic()
            if wait > 0:
                await self._sleep(wait)
            self._next_start = max(self._monotonic(), self._next_start) + self._min_interval

    def _log(self, level: int, event: str, **fields: object) -> None:
        logger.log(level, event, extra={"run_id": self._run_id, "source": self._source, **fields})

    async def get(
        self, url: str, params: QueryParams | None = None, *, endpoint_family: str
    ) -> HttpResponse:
        """GET with retries. Returns the final response for any non-retryable status;
        the caller decides what a 4xx means for its endpoint. Payloads are never logged."""
        request = self._client.build_request("GET", url, params=dict(params or {}))
        log_url = str(request.url)
        self.stats.logical_requests += 1
        max_attempts = self._retry.max_attempts
        for attempt in range(1, max_attempts + 1):
            if self._max_requests is not None and self.stats.attempts >= self._max_requests:
                raise HttpFetchError(
                    f"request budget of {self._max_requests} exhausted",
                    category="request_budget_exhausted",
                    url=log_url,
                    attempts=attempt - 1,
                )
            await self._pace()
            self.stats.attempts += 1
            started = self._monotonic()
            try:
                async with self._semaphore, asyncio.timeout(self._total_timeout):
                    response = await self._client.send(request)
            except (httpx2.TransportError, TimeoutError) as exc:
                elapsed_ms = round((self._monotonic() - started) * 1000)
                timed_out = isinstance(exc, httpx2.TimeoutException | TimeoutError)
                category = "timeout" if timed_out else "network"
                self.stats.transport_errors[type(exc).__name__] += 1
                if attempt == max_attempts:
                    self._log(
                        logging.ERROR,
                        "http_request",
                        endpoint_family=endpoint_family,
                        url=log_url,
                        attempt=attempt,
                        duration_ms=elapsed_ms,
                        outcome="failed",
                        error_category=category,
                        error=type(exc).__name__,
                    )
                    raise HttpFetchError(
                        f"{type(exc).__name__} after {attempt} attempts",
                        category=category,
                        url=log_url,
                        attempts=attempt,
                    ) from exc
                delay = self._retry.backoff_seconds(attempt, self._rng)
                self._log(
                    logging.WARNING,
                    "http_request",
                    endpoint_family=endpoint_family,
                    url=log_url,
                    attempt=attempt,
                    duration_ms=elapsed_ms,
                    outcome="retry",
                    error_category=category,
                    error=type(exc).__name__,
                    retry_delay_ms=round(delay * 1000),
                )
                self.stats.retries += 1
                await self._sleep(delay)
                continue

            elapsed_ms = round((self._monotonic() - started) * 1000)
            status = response.status_code
            body = response.content
            self.stats.responses_by_status[status] += 1
            self.stats.bytes_received += len(body)

            if self._retry.is_retryable_status(status):
                retry_after = parse_retry_after(
                    response.headers.get("Retry-After"), self._wall_clock()
                )
                too_long = (
                    retry_after is not None and retry_after > self._retry.retry_after_max_seconds
                )
                if attempt == max_attempts or too_long:
                    category = "retry_after_too_long" if too_long else "http_status"
                    self._log(
                        logging.ERROR,
                        "http_request",
                        endpoint_family=endpoint_family,
                        url=log_url,
                        status=status,
                        attempt=attempt,
                        duration_ms=elapsed_ms,
                        outcome="failed",
                        error_category=category,
                    )
                    raise HttpFetchError(
                        f"HTTP {status} after {attempt} attempts",
                        category=category,
                        url=log_url,
                        attempts=attempt,
                        status=status,
                    )
                delay = (
                    retry_after
                    if retry_after is not None
                    else self._retry.backoff_seconds(attempt, self._rng)
                )
                self._log(
                    logging.WARNING,
                    "http_request",
                    endpoint_family=endpoint_family,
                    url=log_url,
                    status=status,
                    attempt=attempt,
                    duration_ms=elapsed_ms,
                    outcome="retry",
                    retry_delay_ms=round(delay * 1000),
                    retry_after=retry_after is not None,
                )
                self.stats.retries += 1
                await self._sleep(delay)
                continue

            self._log(
                logging.DEBUG,
                "http_request",
                endpoint_family=endpoint_family,
                url=log_url,
                status=status,
                attempt=attempt,
                duration_ms=elapsed_ms,
                bytes=len(body),
                outcome="ok",
            )
            return HttpResponse(
                url=log_url,
                status=status,
                content_type=response.headers.get("Content-Type"),
                body=body,
                attempts=attempt,
                fetched_at=self._wall_clock(),
                elapsed_ms=elapsed_ms,
            )
        raise AssertionError("unreachable")  # pragma: no cover
