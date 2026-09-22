import asyncio
import itertools
import logging
import random
from datetime import UTC, datetime

import httpx2
import pytest
from pncp_testkit import FakeClock

from procurement_intel.ingestion.http import (
    RETRYABLE_STATUSES,
    HttpClient,
    HttpFetchError,
    HttpResponse,
    RetryPolicy,
    parse_retry_after,
)

URL = "https://source.example/api/v1/things"


class MaxRng(random.Random):
    """Jitter source that always picks the upper bound, to assert exact backoff ceilings."""

    def uniform(self, a: float, b: float) -> float:
        return b


def make_client(
    handler: httpx2.MockTransport | httpx2.AsyncBaseTransport,
    clock: FakeClock,
    **overrides: object,
) -> HttpClient:
    values: dict[str, object] = {
        "user_agent": "bpi-tests/1.0",
        "connect_timeout": 1.0,
        "read_timeout": 1.0,
        "total_timeout": 5.0,
        "retry": RetryPolicy(max_attempts=4, backoff_base_seconds=1.0, backoff_max_seconds=5.0),
        "max_concurrency": 2,
        "min_interval_seconds": 0.0,
        "run_id": "run-test",
        "source": "test",
        "transport": handler,
        "sleep": clock.sleep,
        "wall_clock": clock.wall,
        "monotonic": clock.monotonic,
        "rng": MaxRng(),
    }
    values.update(overrides)
    return HttpClient(**values)  # type: ignore[arg-type]


def scripted(
    *answers: int | Exception | tuple[int, dict[str, str]],
) -> tuple[httpx2.MockTransport, list[httpx2.Request]]:
    """MockTransport answering with the given statuses/exceptions in order (last one repeats)."""
    seen: list[httpx2.Request] = []

    def handle(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        answer = answers[min(len(seen), len(answers)) - 1]
        if isinstance(answer, Exception):
            raise answer
        status, headers = answer if isinstance(answer, tuple) else (answer, {})
        return httpx2.Response(status, headers=headers, content=b'{"ok": true}')

    return httpx2.MockTransport(handle), seen


def get(client: HttpClient) -> HttpResponse:
    async def go() -> HttpResponse:
        async with client:
            return await client.get(URL, {"b": 2, "a": 1}, endpoint_family="things")

    return asyncio.run(go())


@pytest.mark.parametrize("status", sorted(RETRYABLE_STATUSES))
def test_retryable_statuses_are_retried_then_succeed(status: int) -> None:
    clock = FakeClock()
    transport, seen = scripted(status, 200)
    response = get(make_client(transport, clock))

    assert response.status == 200
    assert len(seen) == 2


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422, 501])
def test_definitive_statuses_are_not_retried(status: int) -> None:
    clock = FakeClock()
    transport, seen = scripted(status)
    response = get(make_client(transport, clock))

    assert response.status == status
    assert len(seen) == 1
    assert clock.sleeps == []


def test_exponential_backoff_with_ceiling() -> None:
    clock = FakeClock()
    transport, _ = scripted(503)
    with pytest.raises(HttpFetchError) as failure:
        get(make_client(transport, clock))

    # base 1s, doubling, capped at 5s; with MaxRng the jitter picks the ceiling.
    assert clock.sleeps == [1.0, 2.0, 4.0]
    assert failure.value.category == "http_status"
    assert failure.value.status == 503
    assert failure.value.attempts == 4


def test_jitter_stays_within_the_exponential_ceiling() -> None:
    policy = RetryPolicy(backoff_base_seconds=1.0, backoff_max_seconds=60.0)
    rng = random.Random(42)  # noqa: S311
    for attempt in range(1, 8):
        delays = [policy.backoff_seconds(attempt, rng) for _ in range(50)]
        assert all(0 <= d <= min(60.0, 2 ** (attempt - 1)) for d in delays)


def test_retry_after_seconds_is_respected() -> None:
    clock = FakeClock()
    transport, _ = scripted((429, {"Retry-After": "7"}), 200)
    get(make_client(transport, clock))

    assert clock.sleeps == [7.0]


def test_retry_after_http_date() -> None:
    now = datetime(2026, 9, 22, 12, 0, 0, tzinfo=UTC)
    assert parse_retry_after("Tue, 22 Sep 2026 12:00:30 GMT", now) == 30.0
    assert parse_retry_after("Tue, 22 Sep 2026 11:00:00 GMT", now) == 0.0
    assert parse_retry_after("soon", now) is None
    assert parse_retry_after(None, now) is None


def test_retry_after_beyond_cap_fails_instead_of_waiting_less() -> None:
    clock = FakeClock()
    transport, seen = scripted((429, {"Retry-After": "3600"}))
    client = make_client(transport, clock, retry=RetryPolicy(retry_after_max_seconds=300))
    with pytest.raises(HttpFetchError) as failure:
        get(client)

    assert failure.value.category == "retry_after_too_long"
    assert len(seen) == 1


def test_network_errors_and_read_timeouts_are_retried() -> None:
    clock = FakeClock()
    transport, seen = scripted(httpx2.ConnectError("refused"), httpx2.ReadTimeout("slow"), 200)
    response = get(make_client(transport, clock))

    assert response.status == 200
    assert len(seen) == 3


def test_persistent_timeouts_fail_with_timeout_category() -> None:
    clock = FakeClock()
    transport, _ = scripted(httpx2.ReadTimeout("slow"))
    with pytest.raises(HttpFetchError) as failure:
        get(make_client(transport, clock))

    assert failure.value.category == "timeout"


def test_total_timeout_bounds_a_slow_response() -> None:
    class Slow(httpx2.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
            await asyncio.sleep(5)
            return httpx2.Response(200)

    clock = FakeClock()
    client = make_client(Slow(), clock, total_timeout=0.02, retry=RetryPolicy(max_attempts=2))
    with pytest.raises(HttpFetchError) as failure:
        get(client)

    assert failure.value.category == "timeout"
    assert failure.value.attempts == 2


def test_user_agent_and_accept_headers_are_sent() -> None:
    clock = FakeClock()
    transport, seen = scripted(200)
    get(make_client(transport, clock))

    assert seen[0].headers["User-Agent"] == "bpi-tests/1.0"
    assert seen[0].headers["Accept"] == "application/json"
    assert str(seen[0].url) == f"{URL}?b=2&a=1"


def test_concurrency_is_bounded() -> None:
    in_flight = 0
    peak = 0

    class Tracking(httpx2.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.001)
            in_flight -= 1
            return httpx2.Response(200)

    async def go() -> None:
        async with make_client(Tracking(), FakeClock(), max_concurrency=2) as client:
            await asyncio.gather(*(client.get(URL, endpoint_family="t") for _ in range(10)))

    asyncio.run(go())
    assert peak == 2


def test_requests_are_paced_by_min_interval() -> None:
    clock = FakeClock()
    starts: list[float] = []

    def handle(request: httpx2.Request) -> httpx2.Response:
        starts.append(clock.monotonic())
        return httpx2.Response(200)

    async def go() -> None:
        client = make_client(httpx2.MockTransport(handle), clock, min_interval_seconds=0.5)
        async with client:
            for _ in range(4):
                await client.get(URL, endpoint_family="t")

    asyncio.run(go())
    assert [b - a for a, b in itertools.pairwise(starts)] == [0.5, 0.5, 0.5]


def test_request_budget_is_enforced() -> None:
    clock = FakeClock()
    transport, seen = scripted(200)

    async def go() -> None:
        async with make_client(transport, clock, max_requests=2) as client:
            await client.get(URL, endpoint_family="t")
            await client.get(URL, endpoint_family="t")
            await client.get(URL, endpoint_family="t")

    with pytest.raises(HttpFetchError) as failure:
        asyncio.run(go())
    assert failure.value.category == "request_budget_exhausted"
    assert len(seen) == 2


def test_stats_count_attempts_retries_and_statuses() -> None:
    clock = FakeClock()
    transport, _ = scripted(500, 502, 200)
    client = make_client(transport, clock)
    get(client)

    assert client.stats.logical_requests == 1
    assert client.stats.attempts == 3
    assert client.stats.retries == 2
    assert dict(client.stats.responses_by_status) == {500: 1, 502: 1, 200: 1}


def test_payloads_are_never_logged(caplog: pytest.LogCaptureFixture) -> None:
    marker = "SECRET-PAYLOAD-MARKER"

    def handle(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(503 if not caplog.records else 200, content=marker.encode())

    with caplog.at_level(logging.DEBUG):
        get(make_client(httpx2.MockTransport(handle), FakeClock()))

    assert caplog.records, "expected request events"
    for record in caplog.records:
        assert marker not in record.getMessage()
        assert all(marker not in str(value) for value in record.__dict__.values())
    ours = [r for r in caplog.records if r.name.startswith("procurement_intel")]
    assert {r.__dict__.get("run_id") for r in ours} == {"run-test"}
