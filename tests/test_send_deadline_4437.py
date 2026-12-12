"""OPEN_POINTS 4.437: an order sent under an operator approval never leaves after its deadline.

``place_order(send_deadline=)`` refuses the first send, the 401 resend and the 429 retry at or
after the deadline with ``OrderExpiredBeforeSendException`` (non-ambiguous: nothing was sent,
or TradeStation answered 401/429 before processing). Without a deadline nothing changes.
"""
from datetime import datetime as real_datetime
from datetime import timedelta, timezone
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpcore
import httpx
import pytest

from tradestation_nt_community.http import client as http_module
from tradestation_nt_community.http.client import (
    OrderExpiredBeforeSendException,
    OrderResponseAmbiguousException,
)
from tests.test_http_client import _mock_resp, http_client  # noqa: F401  (fixture)

T0 = real_datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
OK = {"Orders": [{"OrderID": "99", "Message": "Sent order"}]}


@pytest.fixture
def clock(http_client, monkeypatch):  # noqa: F811
    state = SimpleNamespace(now=T0, sleeps=[])

    class FakeDatetime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            return state.now if tz is not None else state.now.replace(tzinfo=None)

    async def sleep(seconds):
        state.sleeps.append(seconds)
        state.now += timedelta(seconds=seconds)

    monkeypatch.setattr(http_module, "datetime", FakeDatetime)
    monkeypatch.setattr(http_module, "asyncio", SimpleNamespace(sleep=sleep))
    # The fixture's token was minted with the real clock: keep it valid on the fake one.
    http_client.token_expiry = T0 + timedelta(hours=1)
    return state


def _rate_limited(retry_after):
    resp = _mock_resp(429)
    resp.headers = {"Retry-After": str(retry_after)}
    return resp


async def _place(client, **kw):
    return await client.place_order("SIM1", "CLZ26", "1", "Market", "Sell",
                                    closes_position_qty=3, **kw)


@pytest.mark.asyncio
async def test_429_retry_after_past_the_deadline_is_never_sent(http_client, clock):  # noqa: F811
    """The final-review reproduction: 1 s left, Retry-After 2 s -> no second POST."""
    http_client._httpx.post = AsyncMock(side_effect=[_rate_limited(2), _mock_resp(200, OK)])
    with pytest.raises(OrderExpiredBeforeSendException) as exc:
        await _place(http_client, send_deadline=T0 + timedelta(seconds=1))
    assert not isinstance(exc.value, OrderResponseAmbiguousException)
    assert "no order was placed" in str(exc.value)
    assert http_client._httpx.post.await_count == 1
    assert clock.sleeps == []


@pytest.mark.asyncio
async def test_429_retry_inside_the_deadline_is_sent(http_client, clock):  # noqa: F811
    http_client._httpx.post = AsyncMock(side_effect=[_rate_limited(2), _mock_resp(200, OK)])
    result = await _place(http_client, send_deadline=T0 + timedelta(seconds=5))
    assert result == OK
    assert http_client._httpx.post.await_count == 2
    assert clock.sleeps == [2.0]


@pytest.mark.asyncio
async def test_401_resend_after_a_slow_refresh_is_never_sent(http_client, clock):  # noqa: F811
    async def slow_refresh():
        clock.now += timedelta(seconds=3)
        http_client._access_token = "new"

    http_client.force_refresh = AsyncMock(side_effect=slow_refresh)
    http_client._httpx.post = AsyncMock(side_effect=[_mock_resp(401), _mock_resp(200, OK)])
    with pytest.raises(OrderExpiredBeforeSendException):
        await _place(http_client, send_deadline=T0 + timedelta(seconds=2))
    assert http_client._httpx.post.await_count == 1
    http_client.force_refresh.assert_awaited_once()


@pytest.mark.asyncio
async def test_deadline_already_passed_sends_nothing(http_client, clock):  # noqa: F811
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, OK))
    with pytest.raises(OrderExpiredBeforeSendException):
        await _place(http_client, send_deadline=T0)
    http_client._httpx.post.assert_not_awaited()


@pytest.mark.asyncio
async def test_without_a_deadline_the_retry_is_unchanged(http_client, clock):  # noqa: F811
    http_client._httpx.post = AsyncMock(side_effect=[_rate_limited(2), _mock_resp(200, OK)])
    assert await _place(http_client) == OK
    assert http_client._httpx.post.await_count == 2
    assert clock.sleeps == [2.0]
    assert "send_deadline" not in http_client._httpx.post.await_args.kwargs
    assert "extensions" not in http_client._httpx.post.await_args.kwargs
    assert "timeout" not in http_client._httpx.post.await_args.kwargs


@pytest.mark.asyncio
async def test_naive_deadline_is_refused_before_any_request(http_client, clock):  # noqa: F811
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, OK))
    with pytest.raises(ValueError):
        await _place(http_client, send_deadline=T0.replace(tzinfo=None) + timedelta(hours=1))
    http_client._httpx.post.assert_not_awaited()


# --- The last check runs inside httpcore, after connect, right before the first byte ----------
# Final review: a check before entering httpx let a slow connect or a pool reconnect carry the
# POST past the deadline. These tests run the real httpx/httpcore HTTP/1.1 path on an in-memory
# network backend that advances the fake clock while connecting and records every written byte.

class _Wire(httpcore.AsyncMockBackend):
    def __init__(self, clock):
        body = json.dumps(OK).encode()
        super().__init__([b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                          b"Content-Length: %d\r\n\r\n" % len(body), body])
        self.clock, self.connect_s, self.connects, self.written = clock, 0.0, 0, []
        self.dropped = False
        self.connect_timeouts = []
        # Round 2: each write takes the next of these seconds (0 when empty); a write longer
        # than its timeout stops at the timeout and raises, as anyio's fail_after does.
        self.write_s, self.write_timeouts, self.write_done = [], [], []
        # Round 3: before each write's timeout starts, the process stalls this long (0 when
        # empty): the gap between the trace hook sampling the clock and the write itself.
        self.stall_s = []

    async def connect_tcp(self, host, port, timeout=None, local_address=None,
                          socket_options=None):
        self.connects += 1
        self.connect_timeouts.append(timeout)
        self.clock.now += timedelta(seconds=self.connect_s)  # TCP + TLS take this long
        wire = self

        class Stream(httpcore.AsyncMockStream):
            async def write(self, buffer, timeout=None):
                if not buffer:
                    return
                wire.write_timeouts.append(timeout)
                wire.clock.now += timedelta(seconds=wire.stall_s.pop(0) if wire.stall_s else 0.0)
                took = wire.write_s.pop(0) if wire.write_s else 0.0
                if timeout is not None and took > timeout:
                    wire.clock.now += timedelta(seconds=timeout)
                    raise httpcore.WriteTimeout("timed out")
                wire.clock.now += timedelta(seconds=took)
                wire.written.append(bytes(buffer))
                wire.write_done.append(wire.clock.now)

            def get_extra_info(self, info):
                if info == "is_readable":  # the server closed the idle pooled connection
                    return wire.dropped
                return super().get_extra_info(info)

        return Stream(list(self._buffer))


@pytest.fixture
def wire(http_client, clock):  # noqa: F811
    wire = _Wire(clock)
    transport = httpx.AsyncHTTPTransport()
    transport._pool = httpcore.AsyncConnectionPool(network_backend=wire)
    http_client._httpx = httpx.AsyncClient(transport=transport)
    return wire


@pytest.mark.asyncio
async def test_deadline_passing_during_connect_writes_no_byte(  # noqa: F811
        http_client, clock, wire):
    wire.connect_s = 2.0
    with pytest.raises(OrderExpiredBeforeSendException) as exc:
        await _place(http_client, send_deadline=T0 + timedelta(seconds=1))
    assert not isinstance(exc.value, OrderResponseAmbiguousException)
    assert wire.connects == 1 and wire.written == []


@pytest.mark.asyncio
async def test_reconnect_after_a_dropped_connection_never_sends_late(  # noqa: F811
        http_client, clock, wire):
    assert await _place(http_client, send_deadline=T0 + timedelta(hours=1)) == OK
    sent = list(wire.written)
    assert wire.connects == 1 and any(b"POST " in chunk for chunk in sent)

    # The pooled keep-alive connection is gone; the pool reconnects, slowly.
    wire.dropped, wire.connect_s = True, 2.0
    with pytest.raises(OrderExpiredBeforeSendException):
        await _place(http_client, send_deadline=clock.now + timedelta(seconds=1))
    assert wire.connects == 2 and wire.written == sent


@pytest.mark.asyncio
async def test_connect_inside_the_deadline_sends_and_parses(http_client, clock, wire):  # noqa: F811
    wire.connect_s = 0.5
    assert await _place(http_client, send_deadline=T0 + timedelta(seconds=4)) == OK
    assert any(b"POST " in chunk for chunk in wire.written)
    assert any(b'"Quantity": "1"' in chunk or b'"Quantity":"1"' in chunk for chunk in wire.written)


@pytest.mark.asyncio
async def test_without_a_deadline_a_slow_connect_still_sends(  # noqa: F811
        http_client, clock, wire):
    wire.connect_s = 30.0
    assert await _place(http_client) == OK
    assert any(b"POST " in chunk for chunk in wire.written)


# --- Round 2: the per-request timeouts follow the deadline; a floor below which nothing starts --

@pytest.mark.asyncio
async def test_pool_connect_and_write_timeouts_are_capped_at_the_time_left(  # noqa: F811
        http_client, clock):
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, OK))
    configured = http_client._httpx.timeout
    assert await _place(http_client, send_deadline=T0 + timedelta(seconds=7)) == OK
    timeout = http_client._httpx.post.await_args.kwargs["timeout"]
    assert (timeout.pool, timeout.connect, timeout.write) == (7.0, 7.0, 7.0)
    # Read runs after the order went out: capping it would only make the outcome unknown.
    assert timeout.read == configured.read


@pytest.mark.asyncio
async def test_time_left_above_the_configured_timeout_keeps_the_configured_one(  # noqa: F811
        http_client, clock):
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, OK))
    configured = http_client._httpx.timeout
    await _place(http_client, send_deadline=T0 + timedelta(hours=1))
    timeout = http_client._httpx.post.await_args.kwargs["timeout"]
    assert (timeout.pool, timeout.connect, timeout.read, timeout.write) == (
        configured.pool, configured.connect, configured.read, configured.write)


@pytest.mark.asyncio
async def test_less_than_the_floor_left_starts_no_request(http_client, clock):  # noqa: F811
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, OK))
    left = http_client._SEND_DEADLINE_FLOOR_S / 2
    with pytest.raises(OrderExpiredBeforeSendException):
        await _place(http_client, send_deadline=T0 + timedelta(seconds=left))
    http_client._httpx.post.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [httpx.ConnectTimeout, httpx.PoolTimeout])
async def test_connect_cut_short_by_the_deadline_reports_not_sent(  # noqa: F811
        http_client, clock, error):
    async def slow_connect(*args, **kwargs):
        clock.now += timedelta(seconds=kwargs["timeout"].connect)
        raise error("timed out")

    http_client._httpx.post = AsyncMock(side_effect=slow_connect)
    with pytest.raises(OrderExpiredBeforeSendException) as exc:
        await _place(http_client, send_deadline=T0 + timedelta(seconds=3))
    assert isinstance(exc.value.__cause__, error)
    assert http_client._httpx.post.await_count == 1


@pytest.mark.asyncio
async def test_connect_timeout_long_before_the_deadline_keeps_its_own_error(  # noqa: F811
        http_client, clock):
    http_client._httpx.post = AsyncMock(side_effect=httpx.ConnectTimeout("timed out"))
    with pytest.raises(httpx.ConnectTimeout):
        await _place(http_client, send_deadline=T0 + timedelta(minutes=30))


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [httpx.ReadTimeout, httpx.WriteTimeout])
async def test_timeout_after_bytes_left_is_never_reported_as_not_sent(  # noqa: F811
        http_client, clock, error):
    """The request may have reached TradeStation: never the non-ambiguous 'not sent'."""
    async def late(*args, **kwargs):
        clock.now += timedelta(seconds=5)  # past the deadline
        raise error("timed out")

    http_client._httpx.post = AsyncMock(side_effect=late)
    with pytest.raises(error):
        await _place(http_client, send_deadline=T0 + timedelta(seconds=3))


@pytest.mark.asyncio
async def test_real_connect_gets_the_capped_timeout(http_client, clock, wire):  # noqa: F811
    wire.connect_s = 0.5
    assert await _place(http_client, send_deadline=T0 + timedelta(seconds=4)) == OK
    assert wire.connect_timeouts == [4.0]


# --- Round 2: the write timeout is re-capped when each write starts ------------------------------

def _body_written(wire):
    return any(b'"Quantity"' in chunk for chunk in wire.written)


@pytest.mark.asyncio
async def test_slow_connect_then_slow_write_never_sends_after_expiry(  # noqa: F811
        http_client, clock, wire):
    """Reviewer b: 0.5 s of a 1 s window spent connecting, then a 0.6 s write. Less than the
    floor is left once connected, so not one byte is written."""
    wire.connect_s, wire.write_s = 0.5, [0.6, 0.6]
    with pytest.raises(OrderExpiredBeforeSendException):
        await _place(http_client, send_deadline=T0 + timedelta(seconds=1))
    assert wire.connects == 1 and wire.written == []


@pytest.mark.asyncio
async def test_header_write_is_capped_at_the_time_left_after_connecting(  # noqa: F811
        http_client, clock, wire):
    """4 s window, 2.5 s connect, then a header write that would take 2 s: the write is cut
    at the time left minus the margin (an ambiguous WriteTimeout), never finished after it."""
    deadline = T0 + timedelta(seconds=4)
    margin = timedelta(seconds=http_client._SEND_WRITE_MARGIN_S)
    wire.connect_s, wire.write_s = 2.5, [2.0]
    with pytest.raises(httpx.WriteTimeout):
        await _place(http_client, send_deadline=deadline)
    # 1.5 s left minus the margin; not the 4 s sampled before connect.
    assert wire.write_timeouts == [pytest.approx(1.5 - margin.total_seconds())]
    assert wire.written == [] and clock.now == deadline - margin


@pytest.mark.asyncio
async def test_body_write_with_less_than_the_floor_left_is_not_started(  # noqa: F811
        http_client, clock, wire):
    """Reviewers a/b, round 3: the headers end 0.7 s before expiry (less than the floor). The
    body write is not started at all, so no stall before it can carry it past the deadline;
    the headers already left, so the error stays ambiguous."""
    deadline = T0 + timedelta(seconds=2.2)
    wire.write_s = [1.5, 0.0]
    with pytest.raises(httpx.WriteTimeout) as exc:
        await _place(http_client, send_deadline=deadline)
    assert not isinstance(exc.value, OrderExpiredBeforeSendException)
    assert wire.write_timeouts == [pytest.approx(2.2 - http_client._SEND_WRITE_MARGIN_S)]
    assert len(wire.written) == 1 and not _body_written(wire)


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["headers", "body"])
async def test_stall_between_the_hook_and_the_write_cannot_carry_it_past_expiry(  # noqa: F811
        http_client, clock, wire, phase):
    """Reviewers a/b, round 3: the hook samples the clock, then the process stalls (0.4 s,
    inside the margin) before the write starts and its relative timeout begins counting. The
    write that would take 2 s is cut before the deadline, never transmitted after it."""
    margin = http_client._SEND_WRITE_MARGIN_S
    if phase == "headers":
        deadline = T0 + timedelta(seconds=1.5)
        wire.stall_s, wire.write_s = [0.4], [2.0]
    else:
        deadline = T0 + timedelta(seconds=2.7)  # The body hook sees 1.2 s left.
        wire.stall_s, wire.write_s = [0.0, 0.4], [1.5, 2.0]
    with pytest.raises(httpx.WriteTimeout):
        await _place(http_client, send_deadline=deadline)
    assert clock.now <= deadline and not _body_written(wire)
    assert wire.write_timeouts[-1] == pytest.approx(
        (1.5 if phase == "headers" else 1.2) - margin)


@pytest.mark.asyncio
async def test_deadline_gone_after_the_headers_is_ambiguous_not_unsent(  # noqa: F811
        http_client, clock, wire):
    deadline = T0 + timedelta(seconds=3)
    wire.write_s = [2.5]  # The header write ends 0.5 s before the deadline: below the floor.
    with pytest.raises(httpx.WriteTimeout) as exc:
        await _place(http_client, send_deadline=deadline)
    assert not isinstance(exc.value, OrderExpiredBeforeSendException)
    assert len(wire.written) == 1 and not _body_written(wire)


@pytest.mark.asyncio
async def test_writes_inside_the_window_send_the_whole_order(  # noqa: F811
        http_client, clock, wire):
    deadline = T0 + timedelta(seconds=5)
    wire.connect_s, wire.write_s = 1.0, [0.5, 0.5]
    assert await _place(http_client, send_deadline=deadline) == OK
    assert _body_written(wire) and all(done <= deadline for done in wire.write_done)
    margin = http_client._SEND_WRITE_MARGIN_S
    assert wire.write_timeouts == [pytest.approx(4.0 - margin), pytest.approx(3.5 - margin)]


@pytest.mark.asyncio
async def test_without_a_deadline_writes_keep_the_configured_timeout(  # noqa: F811
        http_client, clock, wire):
    wire.write_s = [3.0, 3.0]
    assert await _place(http_client) == OK
    configured = http_client._httpx.timeout.write
    assert wire.write_timeouts == [configured, configured]
