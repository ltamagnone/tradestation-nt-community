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

    async def connect_tcp(self, host, port, timeout=None, local_address=None,
                          socket_options=None):
        self.connects += 1
        self.clock.now += timedelta(seconds=self.connect_s)  # TCP + TLS take this long
        wire = self

        class Stream(httpcore.AsyncMockStream):
            async def write(self, buffer, timeout=None):
                wire.written.append(bytes(buffer))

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
    assert await _place(http_client, send_deadline=T0 + timedelta(seconds=1)) == OK
    assert any(b"POST " in chunk for chunk in wire.written)
    assert any(b'"Quantity": "1"' in chunk or b'"Quantity":"1"' in chunk for chunk in wire.written)


@pytest.mark.asyncio
async def test_without_a_deadline_a_slow_connect_still_sends(  # noqa: F811
        http_client, clock, wire):
    wire.connect_s = 30.0
    assert await _place(http_client) == OK
    assert any(b"POST " in chunk for chunk in wire.written)
