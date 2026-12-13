"""Exercise the actual HTTP/1.1 write path without a socket or wall-clock sleeps."""

import json
import os
import ssl
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import h11
import httpcore
import httpx
import pytest
from httpcore._async.http11 import AsyncHTTP11Connection
from httpcore._backends.auto import AutoBackend

from tradestation_nt_community.http import client as ts


OK = {"Orders": [{"OrderID": "99"}]}


class Wire:
    def __init__(self):
        self.now = 100.0
        self.connects = 0
        self.writes = []
        self.timeouts = []
        self.stall = {}
        self.error = {}
        self.read_error = None
        self.responses = [self.response(200, OK)]

    @staticmethod
    def response(status, body, headers=b""):
        encoded = json.dumps(body).encode()
        return (b"HTTP/1.1 %d test\r\nContent-Length: %d\r\n%s\r\n%s"
                % (status, len(encoded), headers, encoded))

    async def connect(self, *args, **kwargs):
        self.connects += 1
        wire = self

        class Stream(httpcore.AsyncMockStream):
            async def write(self, buffer, timeout=None):
                if buffer:
                    wire.writes.append(bytes(buffer))
                    wire.timeouts.append(timeout)
                    error = wire.error.get(len(wire.writes))
                    if error:
                        raise error

            async def read(self, max_bytes, timeout=None):
                if wire.read_error:
                    wire.now = 106.0
                    raise wire.read_error
                return wire.responses.pop(0)

        return Stream([])


@pytest.fixture
def wire(monkeypatch):
    wire = Wire()
    for key in list(os.environ):
        if key.lower() in {"http_proxy", "https_proxy", "all_proxy", "no_proxy"}:
            monkeypatch.delenv(key)
    monkeypatch.setattr(ts, "monotonic", lambda: wire.now, raising=False)
    monkeypatch.setattr(AutoBackend, "connect_tcp", wire.connect)
    send_event = AsyncHTTP11Connection._send_event

    async def stall_before_write(self, event, timeout=None):
        wire.now += wire.stall.get(type(event), 0.0)
        await send_event(self, event, timeout=timeout)

    monkeypatch.setattr(AsyncHTTP11Connection, "_send_event", stall_before_write)
    return wire


@pytest.fixture
async def client(wire):
    client = ts.TradeStationHttpClient("test", "test", "test", use_sandbox=True)
    client._access_token = "test token"
    client.token_expiry = datetime.now(timezone.utc) + timedelta(hours=1)
    try:
        yield client
    finally:
        await client.close()


async def place(client, **kwargs):
    return await client.place_order("acct", "CLZ26", "1", "Market", "Buy", **kwargs)


@pytest.mark.parametrize(("phase", "writes"), [(h11.Request, 0), (h11.Data, 1)])
async def test_expiry_at_write_refuses_and_closes_incomplete_request(client, wire, phase, writes):
    wire.stall[phase] = 5.0
    with pytest.raises(Exception) as exc:
        await place(client, send_deadline=105.0)
    assert type(exc.value).__name__ == "OrderExpiredBeforeSendException"
    assert str(exc.value) == "approval deadline expired before this order write"
    assert len(wire.writes) == writes
    assert not any(b'"OrderType"' in data for data in wire.writes)
    wire.stall.clear()
    assert await place(client) == OK
    assert wire.connects == 2  # no later request can complete the expired request


async def test_body_timeout_is_recomputed_and_in_flight_error_is_ambiguous(client, wire):
    wire.stall = {h11.Request: 1.0, h11.Data: 2.0}
    wire.error[2] = httpcore.WriteTimeout("body already started")
    with pytest.raises(ts.OrderResponseAmbiguousException, match="SUBMIT-AMBIGUOUS"):
        await place(client, send_deadline=105.0)
    assert wire.timeouts == [4.0, 2.0]
    assert len(wire.writes) == 2
    assert wire.connects == 1


async def test_write_error_cannot_be_swallowed_into_a_401_retry(client, wire):
    wire.error[2] = httpcore.WriteError("body may be in flight")
    wire.responses = [wire.response(401, {}), wire.response(200, OK)]
    with pytest.raises(ts.OrderResponseAmbiguousException, match="SUBMIT-AMBIGUOUS"):
        await place(client, send_deadline=105.0)
    assert len(wire.writes) == 2
    assert len(wire.responses) == 2


async def test_expiry_after_401_refresh_refuses_resend(client, wire, monkeypatch):
    wire.responses = [wire.response(401, {})]

    async def refresh():
        wire.now = 105.0

    refresh_mock = AsyncMock(side_effect=refresh)
    monkeypatch.setattr(client, "force_refresh", refresh_mock)
    with pytest.raises(Exception) as exc:
        await place(client, send_deadline=105.0)
    assert type(exc.value).__name__ == "OrderExpiredBeforeSendException"
    assert str(exc.value) == "approval deadline expired before this order write"
    refresh_mock.assert_awaited_once()
    assert len(wire.writes) == 2


@pytest.mark.parametrize(("delay", "reason"), [
    (2, "approval deadline expired before this order write"),
    (5, "TradeStation rate limit wait would reach or exceed the approval deadline"),
], ids=["overslept", "wait-too-long"])
async def test_429_wait_expiring_before_retry_refuses_resend(
    client, wire, monkeypatch, delay, reason,
):
    wire.responses = [wire.response(429, {}, b"Retry-After: %d\r\n" % delay)]

    async def oversleep(_):
        wire.now = 105.0

    sleep = AsyncMock(side_effect=oversleep)
    monkeypatch.setattr(ts, "asyncio", SimpleNamespace(sleep=sleep))
    with pytest.raises(Exception) as exc:
        await place(client, send_deadline=105.0)
    assert type(exc.value).__name__ == "OrderExpiredBeforeSendException"
    assert str(exc.value) == reason
    assert sleep.await_count == (1 if delay < 5 else 0)
    assert len(wire.writes) == 2


async def test_retry_inside_window_reuses_confirm_id(client, wire, monkeypatch):
    wire.responses.insert(0, wire.response(429, {}, b"Retry-After: 1\r\n"))
    monkeypatch.setattr(ts, "asyncio", SimpleNamespace(sleep=AsyncMock()))
    assert await place(client, send_deadline=105.0) == OK
    assert len(wire.writes) == 4
    assert wire.writes[1] == wire.writes[3]


@pytest.mark.parametrize("error", [httpcore.ReadTimeout, ssl.SSLError])
async def test_read_error_after_deadline_is_ambiguous(client, wire, error):
    wire.read_error = error("response lost")
    with pytest.raises(ts.OrderResponseAmbiguousException, match="SUBMIT-AMBIGUOUS"):
        await place(client, send_deadline=105.0)
    assert len(wire.writes) == 2


@pytest.mark.parametrize("proxy_source", ["env", "mount"])
async def test_proxy_configuration_refuses_deadline_order(wire, monkeypatch, proxy_source):
    if proxy_source == "env":
        monkeypatch.setenv("HTTPS_PROXY", "http://proxy.invalid:8080")
    client = ts.TradeStationHttpClient("test", "test", "test", use_sandbox=True)
    client._access_token = "test token"
    client.token_expiry = datetime.now(timezone.utc) + timedelta(hours=1)
    post = AsyncMock(side_effect=AssertionError("order must not reach httpx"))
    monkeypatch.setattr(client._httpx, "post", post)
    if proxy_source == "mount":
        transport = httpx.AsyncHTTPTransport(proxy="http://proxy.invalid:8080")
        monkeypatch.setitem(client._httpx._mounts, httpx._utils.URLPattern("https://"), transport)
    try:
        with pytest.raises(ts.OrderExpiredBeforeSendException) as exc:
            await place(client, send_deadline=105.0)
    finally:
        await client.close()
    assert str(exc.value) == (
        "a proxy or HTTP transport override prevents enforcing the approval deadline"
    )
    post.assert_not_awaited()
    assert wire.connects == 0
