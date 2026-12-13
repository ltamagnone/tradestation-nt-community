"""Strict /orders paging and /historicalorders reads (heal-async Task 1)."""
from __future__ import annotations

import asyncio
import logging
from unittest.mock import AsyncMock, MagicMock

import pytest

from tradestation_nt_community.http.client import BrokerReadError, TradeStationHttpClient

LOGGER = "tradestation_nt_community.http.client"
ACCOUNT_KEYS = "210TEST1,SIM9999999F"
TOKEN = "123456789:AAH-fake_token_for_tests_0123456789abc"


def _resp(data) -> MagicMock:
    r = MagicMock()
    r.status_code = 200
    r.text = str(data)
    r.json.return_value = data
    r.headers = {}
    return r


@pytest.fixture
def client():
    from datetime import datetime, timedelta, timezone
    c = TradeStationHttpClient(client_id="i", client_secret="s", refresh_token="r",
                               use_sandbox=True)
    c._access_token = "t"
    c.token_expiry = datetime.now(tz=timezone.utc) + timedelta(hours=1)
    return c


def _endless(client):
    n = {"i": 0}

    async def _get(url, **kw):
        n["i"] += 1
        return _resp({"Orders": [{"OrderID": str(n["i"])}], "NextToken": f"{TOKEN}{n['i']}"})

    client._httpx.get = AsyncMock(side_effect=_get)
    return n


def test_get_orders_strict_raises_at_page_cap(client, caplog):
    n = _endless(client)
    with pytest.raises(BrokerReadError, match=r"still paging after 20 pages \(20 orders\)") as exc:
        asyncio.run(client.get_orders(ACCOUNT_KEYS, strict=True))
    assert n["i"] == 20
    assert "[ORDERS-PAGE-CAP]" in caplog.text
    for secret in (*ACCOUNT_KEYS.split(","), TOKEN):
        assert secret not in str(exc.value)
        assert secret not in caplog.text


def test_get_orders_default_still_truncates(client, caplog):
    _endless(client)
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        out = asyncio.run(client.get_orders("A1"))
    assert len(out) == 20
    assert "[ORDERS-PAGE-CAP]" in caplog.text


def test_get_historical_orders_pages_and_since(client):
    client._httpx.get = AsyncMock(side_effect=[
        _resp({"Orders": [{"OrderID": "1"}], "NextToken": "tok"}),
        _resp({"Orders": [{"OrderID": "2"}]}),
    ])
    out = asyncio.run(client.get_historical_orders("A1", "11-07-2026"))
    assert [o["OrderID"] for o in out] == ["1", "2"]
    c1, c2 = client._httpx.get.call_args_list
    assert c1.args[0].endswith("/brokerage/accounts/A1/historicalorders")
    assert c1.kwargs["params"]["since"] == "11-07-2026"
    assert "nextToken" not in c1.kwargs["params"]
    assert c2.kwargs["params"]["nextToken"] == "tok"
    assert c2.kwargs["params"]["since"] == "11-07-2026"


@pytest.mark.parametrize("historical", [False, True], ids=["current", "historical"])
def test_strict_order_paging_assumes_distinct_opaque_tokens(client, monkeypatch, historical):
    """The fixture assumes each non-final page has a new non-empty string token."""
    rows = [{"OrderID": str(n)} for n in range(1, 4)]
    tokens = ["a+/=", " b%20== "]
    get = AsyncMock(side_effect=[
        _resp({"Orders": [rows[0]], "NextToken": tokens[0]}),
        _resp({"Orders": [rows[1]], "NextToken": tokens[1]}),
        _resp({"Orders": [rows[2]]}),
    ])
    monkeypatch.setattr(client._httpx, "get", get)

    if historical:
        out = asyncio.run(client.get_historical_orders("A1", "11-07-2026"))
    else:
        out = asyncio.run(client.get_orders("A1", strict=True))

    assert out == rows
    params = [call.kwargs["params"] for call in get.await_args_list]
    assert len(params) == 3 and "nextToken" not in params[0]
    assert [page["nextToken"] for page in params[1:]] == tokens


def test_get_historical_orders_cap_raises(client):
    _endless(client)
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_historical_orders("A1", "11-07-2026"))


def test_get_historical_orders_errors_body_raises(client, monkeypatch):
    monkeypatch.setattr(TradeStationHttpClient, "_READ_RETRY_DELAYS", (0.0, 0.0))
    client._httpx.get = AsyncMock(return_value=_resp(
        {"Errors": [{"AccountID": "A1", "Error": "ServiceUnavailable"}]}))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_historical_orders("A1", "11-07-2026"))


@pytest.mark.parametrize("tokens", [[{"invalid": TOKEN}], [TOKEN, TOKEN]])
@pytest.mark.parametrize("historical", [False, True], ids=["current", "historical"])
def test_strict_orders_reject_bad_continuations(client, monkeypatch, tokens, historical):
    get = AsyncMock(side_effect=[_resp({"Orders": [], "NextToken": token}) for token in tokens])
    monkeypatch.setattr(client._httpx, "get", get)
    with pytest.raises(BrokerReadError, match="invalid or repeated continuation token") as exc:
        if historical:
            asyncio.run(client.get_historical_orders(ACCOUNT_KEYS, "11-07-2026"))
        else:
            asyncio.run(client.get_orders(ACCOUNT_KEYS, strict=True))
    assert get.await_count == len(tokens)
    assert ("/historicalorders" if historical else "/orders") in str(exc.value)
    for secret in (*ACCOUNT_KEYS.split(","), TOKEN):
        assert secret not in str(exc.value)


def test_strict_positions_reject_an_incomplete_book(client, monkeypatch):
    get = AsyncMock(return_value=_resp({"Positions": [], "NextToken": "more"}))
    monkeypatch.setattr(client._httpx, "get", get)
    with pytest.raises(BrokerReadError, match="continuation token"):
        asyncio.run(client.get_positions("A1", strict=True))


@pytest.mark.parametrize("metadata", [{}, {"NextToken": "more"}])
def test_get_positions_without_strict_preserves_live_call(client, monkeypatch, metadata):
    rows = [{"AccountID": "A1", "Symbol": "MESZ26", "Quantity": "1", "LongShort": "Long"}]
    get = AsyncMock(return_value=_resp({"Positions": rows, **metadata}))
    monkeypatch.setattr(client._httpx, "get", get)

    assert asyncio.run(client.get_positions("A1")) == rows
    get.assert_awaited_once()
    assert get.await_args.args[0].endswith("/brokerage/accounts/A1/positions")
