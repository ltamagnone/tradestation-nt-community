"""§217: a TradeStation read that fails must never look like "flat / no orders".

Incident 2026-10-19 15:35:08 CEST: ``GET /orders?status=Open`` answered HTTP 200 with
``{"Errors":[{"AccountID":"SIM2736556F","Error":"ServiceUnavailable"}]}`` and no ``Orders``
key. The adapter returned ``[]`` and the invariant check reported all 9 positions NAKED.

Rule: every read retries briefly (3 attempts, sleeps 0.5 s then 1.0 s) and then raises
``BrokerReadError``. A genuine empty reply (``{"Orders": []}``) stays ``[]``. Errors scoped to one
order (``get_orders_by_id`` NotFound) or one symbol (``get_quotes``) are data, not a failure.

Sync tests driving coroutines with ``asyncio.run`` so they run with or without pytest-asyncio.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

import tradestation_nt_community
from tradestation_nt_community.common.enums import TradeStationBarUnit
from tradestation_nt_community.execution import TradeStationExecutionClient as C
from tradestation_nt_community.http.client import BrokerReadError, TradeStationHttpClient

LOGGER = "tradestation_nt_community.http.client"
INCIDENT = {"Errors": [{"AccountID": "SIM2736556F", "Error": "ServiceUnavailable"}]}
O1 = {"OrderID": "1", "Status": "OPN"}


_JSON_NULL = object()  # a body that parses to JSON ``null``


def _resp(status: int = 200, data=None, *, bad_json: bool = False) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status
    resp.text = "null" if data is _JSON_NULL else str(data or "")
    if bad_json:
        resp.json.side_effect = ValueError("Expecting value")
    elif data is _JSON_NULL:
        resp.json.return_value = None
    else:
        resp.json.return_value = data if data is not None else {}
    resp.headers = {}
    return resp


@pytest.fixture
def client(monkeypatch):
    c = TradeStationHttpClient(client_id="i", client_secret="s", refresh_token="r",
                               use_sandbox=True)
    c._access_token = "tok"
    c.token_expiry = datetime.now(tz=timezone.utc) + timedelta(hours=1)
    c.sleeps = AsyncMock()
    monkeypatch.setattr("asyncio.sleep", c.sleeps)
    return c


def _get(client, *responses):
    client._httpx.get = AsyncMock(side_effect=list(responses))
    return client._httpx.get


def _warnings(caplog):
    return [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]


def _errors(caplog):
    return [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.ERROR]


# ----------------------------------------------------------------------------- the type
def test_broker_read_error_exported_with_endpoint_and_errors():
    assert tradestation_nt_community.BrokerReadError is BrokerReadError
    assert "BrokerReadError" in tradestation_nt_community.__all__
    e = BrokerReadError("GET /orders", [{"Error": "ServiceUnavailable"}])
    assert isinstance(e, Exception)
    assert e.endpoint == "GET /orders"
    assert e.errors == [{"Error": "ServiceUnavailable"}]
    assert "ServiceUnavailable" in str(e)


@pytest.mark.parametrize("args,suffix", [
    ((), ""),
    (([{}, {"Message": ""}],), ""),
    (([{}, {"Error": "ServiceUnavailable", "Message": "outage"}],),
     ": ServiceUnavailable: outage"),
    (([{"Error": "ServiceUnavailable"}], "HTTP 503"), ": HTTP 503"),
])
def test_broker_read_error_only_adds_a_diagnostic_when_present(args, suffix):
    endpoint = "GET /orders"
    error = BrokerReadError(endpoint, *args)
    assert str(error) == f"TradeStation read failed: {endpoint}{suffix}"
    assert error.endpoint == endpoint
    assert error.errors == (args[0] if args else [])


# ----------------------------------------------------------------------------- get_orders
def test_incident_body_three_times_raises_after_three_attempts(client, caplog):
    caplog.set_level(logging.WARNING, logger=LOGGER)
    get = _get(client, _resp(200, INCIDENT), _resp(200, INCIDENT), _resp(200, INCIDENT))
    with pytest.raises(BrokerReadError) as ei:
        asyncio.run(client.get_orders("SIM2736556F", status="Open"))
    assert get.await_count == 3
    assert ei.value.errors == INCIDENT["Errors"]
    assert "orders" in ei.value.endpoint
    assert [c.args[0] for c in client.sleeps.await_args_list] == [0.5, 1.0]
    assert len(_warnings(caplog)) == 3  # one per failed attempt, with the TS Error text
    assert all("ServiceUnavailable" in r.getMessage() for r in _warnings(caplog))
    assert len(_errors(caplog)) == 1  # exhausted
    assert "ServiceUnavailable" in _errors(caplog)[0].getMessage()


@pytest.mark.parametrize("account", ["210TEST1", "SIM2736556F"])
def test_strict_order_read_redacts_account_from_error_and_retry_logs(client, caplog, account):
    token = "123456789:AAH-fake_token_for_tests_0123456789abc"
    body = {
        "NextToken": token,
        "Errors": [{"AccountID": account, "Error": "ServiceUnavailable",
                    "Message": f"Account {account} unavailable"}],
    }
    get = _get(client, *(_resp(200, body) for _ in range(3)))
    with pytest.raises(BrokerReadError, match=r"/orders \(page 1\): ServiceUnavailable") as exc:
        asyncio.run(client.get_orders(account, strict=True))

    assert get.await_count == 3
    assert [call.args[0] for call in client.sleeps.await_args_list] == [0.5, 1.0]
    assert exc.value.errors == body["Errors"]
    assert "unavailable" in str(exc.value)
    live_message = f"TradeStation read failed: {exc.value.endpoint}: ServiceUnavailable: Account {account} unavailable"
    assert len(str(exc.value).encode("utf-16-le")) == len(live_message.encode("utf-16-le"))
    assert "[TS-READ-FAILED]" in caplog.text
    for secret in (account, token):
        assert secret not in str(exc.value)
        assert secret not in caplog.text


def test_transient_error_then_good_returns_data_with_one_warning(client, caplog):
    caplog.set_level(logging.WARNING, logger=LOGGER)
    get = _get(client, _resp(200, INCIDENT), _resp(200, {"Orders": [O1]}))
    assert asyncio.run(client.get_orders("SIM1", status="Open")) == [O1]
    assert get.await_count == 2
    assert [c.args[0] for c in client.sleeps.await_args_list] == [0.5]
    assert len(_warnings(caplog)) == 1
    assert _errors(caplog) == []
    # the retry re-sends the same request
    assert get.await_args_list[0].kwargs["params"] == get.await_args_list[1].kwargs["params"]


def test_mid_page_error_raises(client):
    """Review Focus 2: page 1 fine, page 2 Errors without NextToken -> raise, not truncate."""
    page2_bad = {"Errors": [{"Error": "ServiceUnavailable"}]}
    get = _get(client, _resp(200, {"Orders": [O1], "NextToken": "t"}),
               _resp(200, page2_bad), _resp(200, page2_bad), _resp(200, page2_bad))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_orders("SIM1"))
    assert get.await_count == 4  # page 1 once, page 2 three times (retried, not restarted)
    for call in get.await_args_list[1:]:
        assert call.kwargs["params"]["nextToken"] == "t"


def test_mid_page_transient_error_retries_that_page_only(client):
    get = _get(client, _resp(200, {"Orders": [O1], "NextToken": "t"}),
               _resp(200, INCIDENT), _resp(200, {"Orders": [{"OrderID": "2"}]}))
    orders = asyncio.run(client.get_orders("SIM1"))
    assert [o["OrderID"] for o in orders] == ["1", "2"]
    assert get.await_count == 3


def test_account_error_next_to_partial_orders_raises(client):
    """TS may send partial data with an account error: partial is not truth."""
    body = {"Orders": [O1], "NextToken": "t", "Errors": [{"AccountID": "A", "Error": "Failed"}]}
    get = _get(client, _resp(200, body), _resp(200, body), _resp(200, body))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_orders("SIM1"))
    assert get.await_count == 3  # never followed the NextToken of a failed page


@pytest.mark.parametrize("method,container,args,kwargs", [
    ("get_orders", "Orders", ("A1",), {}),
    ("get_orders", "Orders", ("A1",), {"strict": True}),
    ("get_historical_orders", "Orders", ("A1", "11-07-2026"), {}),
    ("get_orders_by_id", "Orders", ("A1", ["1"]), {}),
    ("get_positions", "Positions", ("A1",), {}),
    ("get_positions", "Positions", ("A1",), {"strict": True}),
])
def test_singular_error_next_to_order_or_position_data_raises(
    client, monkeypatch, method, container, args, kwargs,
):
    row = O1 if container == "Orders" else {"Symbol": "GCZ26", "Quantity": "1"}
    body = {container: [row], "Error": "ServiceUnavailable", "Message": "outage"}
    get = AsyncMock(return_value=_resp(200, body))
    monkeypatch.setattr(client._httpx, "get", get)
    with pytest.raises(BrokerReadError, match="ServiceUnavailable: outage") as exc_info:
        asyncio.run(getattr(client, method)(*args, **kwargs))
    assert exc_info.value.errors == [{"Error": "ServiceUnavailable", "Message": "outage"}]
    assert get.await_count == 3
    assert [call.args[0] for call in client.sleeps.await_args_list] == [0.5, 1.0]


@pytest.mark.parametrize("method,args,container,row,attempts", [
    ("get_bars", ("GCZ26", "1", TradeStationBarUnit.MINUTE), "Bars", {"Close": "1"}, 1),
    ("get_quotes", ("GCZ26",), "Quotes", {"Symbol": "GCZ26", "Bid": "1"}, 3),
    ("get_balances", ("A1",), "Balances", {"CashBalance": "1"}, 3),
])
@pytest.mark.parametrize("case", ["valid", "missing", "malformed", "plural-error"])
def test_singular_error_does_not_override_other_read_checks(
    client, monkeypatch, method, args, container, row, attempts, case,
):
    body = {"Error": "TopLevelError"}
    if case != "missing":
        body[container] = row if case == "malformed" else [row]
    if case == "plural-error":
        body["Errors"] = INCIDENT["Errors"]
    get = AsyncMock(return_value=_resp(200, body))
    monkeypatch.setattr(client._httpx, "get", get)

    read = getattr(client, method)
    if case == "valid":
        assert asyncio.run(read(*args)) == (row if container == "Balances" else [row])
        assert get.await_count == 1
    else:
        match = "ServiceUnavailable" if case == "plural-error" else f"no '{container}'"
        with pytest.raises(BrokerReadError, match=match):
            asyncio.run(read(*args))
        assert get.await_count == attempts


def test_genuine_empty_stays_empty(client, caplog):
    """Review Focus 4: {"Orders": []} / {"Positions": []} with no Errors is a real empty."""
    caplog.set_level(logging.WARNING, logger=LOGGER)
    get = _get(client, _resp(200, {"Orders": []}))
    assert asyncio.run(client.get_orders("SIM1", status="Open")) == []
    assert get.await_count == 1
    get = _get(client, _resp(200, {"Orders": [], "Errors": []}))
    assert asyncio.run(client.get_orders("SIM1")) == []
    get = _get(client, _resp(200, {"Positions": []}))
    assert asyncio.run(client.get_positions("SIM1")) == []
    assert get.await_count == 1
    client.sleeps.assert_not_awaited()
    assert _warnings(caplog) == [] and _errors(caplog) == []


@pytest.mark.parametrize("body", [{}, {"NextToken": None}, {"Orders": None}, [O1], _JSON_NULL],
                         ids=["empty", "token-only", "null-container", "list", "json-null"])
def test_missing_container_raises(client, body):
    get = _get(client, *(_resp(200, body) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_orders("SIM1"))
    assert get.await_count == 3


def test_invalid_json_is_a_failed_read(client):
    get = _get(client, *(_resp(200, bad_json=True) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_orders("SIM1"))
    assert get.await_count == 3


# ----------------------------------------------------------------------------- positions / balances
def test_get_positions_incident_body_raises(client):
    get = _get(client, *(_resp(200, INCIDENT) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_positions("SIM1"))
    assert get.await_count == 3


def test_get_positions_partial_with_account_error_raises(client):
    body = {"Positions": [{"Symbol": "GCZ26", "Quantity": "1"}],
            "Errors": [{"AccountID": "SIM2", "Error": "ServiceUnavailable"}]}
    _get(client, *(_resp(200, body) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_positions("SIM1,SIM2"))


def test_get_positions_good_body_returns_rows(client):
    rows = [{"Symbol": "GCZ26", "Quantity": "1"}]
    _get(client, _resp(200, {"Positions": rows}))
    assert asyncio.run(client.get_positions("SIM1")) == rows


def test_get_balances_incident_body_raises(client):
    get = _get(client, *(_resp(200, INCIDENT) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_balances("SIM1"))
    assert get.await_count == 3


def test_get_balances_good_body_returns_first(client):
    _get(client, _resp(200, {"Balances": [{"CashBalance": "1"}]}))
    assert asyncio.run(client.get_balances("SIM1")) == {"CashBalance": "1"}


# ----------------------------------------------------------------------------- get_orders_by_id
def test_order_scoped_error_does_not_raise(client):
    """Review Focus 1: a NotFound scoped to one OrderID inside a good body is data."""
    body = {"Orders": [O1], "Errors": [{"OrderID": "999", "Error": "NotFound"}]}
    get = _get(client, _resp(200, body))
    assert asyncio.run(client.get_orders_by_id("SIM1", ["1", "999"])) == [O1]
    assert get.await_count == 1
    client.sleeps.assert_not_awaited()


def test_orders_by_id_unscoped_error_raises(client):
    body = {"Errors": [{"Error": "ServiceUnavailable"}]}
    get = _get(client, *(_resp(200, body) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_orders_by_id("SIM1", ["1"]))
    assert get.await_count == 3


def test_orders_by_id_non_notfound_error_on_an_id_raises(client):
    """M10: a non-NotFound error on one id means its state is unknown, not that it is absent."""
    body = {"Orders": [O1], "Errors": [{"OrderID": "2", "Error": "Failed", "Message": "busy"}]}
    get = _get(client, *(_resp(200, body) for _ in range(3)))
    with pytest.raises(BrokerReadError, match="busy"):
        asyncio.run(client.get_orders_by_id("SIM1", ["1", "2"]))
    assert get.await_count == 3


def test_orders_by_id_notfound_with_empty_order_id_raises(client):
    body = {"Orders": [O1], "Errors": [{"OrderID": "", "Error": "NotFound"}]}
    _get(client, *(_resp(200, body) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_orders_by_id("SIM1", ["1"]))


@pytest.mark.parametrize("method,container", [("get_orders", "Orders"),
                                              ("get_positions", "Positions"),
                                              ("get_balances", "Balances")])
@pytest.mark.parametrize("entry", [{"Symbol": "XYZ", "Error": "InvalidSymbol"},
                                   {"OrderID": "7", "Error": "NotFound"}],
                         ids=["symbol-scoped", "orderid-scoped"])
def test_list_read_with_any_scoped_error_raises(client, method, container, entry):
    """Final ruling: on a LIST read any Errors entry fails it - a scoped error there means
    that item is missing from the list, so the list is not the truth."""
    body = {container: [{"Symbol": "GCZ26", "OrderID": "1"}], "Errors": [entry]}
    get = _get(client, *(_resp(200, body) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(getattr(client, method)("SIM1"))
    assert get.await_count == 3


def test_empty_scope_value_is_not_scoped(client):
    body = {"Orders": [O1], "Errors": [{"OrderID": "", "Error": "ServiceUnavailable"}]}
    _get(client, *(_resp(200, body) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_orders("SIM1"))


def test_orders_by_id_404_still_means_none_found(client):
    get = _get(client, _resp(404, {"Error": "NotFound"}))
    assert asyncio.run(client.get_orders_by_id("SIM1", ["9"])) == []
    assert get.await_count == 1


# ----------------------------------------------------------------------------- market data
def test_quotes_symbol_scoped_error_returns_good_quote(client):
    q = {"Symbol": "GCZ26", "Bid": "1", "Ask": "2"}
    body = {"Quotes": [q], "Errors": [{"Symbol": "XXZ26", "Error": "Failed",
                                       "Message": "INVALID SYMBOL"}]}
    get = _get(client, _resp(200, body))
    assert asyncio.run(client.get_quotes("GCZ26,XXZ26")) == [q]
    assert get.await_count == 1


def test_quotes_order_id_scoped_error_is_not_a_quote_scope(client):
    body = {"Quotes": [{"Symbol": "GCZ26"}], "Errors": [{"OrderID": "7", "Error": "Failed"}]}
    _get(client, *(_resp(200, body) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_quotes("GCZ26"))


def test_quotes_invalid_symbol_example_returns_good_quote(client):
    q = {"Symbol": "GCZ26", "Bid": "1"}
    _get(client, _resp(200, {"Quotes": [q], "Errors": [{"Symbol": "XYZ",
                                                         "Error": "InvalidSymbol"}]}))
    assert asyncio.run(client.get_quotes("GCZ26,XYZ")) == [q]


def test_quotes_no_container_with_only_scoped_errors_raises_on_purpose(client):
    """LOW 1: no Quotes key is never read as "no quotes", even if every error is per-symbol."""
    body = {"Errors": [{"Symbol": "XYZ", "Error": "InvalidSymbol"}]}
    get = _get(client, *(_resp(200, body) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_quotes("XYZ"))
    assert get.await_count == 3


def test_quotes_account_level_error_raises(client):
    _get(client, *(_resp(200, {"Errors": [{"Error": "ServiceUnavailable"}]}) for _ in range(3)))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_quotes("GCZ26"))


def test_bars_200_body_error_raises_once_without_the_read_retry(client):
    """get_bars on HTTP 200: the §217 body check, but NO read retry - the warm-up history
    layer ([HIST-RETRY], §210 addendum) is the single retrier for bars."""
    get = _get(client, _resp(200, {"Errors": [{"Error": "ServiceUnavailable"}]}))
    with pytest.raises(BrokerReadError, match="ServiceUnavailable"):
        asyncio.run(client.get_bars("GCZ26", "1", TradeStationBarUnit.MINUTE, barsback=2))
    assert get.await_count == 1
    client.sleeps.assert_not_awaited()


@pytest.mark.parametrize("body", [{}, {"Bars": None}, _JSON_NULL],
                         ids=["missing", "null-container", "json-null"])
def test_bars_missing_container_raises_once(client, body):
    get = _get(client, _resp(200, body))
    with pytest.raises(BrokerReadError):
        asyncio.run(client.get_bars("GCZ26", "1", TradeStationBarUnit.MINUTE, barsback=2))
    assert get.await_count == 1


def test_bars_good_body_and_symbol_scoped_error_return_bars(client):
    _get(client, _resp(200, {"Bars": [{"Close": "1"}]}))
    assert asyncio.run(
        client.get_bars("GCZ26", "1", TradeStationBarUnit.MINUTE, barsback=2)) == [{"Close": "1"}]
    _get(client, _resp(200, {"Bars": [{"Close": "1"}],
                             "Errors": [{"Symbol": "XYZ", "Error": "InvalidSymbol"}]}))
    assert asyncio.run(
        client.get_bars("GCZ26", "1", TradeStationBarUnit.MINUTE, barsback=2)) == [{"Close": "1"}]


def test_bars_non_200_keeps_get_bars_failed_exception_without_read_retry(client):
    from tradestation_nt_community.http.client import GetBarsFailedException
    get = _get(client, _resp(503, {}))
    with pytest.raises(GetBarsFailedException) as ei:
        asyncio.run(client.get_bars("GCZ26", "1", TradeStationBarUnit.MINUTE, barsback=2))
    assert ei.value.status_code == 503
    assert not isinstance(ei.value, BrokerReadError)
    assert get.await_count == 1
    client.sleeps.assert_not_awaited()


def test_history_layer_treats_broker_read_error_as_permanent(client, caplog):
    """Warm-up history: a 200 error body is one GET, no [HIST-RETRY], the usual ERROR and []."""
    from nautilus_trader.model.data import BarSpecification, BarType
    from nautilus_trader.model.enums import AggregationSource, BarAggregation, PriceType
    from tests.test_kit import TSTestInstrumentStubs
    from tradestation_nt_community.historical.client import TradeStationHistoricalClient

    caplog.set_level(logging.WARNING)
    instrument = TSTestInstrumentStubs.gc_futures_contract()
    bar_type = BarType(instrument_id=instrument.id,
                       bar_spec=BarSpecification(1, BarAggregation.MINUTE, PriceType.LAST),
                       aggregation_source=AggregationSource.EXTERNAL)
    get = _get(client, _resp(200, INCIDENT), _resp(200, {"Bars": []}))
    hist_sleep = AsyncMock()
    hist = TradeStationHistoricalClient(http_client=client, sleep=hist_sleep)
    assert asyncio.run(hist.get_bars(bar_type=bar_type, instrument=instrument)) == []
    assert get.await_count == 1
    hist_sleep.assert_not_awaited()
    client.sleeps.assert_not_awaited()
    text = caplog.text
    assert "[HIST-RETRY]" not in text
    assert "Historical bar request failed" in text and "ServiceUnavailable" in text


# ----------------------------------------------------------------------------- HTTP status
def test_http_500_on_a_read_is_retried_then_raises(client, caplog):
    caplog.set_level(logging.WARNING, logger=LOGGER)
    get = _get(client, *(_resp(500, {}) for _ in range(3)))
    with pytest.raises(BrokerReadError, match="HTTP 500"):
        asyncio.run(client.get_positions("SIM1"))
    assert get.await_count == 3
    assert len(_errors(caplog)) == 1


def test_http_503_then_good_returns_data(client):
    get = _get(client, _resp(503, {}), _resp(200, {"Orders": [O1]}))
    assert asyncio.run(client.get_orders("SIM1")) == [O1]
    assert get.await_count == 2


def test_http_4xx_on_a_read_is_not_retried(client):
    get = _get(client, _resp(403, {}))
    with pytest.raises(Exception, match="HTTP 403"):
        asyncio.run(client.get_orders("SIM1"))
    assert get.await_count == 1
    client.sleeps.assert_not_awaited()


@pytest.mark.parametrize("status,limit,attempts", [(403, 500, 1), (503, 200, 3)])
def test_http_read_error_redacts_account_before_truncating(client, caplog, status, limit, attempts):
    account = "210TEST1"
    response = _resp(status)
    response.text = "Service unavailable for account".ljust(limit - 4) + account
    get = _get(client, *([response] * attempts))
    caplog.set_level(logging.DEBUG, logger=LOGGER)

    error_type = BrokerReadError if status == 503 else Exception
    with pytest.raises(error_type, match=f"HTTP {status}"):
        asyncio.run(client.get_orders(account, strict=True))

    assert get.await_count == attempts
    assert account[:4] not in caplog.text
    assert "Service unavailable" in caplog.text


@pytest.mark.parametrize("method,label,kwargs", [
    ("get_positions", "Get positions", {"strict": True}),
    ("get_orders", "Get orders", {"status": "Open", "strict": True}),
])
def test_exhausted_429_omits_account_id_from_read_error(client, caplog, method, label, kwargs):
    accounts = "TEST_ACCOUNT_1,TEST_ACCOUNT_2"
    get = _get(client, *(_resp(429, {"AccountID": accounts}) for _ in range(client._max_retries)))
    with pytest.raises(BrokerReadError) as raised:
        asyncio.run(getattr(client, method)(accounts, **kwargs))
    assert str(raised.value) == f"{label} failed: HTTP 429"
    assert raised.value.errors == [{"Error": "HTTP 429"}]
    assert get.await_count == client._max_retries
    assert "Rate limited (429)" in caplog.text
    for account in accounts.split(","):
        assert account not in caplog.text


# ----------------------------------------------------------------------------- writes
def test_writes_are_never_retried(client):
    client._httpx.post = AsyncMock(return_value=_resp(500, {}))
    with pytest.raises(Exception):
        asyncio.run(client.place_order("SIM1", "GCZ26", "1", "Market", "Buy"))
    assert client._httpx.post.await_count == 1
    client._httpx.put = AsyncMock(return_value=_resp(500, {}))
    with pytest.raises(Exception):
        asyncio.run(client.replace_order("1", "1", "StopMarket", stop_price="1"))
    assert client._httpx.put.await_count == 1
    client._httpx.delete = AsyncMock(return_value=_resp(500, {}))
    with pytest.raises(Exception):
        asyncio.run(client.cancel_order("1"))
    assert client._httpx.delete.await_count == 1
    client.sleeps.assert_not_awaited()


def test_place_order_with_account_error_body_is_not_retried(client):
    client._httpx.post = AsyncMock(return_value=_resp(200, INCIDENT))
    with pytest.raises(Exception):
        asyncio.run(client.place_order("SIM1", "GCZ26", "1", "Market", "Buy"))
    assert client._httpx.post.await_count == 1


# ----------------------------------------------------------------------------- execution.py
def _stub(read_error: Exception):
    s = MagicMock()
    s._account_id = "SIM1"
    s._log = MagicMock()
    s._client.get_orders_by_id = AsyncMock(side_effect=read_error)
    s._client.get_orders = AsyncMock(side_effect=read_error)
    s._client.get_positions = AsyncMock(side_effect=read_error)
    s._client_order_id_to_ts_order_id = {}
    s._is_own_cached_order = lambda c, t=None: False
    return s


def _logged(s, level):
    return " ".join(str(c.args[0]) for c in getattr(s._log, level).call_args_list)


def test_m10_inflight_broker_read_error_is_read_failed_not_absent():
    s = _stub(BrokerReadError("GET /orders/1", [{"OrderID": "1", "Error": "Failed"}]))
    assert asyncio.run(C._inflight_status_report(s, MagicMock(), "O-1", "1")) is None
    text = _logged(s, "error")
    assert "[INFLIGHT-QUERY-READ-FAILED]" in text
    assert "not in the broker order list" not in _logged(s, "warning")


def test_m10_order_status_report_broker_read_error_has_its_own_line():
    s = _stub(BrokerReadError("GET /orders/1", [{"Error": "ServiceUnavailable"}]))
    cmd = NS(instrument_id=MagicMock(), client_order_id="O-1", venue_order_id="1")
    assert asyncio.run(C.generate_order_status_report(s, cmd)) is None
    assert "[ORDER-STATUS-READ-FAILED]" in _logged(s, "error")
    assert "not found at TradeStation" not in _logged(s, "warning")


@pytest.mark.parametrize("method", ["generate_order_status_reports", "generate_fill_reports",
                                    "generate_position_status_reports"])
def test_l4_recon_report_read_failure_logs_error_and_returns_empty(method):
    s = _stub(BrokerReadError("GET /orders", INCIDENT["Errors"]))
    cmd = NS(instrument_id=None, open_only=False, venue_order_id=None, start=None, end=None)
    assert asyncio.run(getattr(C, method)(s, cmd)) == []
    assert "[RECON-REPORT-READ-FAILED]" in _logged(s, "error")


def test_m4_check_order_statuses_read_error_keeps_pending_cancel_verifies():
    """M4: a failed /orders read must not drop the §111 cancel verifications."""
    s = _stub(BrokerReadError("GET /orders", INCIDENT["Errors"]))
    s._ts_order_id_to_client_order_id = {"1": "O-1"}
    s._cancel_verify_pending = {"1": object()}
    s._status_watch = {}
    s._verify_pending_cancels = AsyncMock()
    asyncio.run(C._check_order_statuses(s))
    s._verify_pending_cancels.assert_not_awaited()
    assert s._cancel_verify_pending  # untouched


@pytest.mark.parametrize("exc", [httpx.ReadTimeout(""),
                                 httpx.ConnectError("All connection attempts failed")])
def test_fill_poll_logs_exception_type_and_preserves_reason(exc):
    s = _stub(exc)
    s._ts_order_id_to_client_order_id = {"1": "O-1"}
    asyncio.run(C._check_order_statuses(s))
    s._log.error.assert_called_once_with(
        f"[FILL-POLL] error_type={type(exc).__name__} | Fill poll: failed to fetch orders: {exc}"
    )
