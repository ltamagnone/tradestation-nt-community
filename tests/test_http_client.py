"""
Tests for TradeStationHttpClient (async, Phase 6).

All tests are async (``@pytest.mark.asyncio``).  The underlying httpx client
is mocked by replacing ``http_client._httpx.get`` / ``.post`` / etc. with
``AsyncMock`` instances — no network calls are made.
"""
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from tradestation_nt_community.http import client as http_module
from tradestation_nt_community.common.enums import TradeStationBarUnit
from tradestation_nt_community.http.client import (
    DuplicateOrderConfirmIdException,
    OrderRejectedException,
    SymbolNotFoundException,
    TradeStationHttpClient,
)


RESOURCES_DIR = Path(__file__).parent / "resources"


def _load(filename: str) -> dict:
    return json.loads((RESOURCES_DIR / filename).read_text())


def _mock_resp(status: int = 200, data: dict | list | None = None) -> MagicMock:
    """Return a MagicMock that looks like an httpx Response."""
    resp = MagicMock()
    resp.status_code = status
    resp.text = str(data or "")
    resp.json.return_value = data if data is not None else {}
    resp.headers = {}  # _request() reads X-RateLimit-Remaining / Retry-After
    return resp


@pytest.fixture
def http_client():
    """
    Return a TradeStationHttpClient with a pre-set access token so
    tests never trigger real OAuth.  The _httpx attribute is the real
    httpx.AsyncClient; individual tests replace its methods with AsyncMock.
    """
    client = TradeStationHttpClient(
        client_id="test_client_id",
        client_secret="test_client_secret",
        refresh_token="test_refresh_token",
        use_sandbox=True,
    )
    # Pre-authenticate so _ensure_authenticated is a no-op
    from datetime import datetime, timedelta, timezone
    client._access_token = "test_access_token"
    client.token_expiry = datetime.now(tz=timezone.utc) + timedelta(hours=1)
    return client


@pytest.fixture
def quota_clock(http_client, monkeypatch):
    clock = SimpleNamespace(now=0.0)

    async def advance(seconds):
        clock.now += seconds

    clock.sleep = AsyncMock(side_effect=advance)
    monkeypatch.setattr(http_module, "asyncio", SimpleNamespace(sleep=clock.sleep))
    monkeypatch.setattr(http_module, "time", SimpleNamespace(
        time=lambda: 1_800_000_000 + clock.now, monotonic=lambda: clock.now,
    ))
    return clock


def test_client_initialization_with_sandbox():
    """Sandbox URL contains 'sim-api'."""
    client = TradeStationHttpClient(
        client_id="c", client_secret="s", refresh_token="r", use_sandbox=True,
    )
    assert "sim-api" in client.base_url


def test_client_initialization_with_production():
    """Production URL does not contain 'sim-api'."""
    client = TradeStationHttpClient(
        client_id="c", client_secret="s", refresh_token="r", use_sandbox=False,
    )
    assert "api.tradestation.com" in client.base_url
    assert "sim-api" not in client.base_url


def test_base_url_rejects_non_tradestation_host():
    """Custom base_url to unknown host is rejected by default."""
    with pytest.raises(ValueError, match="base_url must be HTTPS"):
        TradeStationHttpClient(
            client_id="c", client_secret="s", refresh_token="r",
            base_url="https://evil.example.com/v3",
        )


def test_base_url_rejects_http_scheme():
    """Plain HTTP is rejected even for a valid TradeStation host."""
    with pytest.raises(ValueError, match="base_url must be HTTPS"):
        TradeStationHttpClient(
            client_id="c", client_secret="s", refresh_token="r",
            base_url="http://api.tradestation.com/v3",
        )


def test_base_url_accepts_tradestation_hosts():
    """Known TradeStation HTTPS hosts are accepted."""
    client = TradeStationHttpClient(
        client_id="c", client_secret="s", refresh_token="r",
        base_url="https://api.tradestation.com/v3",
    )
    assert client.base_url == "https://api.tradestation.com/v3"

    client2 = TradeStationHttpClient(
        client_id="c", client_secret="s", refresh_token="r",
        base_url="https://sim-api.tradestation.com/v3",
    )
    assert client2.base_url == "https://sim-api.tradestation.com/v3"


def test_base_url_allow_custom_bypasses_validation():
    """allow_custom_base_url=True skips hostname check."""
    client = TradeStationHttpClient(
        client_id="c", client_secret="s", refresh_token="r",
        base_url="http://localhost:8080/mock",
        allow_custom_base_url=True,
    )
    assert client.base_url == "http://localhost:8080/mock"


@pytest.mark.asyncio
async def test_get_symbol_details_returns_parsed_data(http_client):
    """get_symbol_details unwraps the Symbols array."""
    sample = _load("symbol_detail_future.json")
    http_client._httpx.get = AsyncMock(
        return_value=_mock_resp(200, {"Symbols": [sample], "Errors": []})
    )
    result = await http_client.get_symbol_details("GCG25")
    assert result["Symbol"] == sample["Symbol"]
    assert result["AssetType"] == "FUTURE"


@pytest.mark.asyncio
async def test_get_symbol_details_handles_empty_response(http_client):
    """Empty Symbols array with NO Errors entry still returns {}."""
    http_client._httpx.get = AsyncMock(
        return_value=_mock_resp(200, {"Symbols": [], "Errors": []})
    )
    result = await http_client.get_symbol_details("INVALID")
    assert result == {}


@pytest.mark.asyncio
async def test_get_symbol_details_raises_on_ts_not_found(http_client):
    """HTTP 200 + empty Symbols + an Errors entry = unlisted symbol (LESSONS §146).

    Real TS payload for QIV26 (2026-10-05). Returning {} here made the node log
    "Unsupported asset type ''" and the weekly roll check say UNVERIFIED.
    """
    payload = {
        "Symbols": [],
        "Errors": [{"Error": "NotFound", "Message": "invalid symbol", "Symbol": "QIV26"}],
    }
    http_client._httpx.get = AsyncMock(return_value=_mock_resp(200, payload))
    with pytest.raises(SymbolNotFoundException, match="invalid symbol") as exc_info:
        await http_client.get_symbol_details("QIV26")
    err = exc_info.value
    assert "QIV26" in str(err)
    assert "NotFound" in str(err)
    assert err.symbol == "QIV26"
    assert err.ts_error == "NotFound"
    assert err.ts_message == "invalid symbol"


@pytest.mark.asyncio
async def test_get_symbol_details_other_errors_are_not_not_found(http_client):
    """Only TS's NotFound means 'not listed'. Any other Errors entry is a failed lookup:
    a plain Exception, so callers report it as unverified, not as a dead contract."""
    for payload in (
        {"Symbols": [], "Errors": ["No match"]},
        {"Symbols": [], "Errors": [{"Error": "Timeout", "Message": "upstream", "Symbol": "X"}]},
    ):
        http_client._httpx.get = AsyncMock(return_value=_mock_resp(200, payload))
        with pytest.raises(Exception) as exc_info:
            await http_client.get_symbol_details("INVALID")
        assert not isinstance(exc_info.value, SymbolNotFoundException)


def test_symbol_not_found_exception_exported_from_package():
    import tradestation_nt_community as pkg

    assert pkg.SymbolNotFoundException is SymbolNotFoundException
    assert "SymbolNotFoundException" in pkg.__all__



@pytest.mark.asyncio
async def test_get_bars_returns_bar_data(http_client):
    """get_bars returns the Bars list from the response."""
    bars_data = _load("bars_response.json")
    http_client._httpx.get = AsyncMock(return_value=_mock_resp(200, bars_data))
    result = await http_client.get_bars(
        symbol="GCG25",
        interval="1",
        unit=TradeStationBarUnit.MINUTE,
        barsback=3,
    )
    assert len(result) == 3
    assert result[0]["Open"] == 2050.5


@pytest.mark.asyncio
async def test_get_bars_with_date_range(http_client):
    """get_bars passes firstdate/lastdate when barsback is not given."""
    captured = {}
    bars_data = _load("bars_response.json")

    async def mock_get(url, headers=None, params=None, **kw):
        captured["params"] = params
        return _mock_resp(200, bars_data)

    http_client._httpx.get = mock_get
    await http_client.get_bars(
        symbol="GCG25",
        interval="1",
        unit=TradeStationBarUnit.MINUTE,
        first_date="01-01-2025",
        last_date="01-31-2025",
    )
    assert "firstdate" in captured["params"]
    assert "lastdate" in captured["params"]



@pytest.mark.asyncio
async def test_get_quotes_returns_parsed_data(http_client):
    """get_quotes returns quote list from Quotes key."""
    quote = _load("quote_response.json")
    http_client._httpx.get = AsyncMock(return_value=_mock_resp(200, {"Quotes": [quote]}))
    result = await http_client.get_quotes("GCG25")
    assert len(result) == 1
    assert result[0]["Bid"] == pytest.approx(2050.5, rel=1e-4)
    assert result[0]["Ask"] == pytest.approx(2050.7, rel=1e-4)
    assert result[0]["Last"] == pytest.approx(2050.6, rel=1e-4)


@pytest.mark.asyncio
async def test_get_quotes_uses_correct_url(http_client):
    """get_quotes builds the correct URL with the symbol."""
    captured = {}

    async def mock_get(url, headers=None, **kw):
        captured["url"] = url
        return _mock_resp(200, {"Quotes": []})

    http_client._httpx.get = mock_get
    await http_client.get_quotes("GCJ26,ESM26")
    assert "GCJ26,ESM26" in captured["url"]
    assert "quotes" in captured["url"].lower()


@pytest.mark.asyncio
async def test_get_quotes_raises_on_error(http_client):
    """get_quotes raises on non-200 status."""
    http_client._httpx.get = AsyncMock(return_value=_mock_resp(403, None))
    with pytest.raises(Exception, match="Get quotes failed"):
        await http_client.get_quotes("GCJ26")



@pytest.mark.asyncio
async def test_http_error_handling_401(http_client):
    """A second 401 is returned after one refresh and one resend."""
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, {"access_token": "fresh"}))
    http_client._httpx.get = AsyncMock(return_value=_mock_resp(401, None))
    with pytest.raises(Exception, match="HTTP 401"):
        await http_client.get_symbol_details("GCG25")
    assert http_client._httpx.get.await_count == 2
    assert http_client._httpx.post.await_count == 1


@pytest.mark.asyncio
async def test_http_error_handling_404(http_client):
    """404 response raises an exception."""
    http_client._httpx.get = AsyncMock(return_value=_mock_resp(404, None))
    with pytest.raises(Exception):
        await http_client.get_bars("FAKE", "1", TradeStationBarUnit.MINUTE)


@pytest.mark.asyncio
async def test_http_error_handling_500(http_client):
    """500 response raises an exception."""
    http_client._httpx.get = AsyncMock(return_value=_mock_resp(500, None))
    with pytest.raises(Exception):
        await http_client.get_symbol_details("GCG25")



@pytest.mark.asyncio
async def test_authentication_headers_included(http_client):
    """_get_headers returns an Authorization Bearer header."""
    headers = await http_client._get_headers()
    assert "Authorization" in headers
    assert "Bearer" in headers["Authorization"]



@pytest.mark.asyncio
async def test_place_order_group_returns_response(http_client):
    """place_order_group returns the parsed JSON response."""
    response_data = {
        "OrderGroupId": "GRP-001",
        "Type": "OCO",
        "Orders": [
            {"OrderID": "TS-010", "Status": "OPN"},
            {"OrderID": "TS-011", "Status": "OPN"},
        ],
    }
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, response_data))

    orders = [
        {"AccountID": "SIM001", "Symbol": "GCJ26", "Quantity": "1",
         "OrderType": "StopMarket", "TradeAction": "Sell",
         "TimeInForce": {"Duration": "GTC"}, "StopPrice": "3300.0"},
        {"AccountID": "SIM001", "Symbol": "GCJ26", "Quantity": "1",
         "OrderType": "Limit", "TradeAction": "Sell",
         "TimeInForce": {"Duration": "GTC"}, "LimitPrice": "3500.0"},
    ]
    result = await http_client.place_order_group(group_type="OCO", orders=orders)

    assert result["OrderGroupId"] == "GRP-001"
    assert len(result["Orders"]) == 2


@pytest.mark.asyncio
async def test_place_order_group_uses_correct_url(http_client):
    """place_order_group posts to /orderexecution/ordergroups."""
    captured = {}

    async def mock_post(url, headers=None, json=None, **kw):
        captured["url"] = url
        captured["payload"] = json
        return _mock_resp(200, {"OrderGroupId": "G-1", "Orders": []})

    http_client._httpx.post = mock_post
    await http_client.place_order_group("OCO", [])

    assert "ordergroups" in captured["url"]
    assert captured["payload"]["Type"] == "OCO"


@pytest.mark.asyncio
async def test_place_order_group_raises_on_error(http_client):
    """place_order_group raises on non-200 status."""
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(400, None))
    with pytest.raises(Exception, match="Place order group failed"):
        await http_client.place_order_group("OCO", [])


# =============================================================================
# Refresh-token rotation
# =============================================================================

class TestRefreshTokenRotation:
    """_refresh_access_token updates self._refresh_token when provider rotates it."""

    @pytest.mark.asyncio
    async def test_rotated_token_is_stored(self):
        """If the auth response contains refresh_token, it is saved in memory."""
        client = TradeStationHttpClient(
            client_id="c", client_secret="s", refresh_token="old_refresh",
            use_sandbox=True,
        )
        client._httpx.post = AsyncMock(return_value=_mock_resp(200, {
            "access_token": "new_access",
            "expires_in": 1200,
            "refresh_token": "new_refresh",
        }))
        await client._refresh_access_token()
        assert client._refresh_token == "new_refresh"
        assert client._access_token == "new_access"

    @pytest.mark.asyncio
    async def test_no_rotation_leaves_token_unchanged(self):
        """If the auth response omits refresh_token, the stored token is unchanged."""
        client = TradeStationHttpClient(
            client_id="c", client_secret="s", refresh_token="original",
            use_sandbox=True,
        )
        client._httpx.post = AsyncMock(return_value=_mock_resp(200, {
            "access_token": "new_access",
            "expires_in": 1200,
        }))
        await client._refresh_access_token()
        assert client._refresh_token == "original"

    @pytest.mark.asyncio
    async def test_rotation_callback_is_invoked(self):
        """set_token_rotation_callback fires with the new token on rotation."""
        client = TradeStationHttpClient(
            client_id="c", client_secret="s", refresh_token="old",
            use_sandbox=True,
        )
        received = []
        client.set_token_rotation_callback(received.append)
        client._httpx.post = AsyncMock(return_value=_mock_resp(200, {
            "access_token": "a", "expires_in": 1200, "refresh_token": "rotated",
        }))
        await client._refresh_access_token()
        assert received == ["rotated"]

    @pytest.mark.asyncio
    async def test_callback_not_called_without_rotation(self):
        """Callback is not invoked when the auth response has no refresh_token."""
        client = TradeStationHttpClient(
            client_id="c", client_secret="s", refresh_token="stable",
            use_sandbox=True,
        )
        received = []
        client.set_token_rotation_callback(received.append)
        client._httpx.post = AsyncMock(return_value=_mock_resp(200, {
            "access_token": "a", "expires_in": 1200,
        }))
        await client._refresh_access_token()
        assert received == []

    @pytest.mark.asyncio
    async def test_callback_exception_does_not_raise(self):
        """A failing callback is swallowed — auth still succeeds."""
        client = TradeStationHttpClient(
            client_id="c", client_secret="s", refresh_token="old",
            use_sandbox=True,
        )
        client.set_token_rotation_callback(lambda t: (_ for _ in ()).throw(RuntimeError("disk full")))
        client._httpx.post = AsyncMock(return_value=_mock_resp(200, {
            "access_token": "a", "expires_in": 1200, "refresh_token": "new",
        }))
        await client._refresh_access_token()  # must not raise
        assert client._access_token == "a"

    @pytest.mark.asyncio
    async def test_auth_retries_on_5xx_then_succeeds(self, monkeypatch):
        """5xx from auth endpoint is retried; success on second attempt."""
        async def mock_sleep(secs): pass
        monkeypatch.setattr("asyncio.sleep", mock_sleep)

        client = TradeStationHttpClient(
            client_id="c", client_secret="s", refresh_token="r", use_sandbox=True,
        )
        server_err = _mock_resp(503, None)
        success = _mock_resp(200, {"access_token": "tok", "expires_in": 1200})
        client._httpx.post = AsyncMock(side_effect=[server_err, success])
        await client._refresh_access_token()
        assert client._access_token == "tok"

    @pytest.mark.asyncio
    async def test_auth_does_not_retry_on_401(self, monkeypatch):
        """401 from auth endpoint is not retried — credential problem, not transient."""
        sleep_calls = []
        async def mock_sleep(secs): sleep_calls.append(secs)
        monkeypatch.setattr("asyncio.sleep", mock_sleep)

        client = TradeStationHttpClient(
            client_id="c", client_secret="s", refresh_token="dead", use_sandbox=True,
        )
        client._httpx.post = AsyncMock(return_value=_mock_resp(401, None))
        with pytest.raises(Exception, match="authentication failed"):
            await client._refresh_access_token()
        assert sleep_calls == [], "401 must not trigger retry sleep"
        assert client._httpx.post.call_count == 1


# =============================================================================
# Rate-limit handling via _request()
# =============================================================================

class TestRateLimitHandling:
    """_request() handles HTTP 429 with Retry-After sleep and retries."""

    @pytest.mark.asyncio
    async def test_429_retries_after_retry_after_header(self, http_client, monkeypatch):
        """429 with Retry-After causes one sleep then a successful retry."""
        sleep_calls = []

        async def mock_sleep(secs):
            sleep_calls.append(secs)

        monkeypatch.setattr("asyncio.sleep", mock_sleep)

        rate_limited = _mock_resp(429, None)
        rate_limited.headers = {"Retry-After": "2.5"}
        success = _mock_resp(200, {"Quotes": [{"Bid": 3350.0}]})

        http_client._httpx.get = AsyncMock(side_effect=[rate_limited, success])
        result = await http_client.get_quotes("GCJ26")

        assert result[0]["Bid"] == 3350.0
        assert len(sleep_calls) == 1
        assert sleep_calls[0] == pytest.approx(2.5)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("retry_after", [None, "nan", "-1"])
    async def test_429_uses_initial_delay_when_retry_after_is_missing_nan_or_negative(
        self, http_client, quota_clock, retry_after,
    ):
        headers = {} if retry_after is None else {"Retry-After": retry_after}
        http_client._httpx.get = AsyncMock(side_effect=[
            httpx.Response(429, headers=headers), _mock_resp(200, {"Quotes": []}),
        ])

        assert await http_client.get_quotes("GCJ26") == []

        quota_clock.sleep.assert_awaited_once_with(http_client._retry_delay_initial_s)

    @pytest.mark.asyncio
    async def test_429_exhausts_retries_and_raises(self, http_client, monkeypatch):
        """Persistent 429 across all retries still raises the downstream error."""
        async def mock_sleep(secs): pass
        monkeypatch.setattr("asyncio.sleep", mock_sleep)

        rate_limited = _mock_resp(429, None)
        rate_limited.headers = {"Retry-After": "0.01"}

        http_client._max_retries = 2
        http_client._httpx.get = AsyncMock(return_value=rate_limited)

        with pytest.raises(Exception, match="Get quotes failed"):
            await http_client.get_quotes("GCJ26")
        assert http_client._httpx.get.await_count == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize("retry_after", [
        "99999",
        pytest.param("1800000010", id="reset-epoch"),
        "1e100",
        "inf",
    ])
    async def test_capped_retry_after_preserves_stop_retry_until_quota_resets(
        self, http_client, quota_clock, retry_after,
    ):
        attempt_times = []
        body = {"Orders": [{"OrderID": "1"}]}

        async def post(_url, **_kwargs):
            attempt_times.append(quota_clock.now)
            if quota_clock.now < 10:
                return httpx.Response(429, headers={"Retry-After": retry_after})
            return httpx.Response(200, json=body)

        http_client._httpx.post = AsyncMock(side_effect=post)

        assert await http_client.place_order(
            "SIM1", "MNQZ26", "1", "StopMarket", "Sell", stop_price="21000.25",
        ) == body
        assert attempt_times == [0.0, http_client._retry_delay_max_s]
        quota_clock.sleep.assert_awaited_once_with(http_client._retry_delay_max_s)

    @pytest.mark.asyncio
    async def test_near_exhaustion_triggers_proactive_sleep(self, http_client, monkeypatch):
        """X-RateLimit-Remaining < 5 causes a proactive sleep before returning."""
        import time as time_mod
        sleep_calls = []

        async def mock_sleep(secs):
            sleep_calls.append(secs)

        monkeypatch.setattr("asyncio.sleep", mock_sleep)
        reset_epoch = int(time_mod.time()) + 2
        low_remaining = _mock_resp(200, {"Quotes": [{"Bid": 3350.0}]})
        low_remaining.headers = {"X-RateLimit-Remaining": "3", "X-RateLimit-Reset": str(reset_epoch)}

        http_client._httpx.get = AsyncMock(return_value=low_remaining)
        result = await http_client.get_quotes("GCJ26")

        assert result[0]["Bid"] == 3350.0
        assert len(sleep_calls) == 1
        assert sleep_calls[0] > 0

    @pytest.mark.asyncio
    async def test_normal_response_skips_sleep(self, http_client, monkeypatch):
        """200 with healthy rate-limit headers causes no sleep."""
        sleep_calls = []

        async def mock_sleep(secs):
            sleep_calls.append(secs)

        monkeypatch.setattr("asyncio.sleep", mock_sleep)

        ok = _mock_resp(200, {"Quotes": [{"Bid": 3350.0}]})
        ok.headers = {"X-RateLimit-Remaining": "95", "X-RateLimit-Reset": "0"}

        http_client._httpx.get = AsyncMock(return_value=ok)
        await http_client.get_quotes("GCJ26")

        assert sleep_calls == []


@pytest.mark.parametrize("headers, delay", [
    ({}, 0.0),
    ({"X-RateLimit-Reset": "2", "X-RateLimit-Resource": "orders"}, 0.0),
    ({"X-RateLimit-Remaining": "broken", "X-RateLimit-Reset": "2",
      "X-RateLimit-Resource": "orders"}, 0.0),
    ({"X-RateLimit-Remaining": "NaN", "X-RateLimit-Reset": "2",
      "X-RateLimit-Resource": "orders"}, 0.0),
    ({"X-RateLimit-Remaining": "0", "X-RateLimit-Resource": "orders"}, 0.2),
    ({"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "broken",
      "X-RateLimit-Resource": "orders"}, 0.2),
    ({"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "NaN",
      "X-RateLimit-Resource": "orders"}, 0.2),
    ({"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "inf",
      "X-RateLimit-Resource": "orders"}, 60.0),
])
async def test_bad_submit_quota_evidence_preserves_response_and_delay(
    http_client, quota_clock, caplog, headers, delay,
):
    body = {"Orders": [{"OrderID": "1"}]}
    http_client._httpx.post = AsyncMock(return_value=httpx.Response(200, json=body, headers=headers))

    assert await http_client.place_order("SIM1", "MNQZ26", "1", "Market", "Buy") == body

    assert quota_clock.now == pytest.approx(delay)
    assert http_client._httpx.post.await_count == 1
    warning, = [r for r in caplog.messages if "missing or invalid submit quota evidence" in r]
    assert "[RATE-LIMIT]" in warning and "method=POST endpoint=/orderexecution/orders" in warning
    for field in ("remaining", "reset", "resource"):
        assert f"{field}={headers.get(f'X-RateLimit-{field.title()}')!r}" in warning
    assert f"legacy_delay_s={delay:.3f}" in warning


@pytest.mark.parametrize("endpoint", ["orders", "ordergroups"])
async def test_valid_submit_quota_headers_without_resource_are_logged(http_client, caplog, endpoint):
    headers = {"X-RateLimit-Remaining": "10", "X-RateLimit-Reset": "2"}
    body = {"Orders": [{"OrderID": "1"}]}
    http_client._httpx.post = AsyncMock(return_value=httpx.Response(200, json=body, headers=headers))

    with caplog.at_level("WARNING", logger=http_module.__name__):
        if endpoint == "ordergroups":
            assert await http_client.place_order_group("OCO", [{}]) == body
        else:
            assert await http_client.place_order("SIM1", "MNQZ26", "1", "Market", "Buy") == body

    record, = [r for r in caplog.records if "[RATE-LIMIT]" in r.message]
    assert record.levelname == "WARNING"
    assert f"quota response method=POST endpoint=/orderexecution/{endpoint} " in record.message
    assert "resource=None remaining='10' reset='2'" in record.message


async def test_missing_submit_quota_warning_is_throttled_per_endpoint(
    http_client, quota_clock, caplog,
):
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, {"Orders": [{"OrderID": "1"}]}))
    for elapsed in (0.0, 59.0, 60.0):
        quota_clock.now = elapsed
        await http_client.place_order("SIM1", "MNQZ26", "1", "Market", "Buy")
        await http_client.place_order_group("OCO", [{}])

    warnings = [r for r in caplog.messages if "missing or invalid submit quota evidence" in r]
    assert len(warnings) == 4
    assert sum("endpoint=/orderexecution/orders " in r for r in warnings) == 2
    assert sum("endpoint=/orderexecution/ordergroups " in r for r in warnings) == 2
    assert http_client._httpx.post.await_count == 6
    quota_clock.sleep.assert_not_awaited()


async def test_quota_evidence_uses_endpoint_families_for_cancels_and_reads(http_client, caplog):
    headers = {"X-RateLimit-Remaining": "110", "X-RateLimit-Reset": "4",
               "X-RateLimit-Resource": "reported-bucket"}
    http_client._httpx.get = AsyncMock(return_value=httpx.Response(
        200, json={"Orders": []}, headers=headers,
    ))
    http_client._httpx.delete = AsyncMock(return_value=httpx.Response(
        200, json={"OrderID": "test-broker-id"}, headers=headers,
    ))

    with caplog.at_level("DEBUG", logger=http_module.__name__):
        await http_client.get_orders_by_id("test-account-id", ["test-broker-id"])
        await http_client.cancel_order("test-broker-id")

    evidence = [r for r in caplog.messages if "[RATE-LIMIT]" in r]
    suffix = "status=200 resource='reported-bucket' remaining='110' reset='4' legacy_delay_s=0.000"
    assert evidence == [
        f"[RATE-LIMIT] quota response method=GET endpoint=/brokerage/accounts/*/orders {suffix}",
        f"[RATE-LIMIT] quota response method=DELETE endpoint=/orderexecution/orders {suffix}",
    ]


async def test_protective_stop_first_attempt_preserved_without_delaying_other_requests(
    http_client, quota_clock, caplog,
):
    http_client._max_retries = 1
    requests = []
    entry_replied = asyncio.Event()
    fills = asyncio.Queue()
    low_quota = {
        "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "2", "X-RateLimit-Resource": "orders",
    }
    advance = quota_clock.sleep.side_effect

    async def sleep(seconds):
        await asyncio.sleep(0)
        await advance(seconds)

    async def post(url, *, json, **_):
        assert url.endswith("/orderexecution/orders")
        requests.append((json["OrderType"], quota_clock.now))
        if json["OrderType"] == "Market":
            entry_replied.set()
            return httpx.Response(200, json={"OrderID": "1"}, headers=low_quota)
        if json["OrderType"] == "Limit":
            return _mock_resp(200, {"OrderID": "3"})
        if quota_clock.now < 0.150:
            return _mock_resp(429)
        return _mock_resp(200, {"OrderID": "2"})

    async def get(url, **_):
        assert url.endswith("/brokerage/accounts/SIM1/orders")
        requests.append(("reconciliation", quota_clock.now))
        return _mock_resp(200, {"Orders": []})

    async def entry():
        ack = await http_client.place_order("SIM1", "MNQZ26", "1", "Market", "Buy")
        fills.put_nowait(ack["OrderID"])

    async def protective_stop():
        assert await fills.get() == "1"
        return await http_client.place_order(
            "SIM1", "MNQZ26", "1", "StopMarket", "Sell", stop_price="21000.25",
        )

    async def unrelated_requests():
        await entry_replied.wait()
        assert await http_client.place_order(
            "SIM1", "MESZ26", "1", "Limit", "Buy", limit_price="6000.00",
        ) == {"OrderID": "3"}
        assert await http_client.get_orders("SIM1") == []

    quota_clock.sleep.side_effect = sleep
    http_client._httpx.post = AsyncMock(side_effect=post)
    http_client._httpx.get = AsyncMock(side_effect=get)
    _, stop, _ = await asyncio.wait_for(
        asyncio.gather(entry(), protective_stop(), unrelated_requests()), timeout=2,
    )

    assert stop == {"OrderID": "2"}
    assert requests == [("Market", 0.0), ("Limit", 0.0), ("reconciliation", 0.0),
                        ("StopMarket", 0.2)]
    quota_clock.sleep.assert_awaited_once_with(0.2)
    assert (
        "[RATE-LIMIT] Rate limit nearly exhausted method=POST endpoint=/orderexecution/orders "
        "status=200 resource='orders' remaining='0' reset='2' legacy_delay_s=0.200"
    ) in caplog.messages


async def test_submit_quota_diagnostics_keep_401_and_429_retry_counts(
    http_client, quota_clock, caplog,
):
    body = {"OrderID": "1"}
    http_client._httpx.post = AsyncMock(side_effect=[
        _mock_resp(401),
        _mock_resp(200, {"access_token": "fresh"}),
        httpx.Response(429, headers={"Retry-After": "2.5", "X-RateLimit-Remaining": "0",
                                    "X-RateLimit-Reset": "4", "X-RateLimit-Resource": "orders"}),
        _mock_resp(429),
        _mock_resp(200, body),
    ])

    assert await http_client.place_order("SIM1", "MNQZ26", "1", "Market", "Buy") == body

    calls = http_client._httpx.post.await_args_list
    order_url = f"{http_client.base_url}/orderexecution/orders"
    assert [c.args[0] for c in calls] == [order_url, http_client.auth_url] + [order_url] * 3
    assert [c.kwargs["json"] for c in calls[2:]] == [calls[0].kwargs["json"]] * 3
    assert [c.args[0] for c in quota_clock.sleep.await_args_list] == [2.5, 1.0]
    retry_logs = [r for r in caplog.messages if "Rate limited (429)" in r]
    assert len(retry_logs) == 2
    assert all(order_url in message for message in retry_logs)


# =============================================================================
# place_order() — OrderConfirmId injection and dedup protocol (Group A)
# =============================================================================

def _dedup_ack_body(confirm_id: str | None = None) -> dict:
    """Return a TS duplicate-acknowledge response body."""
    msg = "Order not placed because a unique orderconfirmid already exists."
    return {"Orders": [{"Error": "FAILED", "Message": msg, "OrderID": ""}]}


class TestPlaceOrderConfirmId:
    """place_order() injects OrderConfirmId and handles all dedup paths."""

    @pytest.mark.asyncio
    async def test_place_order_injects_order_confirm_id_when_not_supplied(self, http_client):
        """POST body contains auto-generated OrderConfirmId — exactly 22 hex chars."""
        captured = {}

        async def mock_post(url, headers=None, json=None, **kw):
            captured["body"] = json
            return _mock_resp(200, {"Orders": [{"OrderID": "111", "Message": "Sent order"}]})

        http_client._httpx.post = mock_post
        await http_client.place_order(
            account_id="SIM001", symbol="GCJ26", quantity="1",
            order_type="Market", trade_action="Buy",
        )

        body = captured["body"]
        assert "OrderConfirmID" in body
        cid = body["OrderConfirmID"]
        assert len(cid) == 22
        assert all(c in "0123456789abcdef" for c in cid)

    @pytest.mark.asyncio
    async def test_place_order_uses_supplied_order_confirm_id(self, http_client):
        """Caller-supplied order_confirm_id is placed in POST body verbatim."""
        custom_id = "my-custom-id-abc12345"
        captured = {}

        async def mock_post(url, headers=None, json=None, **kw):
            captured["body"] = json
            return _mock_resp(200, {"Orders": [{"OrderID": "222", "Message": "Sent order"}]})

        http_client._httpx.post = mock_post
        await http_client.place_order(
            account_id="SIM001", symbol="GCJ26", quantity="1",
            order_type="Market", trade_action="Buy",
            order_confirm_id=custom_id,
        )

        assert captured["body"]["OrderConfirmID"] == custom_id

    @pytest.mark.asyncio
    async def test_place_order_normal_success_returns_response_as_is(self, http_client):
        """Normal 200 success response is returned unchanged."""
        expected = {"Orders": [{"Message": "Sent order", "OrderID": "111"}]}
        http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, expected))

        result = await http_client.place_order(
            account_id="SIM001", symbol="GCJ26", quantity="1",
            order_type="Market", trade_action="Buy",
        )

        assert result == expected

    @pytest.mark.asyncio
    async def test_place_order_duplicate_ack_raises_without_a_lookup(self, http_client):
        """Broker orders never echo the confirm id: a duplicate ack is reported, not resolved."""
        http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, {"Orders": [{
            "Error": "FAILED", "Message": "OrderConfirmID must be unique"}]}))
        http_client._httpx.get = AsyncMock()
        with pytest.raises(DuplicateOrderConfirmIdException) as ei:
            await http_client.place_order("SIM1", "GCZ26", "1", "Market", "Buy",
                                          order_confirm_id="cid-1")
        assert ei.value.confirm_id == "cid-1"
        http_client._httpx.get.assert_not_called()

    @pytest.mark.asyncio
    async def test_place_order_non_dedup_body_error_raises_OrderRejectedException(self, http_client):
        """Non-dedup FAILED body raises OrderRejectedException; GET /orders not called."""
        rejection_body = {
            "Orders": [{"Error": "FAILED", "Message": "Insufficient buying power", "OrderID": "reject-999"}]
        }
        post_resp = _mock_resp(200, rejection_body)
        get_mock = AsyncMock()

        http_client._httpx.post = AsyncMock(return_value=post_resp)
        http_client._httpx.get = get_mock

        with pytest.raises(OrderRejectedException) as exc_info:
            await http_client.place_order(
                account_id="SIM001", symbol="GCJ26", quantity="1",
                order_type="Market", trade_action="Buy",
            )

        assert "Insufficient buying power" in exc_info.value.ts_message
        get_mock.assert_not_called()

    @pytest.mark.asyncio
    async def test_place_order_http_5xx_still_raises(self, http_client):
        """HTTP 500 raises a generic exception (pre-existing behavior)."""
        http_client._httpx.post = AsyncMock(return_value=_mock_resp(500, None))

        with pytest.raises(Exception, match="Place order failed"):
            await http_client.place_order(
                account_id="SIM001", symbol="GCJ26", quantity="1",
                order_type="Market", trade_action="Buy",
            )


# =============================================================================
# Exception shape tests (Group C)
# =============================================================================

class TestExceptionShape:
    """DuplicateOrderConfirmIdException and OrderRejectedException expose correct attrs."""

    def test_DuplicateOrderConfirmIdException_exposes_confirm_id_and_message(self):
        """.confirm_id and .message are accessible on the exception."""
        exc = DuplicateOrderConfirmIdException(
            message="TS duplicate message", confirm_id="abc123"
        )
        assert exc.confirm_id == "abc123"
        assert exc.message == "TS duplicate message"

    def test_OrderRejectedException_exposes_ts_message(self):
        """.ts_message is accessible on the exception."""
        exc = OrderRejectedException("Insufficient buying power")
        assert exc.ts_message == "Insufficient buying power"


class TestCachedHttpClientFactory:
    """
    Verify lru_cache singleton behaviour for get_cached_tradestation_http_client.

    Critical invariant: every caller that should share the adapter's
    _token_keepalive_loop MUST pass base_url and allow_custom_base_url
    explicitly, even when the values are the defaults (None / False).
    Python's lru_cache keys on ALL explicitly-passed kwargs, so omitting
    them produces a different cache entry and a separate, un-refreshed
    instance — the root cause of §52 (LESSONS_LEARNED).
    """

    def setup_method(self):
        from tradestation_nt_community.factories import get_cached_tradestation_http_client
        get_cached_tradestation_http_client.cache_clear()

    def teardown_method(self):
        from tradestation_nt_community.factories import get_cached_tradestation_http_client
        get_cached_tradestation_http_client.cache_clear()

    def test_implicit_and_explicit_defaults_are_different_cache_entries(self):
        """Omitting base_url/allow_custom_base_url creates a second instance (the §52 bug)."""
        from tradestation_nt_community.factories import get_cached_tradestation_http_client

        explicit = get_cached_tradestation_http_client(
            client_id="id", client_secret="sec", refresh_token="tok",
            use_sandbox=True, base_url=None, allow_custom_base_url=False,
        )
        implicit = get_cached_tradestation_http_client(
            client_id="id", client_secret="sec", refresh_token="tok",
            use_sandbox=True,
        )
        assert explicit is not implicit, (
            "lru_cache treats implicit defaults as a different key — "
            "callers must always pass base_url and allow_custom_base_url explicitly"
        )

    def test_identical_explicit_kwargs_return_same_instance(self):
        """Same explicit kwargs always hit the cache and return the same object."""
        from tradestation_nt_community.factories import get_cached_tradestation_http_client

        c1 = get_cached_tradestation_http_client(
            client_id="id", client_secret="sec", refresh_token="tok",
            use_sandbox=True, base_url=None, allow_custom_base_url=False,
        )
        c2 = get_cached_tradestation_http_client(
            client_id="id", client_secret="sec", refresh_token="tok",
            use_sandbox=True, base_url=None, allow_custom_base_url=False,
        )
        assert c1 is c2, "Identical explicit kwargs must return the cached singleton"

    def test_run_paper_trading_kwargs_match_factory_kwargs(self):
        """The exact kwargs used in run_paper_trading.py produce the same instance as factories.py."""
        from tradestation_nt_community.factories import get_cached_tradestation_http_client

        # Simulates factories.py (TradeStationLiveDataClientFactory / ExecClientFactory)
        factory_client = get_cached_tradestation_http_client(
            client_id="cid", client_secret="csec", refresh_token="rtok",
            use_sandbox=True, base_url=None, allow_custom_base_url=False,
        )
        # Simulates run_paper_trading.py after the §52 fix
        runner_client = get_cached_tradestation_http_client(
            client_id="cid", client_secret="csec", refresh_token="rtok",
            use_sandbox=True, base_url=None, allow_custom_base_url=False,
        )
        assert factory_client is runner_client, (
            "run_paper_trading.py and factories.py must share the same HTTP client "
            "so that _token_keepalive_loop refreshes the token used by HEAL/RECON/SWEEP"
        )


class TestGetOrdersPaging:
    """GET /orders pages via pageSize/NextToken; without it TS caps at 600 (§207)."""

    @pytest.mark.asyncio
    async def test_follows_next_token_until_the_last_page(self, http_client):
        http_client._httpx.get = AsyncMock(side_effect=[
            _mock_resp(200, {"Orders": [{"OrderID": "1"}, {"OrderID": "2"}], "Errors": [],
                             "NextToken": "t1"}),
            _mock_resp(200, {"Orders": [{"OrderID": "3"}], "Errors": []}),
        ])
        orders = await http_client.get_orders("SIM1", status="Open")
        assert [o["OrderID"] for o in orders] == ["1", "2", "3"]
        first, second = (c.kwargs["params"] for c in http_client._httpx.get.call_args_list)
        assert first == {"pageSize": "600", "status": "Open"}
        assert second == {"pageSize": "600", "status": "Open", "nextToken": "t1"}

    @pytest.mark.asyncio
    async def test_since_is_accepted_but_not_sent(self, http_client):
        http_client._httpx.get = AsyncMock(return_value=_mock_resp(200, {"Orders": []}))
        await http_client.get_orders("SIM1", since="2026-10-01")
        assert "since" not in http_client._httpx.get.call_args.kwargs["params"]

    @pytest.mark.asyncio
    async def test_page_cap_logs_and_returns_what_it_has(self, http_client, caplog):
        http_client._httpx.get = AsyncMock(side_effect=lambda *a, **k: _mock_resp(
            200, {"Orders": [{"OrderID": "x"}], "NextToken": "again"}))
        orders = await http_client.get_orders("SIM1")
        assert len(orders) == TradeStationHttpClient._ORDERS_MAX_PAGES
        assert "[ORDERS-PAGE-CAP]" in caplog.text


class TestGetOrdersById:
    """GET /orders/{ids}: found orders only; 404 = none found (probed 2026-10-16)."""

    @pytest.mark.asyncio
    async def test_returns_found_orders_and_skips_not_found(self, http_client):
        http_client._httpx.get = AsyncMock(return_value=_mock_resp(200, {
            "Orders": [{"OrderID": "1"}],
            "Errors": [{"OrderID": "9", "Error": "NotFound", "Message": "Order ID not found."}]}))
        assert await http_client.get_orders_by_id("SIM1", ["1", "9"]) == [{"OrderID": "1"}]
        assert http_client._httpx.get.call_args.args[0].endswith(
            "/brokerage/accounts/SIM1/orders/1,9")

    @pytest.mark.asyncio
    async def test_http_404_means_none_found(self, http_client):
        http_client._httpx.get = AsyncMock(return_value=_mock_resp(404, {
            "Error": "NotFound", "Message": "No orders were found for the specified Order IDs."}))
        assert await http_client.get_orders_by_id("SIM1", ["9"]) == []

    @pytest.mark.asyncio
    async def test_chunks_of_50_ids(self, http_client):
        http_client._httpx.get = AsyncMock(return_value=_mock_resp(200, {"Orders": []}))
        await http_client.get_orders_by_id("SIM1", [str(i) for i in range(120)])
        assert http_client._httpx.get.await_count == 3

    @pytest.mark.asyncio
    async def test_other_http_errors_raise(self, http_client):
        http_client._httpx.get = AsyncMock(return_value=_mock_resp(500, {}))
        with pytest.raises(Exception, match="HTTP 500"):
            await http_client.get_orders_by_id("SIM1", ["1"])


@pytest.mark.parametrize("group", [False, True], ids=["single", "group"])
@pytest.mark.xfail(
    strict=True, raises=pytest.fail.Exception,
    reason="4.223: accepted submit is held by the post-response quota sleep",
)
async def test_accepted_submit_returns_before_quota_sleep(http_client, monkeypatch, group):
    sleeping = asyncio.Event()
    release = asyncio.Event()
    body = {"Orders": [{"OrderID": "1"}, {"OrderID": "2"}]} if group else {"OrderID": "1"}
    http_client._httpx.post = AsyncMock(return_value=httpx.Response(200, json=body, headers={
        "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "2",
        "X-RateLimit-Resource": "orders",
    }))

    async def hold_sleep(_):
        sleeping.set()
        await release.wait()

    monkeypatch.setattr(http_module, "asyncio", SimpleNamespace(sleep=hold_sleep))
    submit = (
        http_client.place_order_group("OCO", [{}, {}]) if group
        else http_client.place_order("SIM1", "MNQZ26", "1", "Market", "Buy")
    )
    task = asyncio.create_task(submit)
    hold_started = asyncio.create_task(sleeping.wait())
    try:
        done, _ = await asyncio.wait(
            (task, hold_started), timeout=2, return_when=asyncio.FIRST_COMPLETED,
        )
        assert done, "submit neither returned nor reached the quota sleep"
    finally:
        release.set()
        hold_started.cancel()
        await asyncio.gather(hold_started, return_exceptions=True)
        assert await asyncio.wait_for(task, timeout=2) == body
    http_client._httpx.post.assert_awaited_once()
    if task not in done:
        pytest.fail("accepted submit was held by the quota sleep")
