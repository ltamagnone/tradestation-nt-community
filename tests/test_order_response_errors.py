"""HTTP-200 bodies: top-level Errors[], partial groups, replace/cancel Error (LESSONS §207)."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, call

import httpx
import pytest

from tests.test_http_client import _mock_resp, http_client, quota_clock  # noqa: F401 (fixtures)
from tests.test_late_accept_cancel import _group_stub
from tradestation_nt_community.execution import TradeStationExecutionClient as C
from tradestation_nt_community.http.client import (
    DuplicateOrderConfirmIdException,
    OrderGroupPartialException,
    OrderRejectedException,
    OrderResponseAmbiguousException,
)

LEG = {
    "AccountID": "SIM1",
    "Symbol": "GCZ26",
    "Quantity": "1",
    "OrderType": "StopMarket",
    "TradeAction": "Sell",
    "TimeInForce": {"Duration": "GTC"},
    "StopPrice": "1",
}


@pytest.mark.parametrize("status", [200, 201])
@pytest.mark.parametrize("body, exception, message", [
    ({"Error": "FAILED"}, OrderResponseAmbiguousException, "FAILED"),
    ({"Error": "FAILED", "Message": "Broker unavailable", "OrderID": "123"},
     OrderResponseAmbiguousException, "Broker unavailable"),
    ({"Error": "FAILED", "Message": "Broker unavailable", "Orders": [{"OrderID": "123"}]},
     OrderResponseAmbiguousException, "Broker unavailable"),
    ({"Error": "FAILED", "Message": "OrderConfirmID must be unique"},
     DuplicateOrderConfirmIdException, "OrderConfirmID must be unique"),
])
async def test_place_order_top_level_error(
    http_client, quota_clock, monkeypatch, status, body, exception, message,
):
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(status, json=body, headers={
            "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "2",
            "X-RateLimit-Resource": "orders",
        })

    async with http_client._httpx, httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        monkeypatch.setattr(http_client, "_httpx", http)
        with pytest.raises(exception, match=message) as error:
            await http_client.place_order("SIM1", "GCZ26", "1", "Market", "Buy",
                                          order_confirm_id="cid-1")

    assert [(r.method, r.url.path) for r in requests] == [("POST", "/v3/orderexecution/orders")]
    quota_clock.sleep.assert_awaited_once_with(0.2)
    if exception is DuplicateOrderConfirmIdException:
        assert error.value.confirm_id == "cid-1"
        assert error.value.message == message
    else:
        assert str(error.value) == message


async def test_place_order_top_level_errors_reject(http_client, quota_clock):
    body = {"Errors": [{"Error": "FAILED", "Message": "Order failed. Reason: contract expired."}]}
    http_client._httpx.post = AsyncMock(return_value=httpx.Response(200, json=body, headers={
        "X-RateLimit-Remaining": "0", "X-RateLimit-Resource": "orders",
    }))
    with pytest.raises(OrderRejectedException, match="contract expired"):
        await http_client.place_order("SIM1", "GCZ26", "1", "Market", "Buy")
    http_client._httpx.post.assert_awaited_once()
    quota_clock.sleep.assert_awaited_once_with(0.2)


async def test_group_partial_raises_with_the_landed_ids(http_client):  # noqa: F811
    http_client._httpx.post = AsyncMock(
        return_value=_mock_resp(
            200,
            {
                "Orders": [{"OrderID": "11", "Message": "ok"}],
                "Errors": [{"Error": "FAILED", "Message": "leg 2 rejected"}],
            },
        )
    )
    with pytest.raises(OrderGroupPartialException) as ei:
        await http_client.place_order_group("OCO", [LEG, LEG])
    assert ei.value.landed_order_ids == ["11"]
    assert "leg 2 rejected" in ei.value.ts_message


async def test_group_count_mismatch_without_errors_is_partial(http_client):  # noqa: F811
    http_client._httpx.post = AsyncMock(
        return_value=_mock_resp(200, {"Orders": [{"OrderID": "11"}]})
    )
    with pytest.raises(OrderGroupPartialException):
        await http_client.place_order_group("OCO", [LEG, LEG])


async def test_group_all_failed_is_a_plain_rejection(http_client):  # noqa: F811
    http_client._httpx.post = AsyncMock(
        return_value=_mock_resp(
            200,
            {
                "Errors": [
                    {"Error": "FAILED", "Message": "no margin"},
                    {"Error": "FAILED", "Message": "no margin"},
                ]
            },
        )
    )
    with pytest.raises(OrderRejectedException) as ei:
        await http_client.place_order_group("OCO", [LEG, LEG])
    assert not isinstance(ei.value, OrderGroupPartialException)
    assert "no margin" in ei.value.ts_message


async def test_group_full_success_unchanged(http_client):  # noqa: F811
    body = {"Orders": [{"OrderID": "11"}, {"OrderID": "12"}], "Errors": []}
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, body))
    assert await http_client.place_order_group("OCO", [LEG, LEG]) == body


# Cancel 200 bodies are observe-only: a wrong raise on cancel would emit cancel_rejected for
# orders the broker did cancel. A replace Error body raises since 4.143 (recovery decides).
SPEC_PUT_OK = {"Message": "Cancel/Replace order sent.", "OrderID": "123456789"}
SPEC_DELETE_OK = {"Message": "Cancel request sent", "OrderID": "123456789"}


async def test_spec_success_bodies_pass_silently(http_client, caplog):  # noqa: F811
    http_client._httpx.put = AsyncMock(return_value=_mock_resp(200, SPEC_PUT_OK))
    http_client._httpx.delete = AsyncMock(return_value=_mock_resp(200, SPEC_DELETE_OK))
    assert await http_client.replace_order("77", "1", "StopMarket", stop_price="1") == SPEC_PUT_OK
    assert await http_client.cancel_order("77") == SPEC_DELETE_OK
    assert "[ORDER-BODY-ERROR]" not in caplog.text


async def test_replace_body_error_is_logged_and_raised(http_client, caplog):  # noqa: F811
    # 4.143 (was observe-only): the [ORDER-BODY-ERROR] line stays, then the replace raises
    # ReplaceBodyErrorException so the execution client hands it to the §241 recovery.
    from tradestation_nt_community.http.client import ReplaceBodyErrorException
    body = {"Error": "FAILED", "Message": "Invalid stop price"}
    http_client._httpx.put = AsyncMock(return_value=_mock_resp(200, body))
    with pytest.raises(ReplaceBodyErrorException) as ei:
        await http_client.replace_order("77", "1", "StopMarket", stop_price="1")
    assert ei.value.failures == ["Invalid stop price"]
    assert "[ORDER-BODY-ERROR] replace 77: HTTP 200 with ['Invalid stop price']" in caplog.text


async def test_cancel_body_error_is_logged_not_raised(http_client, caplog):  # noqa: F811
    body = {"Error": "FAILED", "Message": "Not an open order."}
    http_client._httpx.delete = AsyncMock(return_value=_mock_resp(200, body))
    assert await http_client.cancel_order("77") == body
    assert "[ORDER-BODY-ERROR]" in caplog.text and "Not an open order" in caplog.text


async def test_group_partial_cancels_landed_legs_and_rejects_every_leg():
    stub, cmd = _group_stub([False, False])
    stub._client.place_order_group = AsyncMock(
        side_effect=OrderGroupPartialException("leg 2 rejected", ["90"])
    )
    await C._submit_order_group(stub, cmd, "OCO", [{}, {}])
    stub._client.cancel_order.assert_awaited_once_with("90")
    assert stub.generate_order_rejected.call_count == 2
    assert [c.kwargs["reason"] for c in stub.generate_order_rejected.call_args_list] == [
        "partial placement (cancel attempted): leg 2 rejected",
    ] * 2
    stub.generate_order_accepted.assert_not_called()
    assert any("[GROUP-PARTIAL]" in str(c.args[0]) for c in stub._log.error.call_args_list)


async def test_group_partial_cancel_failure_logs_protection_checks():
    stub, cmd = _group_stub([False, False, False])
    cmd.order_list.instrument_id = "GCZ26.TRADESTATION"
    # Keep a runner classification phrase at the end of the existing 162-character detail.
    detail = "x" * 142 + "contract has expired"
    stub._client.place_order_group = AsyncMock(
        side_effect=OrderGroupPartialException(detail + " (leg 3 rejected)", ["90", "91"])
    )
    stub._client.cancel_order = AsyncMock(side_effect=[RuntimeError("HTTP 500"), {}])

    await C._submit_order_group(stub, cmd, "BRK", [LEG, LEG, LEG])

    assert stub._client.cancel_order.await_args_list == [call("90"), call("91")]
    reason = f"partial placement (cancel attempted): {detail}"
    assert [(c.kwargs["client_order_id"], c.kwargs["reason"])
            for c in stub.generate_order_rejected.call_args_list] == [
        ("O-0", reason), ("O-1", reason), ("O-2", reason),
    ]
    stub.generate_order_accepted.assert_not_called()
    summary, failure = [c.args[0] for c in stub._log.error.call_args_list]
    assert "[GROUP-PARTIAL] cancel of #90 failed: HTTP 500" in failure
    assert "check /orders and /positions" in failure
    assert "Verify fills, linked legs and remaining protection" in failure
    assert "Cancel only if neither this leg nor any linked leg protects a position" in failure
    assert "cancel it manually" not in failure
    assert "/orders cancel" not in failure
    assert "[GROUP-PARTIAL]" in summary and "GCZ26.TRADESTATION" in summary
    assert "attempting to cancel the landed legs" in summary and "['90', '91']" in summary


@pytest.mark.parametrize("extra_ids", [["95", "96"], ["9" * 500]], ids=["count", "length"])
async def test_group_partial_summary_bounds_reported_ids(extra_ids):
    stub, cmd = _group_stub([False, False])
    reported_ids = ["90", "91", "92", "93", *extra_ids]
    stub._client.place_order_group = AsyncMock(
        side_effect=OrderGroupPartialException("unexpected group response", reported_ids)
    )

    await C._submit_order_group(stub, cmd, "OCO", [LEG, LEG])

    summary = stub._log.error.call_args.args[0]
    id_field = summary.split("reported leg IDs (up to 5)=", 1)[1].split("; body=", 1)[0]
    assert id_field.startswith("['90', '91', '92', '93', '9")
    assert repr(extra_ids[-1]) not in id_field
    assert len(id_field) <= 203
    assert stub._client.cancel_order.await_args_list == [call(t) for t in reported_ids]


async def test_group_late_accept_cancel_failure_keeps_live_warning():
    stub, cmd = _group_stub([True, False])
    stub._client.cancel_order = AsyncMock(side_effect=[RuntimeError("HTTP 500"), {}])

    await C._submit_order_group(stub, cmd, "OCO", [LEG, LEG])

    assert stub._log.error.call_args.args[0] == (
        "[LATE-ACCEPT-CANCELLED] O-0 cancel of #90 failed: HTTP 500"
        " - cancel it manually (/orders cancel)"
    )


async def test_partial_group_cleanup_cancels_on_first_attempt_before_fill(http_client, quota_clock):
    stub, cmd = _group_stub([False, False])
    stub._client = http_client
    requests = []
    leg_status = "working"
    body = {"Orders": [{"OrderID": "90"}, {"Error": "FAILED", "Message": "no margin"}]}

    async def post(url, **_):
        requests.append(("POST", url, quota_clock.now))
        return httpx.Response(200, json=body, headers={
            "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "2",
            "X-RateLimit-Resource": "orders",
        })

    async def delete(url, **_):
        nonlocal leg_status
        requests.append(("DELETE", url, quota_clock.now))
        if quota_clock.now < 0.175:
            return _mock_resp(429)
        if quota_clock.now >= 0.500:
            leg_status = "filled"
            return _mock_resp(200, {"Error": "FAILED", "Message": "Not an open order."})
        leg_status = "canceled"
        return _mock_resp(200, {"OrderID": "90"})

    http_client._httpx.post = AsyncMock(side_effect=post)
    http_client._httpx.delete = AsyncMock(side_effect=delete)
    await C._submit_order_group(stub, cmd, "OCO", [LEG, LEG])

    assert leg_status == "canceled"
    base = f"{http_client.base_url}/orderexecution"
    assert requests == [("POST", f"{base}/ordergroups", 0.0),
                        ("DELETE", f"{base}/orders/90", 0.2)]
    quota_clock.sleep.assert_awaited_once_with(0.2)
    assert stub.generate_order_rejected.call_count == 2
    stub.generate_order_accepted.assert_not_called()
    assert stub._ts_order_id_to_client_order_id == {}


async def test_replace_sends_only_spec_fields(http_client):  # noqa: F811
    http_client._httpx.put = AsyncMock(return_value=_mock_resp(200, {"OrderID": "77"}))
    await http_client.replace_order("77", "1", "StopMarket", stop_price="2000.5")
    assert http_client._httpx.put.call_args.kwargs["json"] == {
        "Quantity": "1",
        "StopPrice": "2000.5",
    }


async def test_partial_group_with_a_leg_both_sent_and_failed(http_client):  # noqa: F811
    """An Orders[] entry carrying OrderID AND Error is a failure, not a landed leg."""
    body = {"Orders": [{"OrderID": "11", "Message": "ok"},
                       {"OrderID": "12", "Error": "FAILED", "Message": "leg 2 rejected"}]}
    http_client._httpx.post = AsyncMock(return_value=_mock_resp(200, body))
    with pytest.raises(OrderGroupPartialException) as ei:
        await http_client.place_order_group("OCO", [LEG, LEG])
    assert ei.value.landed_order_ids == ["11"]
    assert ei.value.body == body


async def test_group_partial_rejects_a_leg_missing_from_the_cache():
    stub, cmd = _group_stub([False, False])
    stub._cache.order.side_effect = lambda coid: None
    stub._client.place_order_group = AsyncMock(
        side_effect=OrderGroupPartialException("leg 2 rejected", ["90"], body={"Orders": []}))
    await C._submit_order_group(stub, cmd, "OCO", [{}, {}])
    stub._client.cancel_order.assert_awaited_once_with("90")
    assert stub.generate_order_rejected.call_count == 2


async def test_group_partial_error_log_carries_the_body():
    stub, cmd = _group_stub([False, False])
    stub._client.place_order_group = AsyncMock(side_effect=OrderGroupPartialException(
        "leg 2 rejected", ["90"], body={"Orders": [{"OrderID": "90"}]}))
    await C._submit_order_group(stub, cmd, "OCO", [{}, {}])
    logged = [str(c.args[0]) for c in stub._log.error.call_args_list if "[GROUP-PARTIAL]" in str(c.args[0])]
    assert logged and '"OrderID": "90"' in logged[0]


async def test_late_accept_still_skips_uncached_legs():
    """The late-accept path keeps its old rule: a closed leg and an UNCACHED leg are both
    left alone (only still-open cached legs are rejected)."""
    stub, cmd = _group_stub([True, False])
    closed = MagicMock()
    closed.is_closed = True
    stub._cache.order.side_effect = lambda coid: {"O-0": closed}.get(coid)   # O-1 uncached
    await C._submit_order_group(stub, cmd, "OCO", [{}, {}])
    assert stub.generate_order_rejected.call_count == 0


async def test_group_partial_unserialisable_body_still_cancels_and_rejects():
    """A body json.dumps cannot render must not stop the landed legs from being cancelled:
    the log line formats it with default=str (2026-10-19 item 4)."""
    stub, cmd = _group_stub([False, False])
    stub._client.place_order_group = AsyncMock(side_effect=OrderGroupPartialException(
        "leg 2 rejected", ["90"], body={"Orders": [{"OrderID": "90", "x": object()}]}))
    await C._submit_order_group(stub, cmd, "OCO", [{}, {}])
    stub._client.cancel_order.assert_awaited_once_with("90")
    assert stub.generate_order_rejected.call_count == 2
    stub.generate_order_accepted.assert_not_called()
    logged = [str(c.args[0]) for c in stub._log.error.call_args_list
              if "[GROUP-PARTIAL]" in str(c.args[0])]
    assert logged and '"OrderID": "90"' in logged[0] and "<object object at" in logged[0]


async def test_order_submit_log_cannot_reject_a_placed_order(monkeypatch):
    """[ORDER-SUBMIT] is formatted after TradeStation placed the order and before
    OrderAccepted: a value json.dumps cannot render must not turn a live order into an NT
    rejection (default=str, 2026-10-19 item 4)."""
    from tests.test_kit import make_market_order
    from tests.test_order_attribution import _build_submit_command, _make_submit_order_stub
    from tradestation_nt_community import execution as exec_mod

    marker = object()
    monkeypatch.setattr(exec_mod, "order_attribution", lambda order: {"tags": [marker]})
    stub = _make_submit_order_stub()
    await C._submit_order(stub, _build_submit_command(make_market_order(tags=None)))
    stub.generate_order_accepted.assert_called_once()
    stub.generate_order_rejected.assert_not_called()
    logged = [str(c.args[0]) for c in stub._log.info.call_args_list
              if c.args and "[ORDER-SUBMIT]" in str(c.args[0])]
    assert logged and '"ts_order_id": "TS-123"' in logged[0]
