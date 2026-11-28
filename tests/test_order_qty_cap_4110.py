"""OPEN_POINTS 4.110: hard maximum order quantity (new exposure per order)."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.identifiers import InstrumentId, Symbol, Venue

from tests.test_http_client import http_client  # noqa: F401 (fixture)
from tests.test_kit import make_market_order
from tests.test_order_attribution import _build_submit_command, _make_submit_order_stub
from tradestation_nt_community import execution as ex
from tradestation_nt_community.execution import TradeStationExecutionClient as C
from tradestation_nt_community.http.client import OrderRejectedException
from tradestation_nt_community.order_limits import (
    MAX_ORDER_QTY_CAP,
    ORDER_QTY_CAP_REASON_PREFIX,
    OrderQtyCapRejected,
    OrderQtyLimits,
    opening_qty,
    parse_ceiling,
    symbol_root,
)


# ---- pure module ---------------------------------------------------------------------
def test_markers_exported():
    assert MAX_ORDER_QTY_CAP == 1 and ex.MAX_ORDER_QTY_CAP == 1
    assert ex.ORDER_QTY_CAP_REASON_PREFIX == ORDER_QTY_CAP_REASON_PREFIX == "ORDER-QTY-CAP: "


@pytest.mark.parametrize("sym,root", [("ESZ26", "ES"), ("@MESH27", "MES"), ("GCJ26", "GC"),
                                      ("BTCF27", "BTC"), ("ES", "ES")])
def test_symbol_root(sym, root):
    assert symbol_root(sym) == root


def test_opening_qty():
    assert opening_qty(False, 16, 8) == 8      # SELL 16 from long 8: only 8 is new
    assert opening_qty(False, 8, 8) == 0
    assert opening_qty(True, 8, -3) == 5
    assert opening_qty(False, 8, 0) == 8
    assert opening_qty(False, 8, -2) == 8      # adds to the short
    assert opening_qty(True, 1, 5) == 1


def test_per_strategy_caps_backstop_and_ceiling():
    lim = OrderQtyLimits.build({"A-1": 3, "B-2": 8})
    assert lim.cap_for("A-1") == 3 and lim.cap_for("B-2") == 8
    assert lim.cap_for("C-3") == 8 and lim.cap_for(None) == 8      # backstop = the largest
    assert lim.active
    capped = OrderQtyLimits.build({"A-1": 3, "B-2": 8}, ceiling=5)
    assert capped.cap_for("A-1") == 3 and capped.cap_for("B-2") == 5 and capped.cap_for(None) == 5
    assert not OrderQtyLimits().active and OrderQtyLimits().cap_for("X") == 0
    assert OrderQtyLimits(max_order_qty=4).cap_for("X") == 4       # ceiling alone


def test_parse_ceiling():
    assert parse_ceiling({}) == 0 and parse_ceiling({"TS_MAX_ORDER_QTY": ""}) == 0
    assert parse_ceiling({"TS_MAX_ORDER_QTY": "10"}) == 10
    for bad in ("x", "-1"):
        with pytest.raises(ValueError):
            parse_ceiling({"TS_MAX_ORDER_QTY": bad})


def test_rejected_exception_name_and_reason():
    e = OrderQtyCapRejected("ESZ26 30 > cap 25")
    assert isinstance(e, OrderRejectedException) and "Rejected" in type(e).__name__
    assert str(e).startswith(ORDER_QTY_CAP_REASON_PREFIX)
    assert not str(e).startswith("SUBMIT-AMBIGUOUS")


# ---- exec client: single orders ------------------------------------------------------
GC = InstrumentId(Symbol("GCJ26"), Venue("TRADESTATION"))


def _stub(cap=25, pos=0.0, ceiling=0, others=None):
    """``cap`` = the contracts the runner sized strategy S-001 with (0 = not in the map)."""
    stub = _make_submit_order_stub()
    m = dict(others or {})
    if cap:
        m["S-001"] = cap
    stub._order_qty_limits = OrderQtyLimits.build(m, ceiling=ceiling)
    p = MagicMock()
    p.signed_qty = pos
    stub._cache.positions_open = MagicMock(return_value=[p] if pos else [])
    return stub


async def _submit(stub, order):
    await C._submit_order(stub, _build_submit_command(order))


async def test_entry_above_cap_rejected_nothing_sent():
    stub = _stub(cap=25)
    await _submit(stub, make_market_order(quantity=26))
    stub._client.place_order.assert_not_called()
    stub.generate_order_rejected.assert_called_once()
    reason = stub.generate_order_rejected.call_args.kwargs["reason"]
    assert reason.startswith(ORDER_QTY_CAP_REASON_PREFIX)
    assert any("[ORDER-QTY-CAP]" in str(c.args[0]) for c in stub._log.error.call_args_list)
    stub.generate_order_denied.assert_not_called()
    stub.generate_order_accepted.assert_not_called()


async def test_observed_maxima_pass_at_cap_25():
    # (the live maxima are 8 lots: sized 8 below, and sized 25 here)
    # SELL 8 entry
    s = _stub(25)
    await _submit(s, make_market_order(quantity=8, side=OrderSide.SELL))
    s._client.place_order.assert_awaited_once()
    assert s._client.place_order.call_args.kwargs["qty_checked"] is True
    # 16-lot reversal from long 8 (only 8 is new exposure)
    s = _stub(25, pos=8.0)
    await _submit(s, make_market_order(quantity=16, side=OrderSide.SELL))
    s._client.place_order.assert_awaited_once()
    s.generate_order_rejected.assert_not_called()


async def test_reversal_opening_above_cap_rejected():
    s = _stub(cap=5, pos=8.0)   # SELL 16 from long 8 opens 8 > 5
    await _submit(s, make_market_order(quantity=16, side=OrderSide.SELL))
    s._client.place_order.assert_not_called()
    s.generate_order_rejected.assert_called_once()
    s2 = _stub(cap=8, pos=8.0)  # opens exactly 8: allowed
    await _submit(s2, make_market_order(quantity=16, side=OrderSide.SELL))
    s2._client.place_order.assert_awaited_once()


async def test_reduce_only_never_refused_even_above_cap():
    stub = _stub(cap=2, pos=30.0)
    order = make_market_order(quantity=30, side=OrderSide.SELL)
    order = MagicMock(wraps=order)  # is_reduce_only is read-only on the real order
    order.is_reduce_only = True
    order.quantity = 30
    assert C._qty_cap_refusal(stub, order) is None
    assert any("[ORDER-QTY-CAP-EXIT]" in str(c.args[0])
               for c in stub._log.warning.call_args_list)


async def test_entry_above_sized_n_refused_exactly_n_passes():
    s = _stub(cap=3)
    await _submit(s, make_market_order(quantity=4))
    s._client.place_order.assert_not_called()
    s2 = _stub(cap=3)
    await _submit(s2, make_market_order(quantity=3))
    s2._client.place_order.assert_awaited_once()


async def test_reversal_2n_from_plus_n_passes_sized_n():
    s = _stub(cap=8, pos=8.0)       # long 8, SELL 16 opens 8 == n
    await _submit(s, make_market_order(quantity=16, side=OrderSide.SELL))
    s._client.place_order.assert_awaited_once()


async def test_unmapped_strategy_gets_the_backstop_and_ceiling_lowers():
    s = _stub(cap=0, others={"OTHER-1": 5, "OTHER-2": 2})     # S-001 unmapped: backstop 5
    await _submit(s, make_market_order(quantity=6))
    s._client.place_order.assert_not_called()
    s2 = _stub(cap=0, others={"OTHER-1": 5})
    await _submit(s2, make_market_order(quantity=5))
    s2._client.place_order.assert_awaited_once()
    s3 = _stub(cap=8, ceiling=4)                               # optional ceiling: min
    await _submit(s3, make_market_order(quantity=5))
    s3._client.place_order.assert_not_called()


async def test_observed_maxima_pass_when_sized_8():
    s = _stub(8)
    await _submit(s, make_market_order(quantity=8, side=OrderSide.SELL))
    s._client.place_order.assert_awaited_once()
    s = _stub(8, pos=8.0)
    await _submit(s, make_market_order(quantity=16, side=OrderSide.SELL))
    s._client.place_order.assert_awaited_once()
    s = _stub(8)
    legs = [_leg(0, 8, True), _leg(1, 8, True)]
    s._client.place_order_group = AsyncMock(return_value={"Orders": [
        {"OrderID": "1"}, {"OrderID": "2"}]})
    await C._submit_order_group(s, _group(legs, s), "OCO", [{}, {}])
    s._client.place_order_group.assert_awaited_once()


async def test_aggregated_instance_cap_is_the_summed_n():
    # the runner registers one id with the instance's TOTAL sized n (5 + 3)
    s = _stub(5 + 3)
    await _submit(s, make_market_order(quantity=8))
    s._client.place_order.assert_awaited_once()
    s = _stub(5 + 3)
    await _submit(s, make_market_order(quantity=9))
    s._client.place_order.assert_not_called()


async def test_nothing_configured_is_off():
    off = _stub(cap=0)
    off._order_qty_limits = OrderQtyLimits()
    await _submit(off, make_market_order(quantity=500))
    off._client.place_order.assert_awaited_once()


async def test_untouched_when_no_limits_object():
    stub = _make_submit_order_stub()   # MagicMock limits: treated as off
    await _submit(stub, make_market_order(quantity=500))
    stub._client.place_order.assert_awaited_once()


# ---- groups --------------------------------------------------------------------------
def _leg(k, qty, reduce_only, side=OrderSide.SELL, parent=None):
    o = MagicMock()
    o.client_order_id = f"G-{k}"
    o.instrument_id = GC
    o.quantity = qty
    o.side = side
    o.is_reduce_only = reduce_only
    o.parent_order_id = parent
    o.strategy_id = "S-001"
    return o


def _group(orders, stub):
    cmd = MagicMock()
    cmd.order_list.orders = orders
    cmd.order_list.id = "OL-1"
    cmd.strategy_id = "S-001"
    stub._cache.order = MagicMock(return_value=None)
    return cmd


async def test_oco_exit_8_lots_passes_at_cap_25():
    stub = _stub(25)
    legs = [_leg(0, 8, True), _leg(1, 8, True)]
    stub._client.place_order_group = AsyncMock(return_value={"Orders": [
        {"OrderID": "1"}, {"OrderID": "2"}]})
    await C._submit_order_group(stub, _group(legs, stub), "OCO", [{}, {}])
    stub._client.place_order_group.assert_awaited_once()
    assert stub._client.place_order_group.call_args.kwargs["qty_checked"] is True
    stub.generate_order_rejected.assert_not_called()


async def test_oco_exit_above_cap_not_refused_when_reduce_only():
    stub = _stub(2)
    legs = [_leg(0, 8, True), _leg(1, 8, True)]
    stub._client.place_order_group = AsyncMock(return_value={"Orders": [
        {"OrderID": "1"}, {"OrderID": "2"}]})
    await C._submit_order_group(stub, _group(legs, stub), "OCO", [{}, {}])
    stub._client.place_order_group.assert_awaited_once()


async def test_group_breach_rejects_every_leg_nothing_sent():
    stub = _stub(5)
    legs = [_leg(0, 8, False), _leg(1, 8, True)]
    stub._client.place_order_group = AsyncMock()
    await C._submit_order_group(stub, _group(legs, stub), "OCO", [{}, {}])
    stub._client.place_order_group.assert_not_called()
    assert stub.generate_order_rejected.call_count == 2


async def test_bracket_child_exempt_unless_larger_than_parent():
    stub = _stub(25)
    parent = _leg(0, 5, False, side=OrderSide.BUY)
    ok = _leg(1, 5, False, parent=parent.client_order_id)
    assert C._qty_cap_refusal(stub, ok, parent_qty=5) is None
    big = _leg(2, 6, False, parent=parent.client_order_id)
    # larger than parent but within the cap: still a breach only if over cap -> exempt/opened=6 <= 25
    assert C._qty_cap_refusal(stub, big, parent_qty=5) is None
    stub2 = _stub(5)
    assert C._qty_cap_refusal(stub2, big, parent_qty=5) is not None
    assert C._qty_cap_refusal(stub2, ok, parent_qty=5) is None


# ---- modify guard --------------------------------------------------------------------
async def test_modify_quantity_increase_above_cap_rejected_before_put():
    stub = _stub(cap=5)
    stub._client_order_id_to_ts_order_id = {"O-001": "TS-1"}
    order = MagicMock()
    order.quantity = 2
    order.is_reduce_only = False
    order.instrument_id = GC
    stub._cache.order = MagicMock(return_value=order)
    stub._partial_orders = {}
    cmd = MagicMock()
    cmd.client_order_id = "O-001"
    cmd.quantity = 9
    cmd.strategy_id = "S-001"
    cmd.instrument_id = GC
    stub._client.replace_order = AsyncMock()
    await C._modify_order(stub, cmd)
    stub._client.replace_order.assert_not_called()
    stub.generate_order_modify_rejected.assert_called_once()
    assert stub.generate_order_modify_rejected.call_args.kwargs["reason"].startswith(
        ORDER_QTY_CAP_REASON_PREFIX)


# ---- HTTP backstop -------------------------------------------------------------------
def _ok_resp():
    r = MagicMock()
    r.status_code = 200
    r.json = MagicMock(return_value={"Orders": [{"OrderID": "1", "Message": "ok"}]})
    r.text = ""
    return r


async def test_http_no_limits_no_change(http_client):  # noqa: F811
    http_client._request = AsyncMock(return_value=_ok_resp())
    await http_client.place_order("A", "ESZ26", "500", "Market", "Buy")
    http_client._request.assert_awaited_once()


async def test_http_over_cap_raises_before_request(http_client):  # noqa: F811
    http_client._request = AsyncMock(return_value=_ok_resp())
    http_client.set_order_qty_limits(OrderQtyLimits.build({'S-X': 10}))
    with pytest.raises(OrderQtyCapRejected):
        await http_client.place_order("A", "ESZ26", "11", "Market", "Buy")
    http_client._request.assert_not_called()
    await http_client.place_order("A", "ESZ26", "10", "Market", "Buy")
    await http_client.place_order("A", "ESZ26", "99", "Market", "Buy", qty_checked=True)
    assert http_client._request.await_count == 2


async def test_http_close_bounded_by_position_not_cap(http_client, caplog):  # noqa: F811
    http_client._request = AsyncMock(return_value=_ok_resp())
    http_client.set_order_qty_limits(OrderQtyLimits.build({'S-X': 10}))
    await http_client.place_order("A", "ESZ26", "12", "Market", "Sell", closes_position_qty=12)
    with pytest.raises(OrderQtyCapRejected):   # would flip the position
        await http_client.place_order("A", "ESZ26", "13", "Market", "Sell",
                                      closes_position_qty=12)
    assert http_client._request.await_count == 1


async def test_http_group_each_leg_checked(http_client):  # noqa: F811
    http_client._request = AsyncMock(return_value=_ok_resp())
    http_client.set_order_qty_limits(OrderQtyLimits.build({'S-X': 10}))
    legs = [{"Symbol": "ESZ26", "Quantity": "5"}, {"Symbol": "ESZ26", "Quantity": "11"}]
    with pytest.raises(OrderQtyCapRejected):
        await http_client.place_order_group("OCO", legs)
    http_client._request.assert_not_called()
    http_client.set_order_qty_limits(None)
    http_client._request = AsyncMock(return_value=_ok_resp())
    try:
        await http_client.place_order_group("OCO", legs)
    except Exception:
        pass
    http_client._request.assert_awaited_once()


async def test_http_replace_backstop(http_client):  # noqa: F811
    http_client._request = AsyncMock(return_value=_ok_resp())
    http_client.set_order_qty_limits(OrderQtyLimits.build({'S-X': 10}))
    with pytest.raises(OrderQtyCapRejected):
        await http_client.replace_order("1", "11", "Limit", limit_price="1")
    http_client._request.assert_not_called()
