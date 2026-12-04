"""Cancel acknowledgement and partial fill handling, requested-cancel filter and shadow reports."""
from __future__ import annotations

import json
from functools import partial
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, MagicMock

import pytest
from nautilus_trader.common.component import TestClock
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.events import OrderCanceled, OrderFilled
from nautilus_trader.model.identifiers import ClientOrderId, StrategyId, TraderId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.test_kit.stubs.events import TestEventStubs

from tests.test_inflight_and_partials import (
    COID, IID, TS_ID, _engine, _fills, _m, _poll, _query, _sse, _stub, ts_order)
from tradestation_nt_community.execution import TradeStationExecutionClient as C
from tradestation_nt_community.execution import _track_partial


def _cmd():
    return NS(client_order_id=COID, instrument_id=IID, strategy_id=StrategyId("S-001"))


@pytest.mark.parametrize("cancel_path", ["single", "batch", "all"])
@pytest.mark.parametrize("deliver", [_sse, _poll])
@pytest.mark.parametrize(("mode", "terminal", "executed"), [
    ("ordinary", "FLL", 3),
    ("ordinary", "FLP", 2),
    ("ordinary", "CAN", 1),
    ("ordinary", "CAN", 0),
    ("tagged", "FLL", 3),
    ("tracked_partial", "CAN", 2),
    ("booked_partial", "CAN", 2),
])
async def test_mapped_delete_ack_leaves_order_open_for_terminal_execution(
    instrument, cancel_path, deliver, mode, terminal, executed,
):
    cmd = _cmd()
    factory = OrderFactory(TraderId("TESTER-001"), cmd.strategy_id, TestClock())
    price = Price.from_str("100.0")
    order = factory.limit(
        IID, OrderSide.BUY, Quantity.from_int(3), price, client_order_id=COID,
        tags=["WAIT-BROKER-CANCEL"] if mode == "tagged" else None,
    )
    order.apply(TestEventStubs.order_submitted(order))
    order.apply(TestEventStubs.order_accepted(order, venue_order_id=VenueOrderId(TS_ID)))
    booked = int(mode == "booked_partial")
    if booked:
        order.apply(TestEventStubs.order_filled(
            order, instrument, last_qty=Quantity.from_int(booked), last_px=price,
        ))
    order.apply(TestEventStubs.order_pending_cancel(order))

    m = _race_stub()
    m._cache.order.return_value = order
    m._cache.instrument.return_value = instrument
    m._cancel_requested_coids = {}
    m._note_cancel_requested = partial(C._note_cancel_requested, m)
    m._register_cancel_verify = partial(C._register_cancel_verify, m)
    m._client.cancel_order = AsyncMock(return_value=None)

    def apply_fill(**kwargs):
        order.apply(TestEventStubs.order_filled(
            order, instrument, last_qty=kwargs["last_qty"], last_px=kwargs["last_px"],
            trade_id=kwargs["trade_id"],
        ))

    m.generate_order_filled.side_effect = apply_fill
    m.generate_order_canceled.side_effect = lambda **kwargs: order.apply(
        TestEventStubs.order_canceled(order),
    )
    if mode == "tracked_partial":
        await _sse(m, ts_order("FPR", exec_qty=1))
        assert COID in m._partial_orders

    if cancel_path == "single":
        await C._cancel_order(m, cmd)
    elif cancel_path == "batch":
        m._cancel_order = partial(C._cancel_order, m)
        await C._batch_cancel_orders(m, NS(cancels=[cmd]))
    else:
        m._cache.orders_open.return_value = [order]
        m._cache.orders_inflight.return_value = []
        cmd.order_side = OrderSide.BUY
        await C._cancel_all_orders(m, cmd)

    m._client.cancel_order.assert_awaited_once_with(order_id=TS_ID)
    m._client.get_orders.assert_not_called()
    m._client.get_orders_by_id.assert_not_called()
    m.generate_order_canceled.assert_not_called()
    m.generate_order_cancel_rejected.assert_not_called()
    m.generate_order_filled.assert_not_called()
    assert order.status == OrderStatus.PENDING_CANCEL
    assert C._cancel_was_requested(m, COID)
    assert m._cancel_verify_pending[TS_ID][2] is True
    m._log.info.assert_any_call(f"[CANCEL-AWAIT-TERMINAL] {COID} #{TS_ID}")

    event = ts_order(terminal, exec_qty=executed)
    await deliver(m, event)
    other_path = _poll if deliver is _sse else _sse
    await other_path(m, event)

    assert order.filled_qty == Quantity.from_int(executed)
    assert [fill["last_qty"] for fill in _fills(m)] == (
        [Quantity.from_int(executed - booked)] if executed > booked else []
    )
    if terminal == "FLL":
        assert order.status == OrderStatus.FILLED
        m.generate_order_canceled.assert_not_called()
    else:
        assert order.status == OrderStatus.CANCELED
        m.generate_order_canceled.assert_called_once()
        assert isinstance(order.last_event, OrderCanceled)
        if executed > booked:
            assert isinstance(order.events[-2], OrderFilled)
    assert not m._partial_orders


async def test_cancel_all_preserves_unmapped_order_behavior():
    m = MagicMock()
    p, q = MagicMock(), MagicMock()
    p.client_order_id, p.venue_order_id = COID, VenueOrderId("1")
    q.client_order_id, q.venue_order_id = ClientOrderId("O-OTHER"), VenueOrderId("2")
    m._ts_order_id_to_client_order_id = {"2": COID}  # Mapping points to a different order.
    m._cache.orders_open.return_value = [p, q]
    m._cache.orders_inflight.return_value = []
    m._partial_orders = {COID: (1, 1)}
    m._client.cancel_order = AsyncMock()
    cmd = NS(instrument_id=IID, strategy_id=MagicMock(), order_side=OrderSide.NO_ORDER_SIDE)
    await C._cancel_all_orders(m, cmd)
    assert m._client.cancel_order.await_count == 2
    assert m.generate_order_canceled.call_count == 1
    assert m.generate_order_canceled.call_args.kwargs["client_order_id"] == q.client_order_id


async def test_partial_cancel_then_flp_is_fill_of_executed_then_cancel():
    m = _m(qty=3)
    m._partial_orders = {COID: (2, 1)}
    await _poll(m, ts_order("FLP", exec_qty=2))
    fills = _fills(m)
    assert len(fills) == 1 and float(fills[0]["last_qty"]) == 2
    m.generate_order_canceled.assert_called_once()
    assert m._partial_orders == {}


async def test_partial_cancel_race_lat_then_fll_is_one_full_fill_no_cancel():
    m = _m(qty=3)
    m._partial_orders = {COID: (2, 1)}
    await _poll(m, ts_order("LAT", exec_qty=2))  # the cancel was too late
    assert _fills(m) == []
    m.generate_order_canceled.assert_not_called()
    await _poll(m, ts_order("FLL", exec_qty=3))
    fills = _fills(m)
    assert len(fills) == 1 and float(fills[0]["last_qty"]) == 3
    m.generate_order_canceled.assert_not_called()


# ------------------------------------------------------------------ minors m-1..m-3
def test_m1_inflight_recovery_failure_returns_none():
    loop, _, cache, order = _engine("accepted")
    order.apply(__import__("nautilus_trader.test_kit.stubs.events", fromlist=["x"])
                .TestEventStubs.order_pending_update(order))
    from nautilus_trader.model.objects import Price
    s = _stub(cache, [ts_order("OPN")])
    s._pending_modify_trigger_price = {order.client_order_id: Price.from_str("99.0")}
    s._modify_inflight = {}
    s._pending_amend_meta = {}
    s._check_order_statuses = AsyncMock(side_effect=RuntimeError("HTTP 500"))
    assert _query(loop, s) is None  # no exception out of generate_order_status_report


@pytest.mark.parametrize("deliver", [_sse, _poll])
async def test_m2_fill_emit_raise_un_advances_status_so_next_read_retries(deliver):
    m = _m(qty=3)
    m.generate_order_filled.side_effect = RuntimeError("boom")
    try:
        await deliver(m, ts_order("FLL", exec_qty=3))
    except RuntimeError:
        pass
    assert TS_ID not in m._order_last_status
    m.generate_order_filled.side_effect = None
    await deliver(m, ts_order("FLL", exec_qty=3))
    assert len(_fills(m)) == 2 and m._order_last_status[TS_ID] == "FLL"  # retried (1 failed + 1 ok)


@pytest.mark.parametrize("deliver", [_sse, _poll])
async def test_m2_flp_emit_raise_un_advances_status(deliver):
    m = _m(qty=3)
    m.generate_order_filled.side_effect = RuntimeError("boom")
    await deliver(m, ts_order("FLP", exec_qty=2))
    assert TS_ID not in m._order_last_status


def test_m3_partial_qty_summed_over_legs():
    m = MagicMock()
    m._partial_orders = {}
    o = ts_order("FPR", qty=2, exec_qty=1)
    o["Legs"].append({"QuantityOrdered": "1", "ExecQuantity": "1"})
    _track_partial(m, o, COID, 5)
    msg = m._log.warning.call_args.args[0]
    assert "[PARTIAL-FILL]" in msg and "2/3" in msg


@pytest.mark.parametrize("deliver", [_sse, _poll])
async def test_m3_stale_partial_cleared_when_nt_order_closed_and_status_unchanged(deliver):
    m = _m(qty=3)
    await deliver(m, ts_order("FPR", exec_qty=1))
    assert COID in m._partial_orders
    m._cache.order.return_value.is_closed = True  # closed by NT meanwhile, broker still FPR
    await deliver(m, ts_order("FPR", exec_qty=1))
    assert m._partial_orders == {}


# ------------------------------------------------------- requested-cancel filter (shared)
def test_requested_cancel_filter_is_the_single_helper():
    s = MagicMock()
    s._cancel_was_requested = lambda c: False
    out = C._requested_cancel_filter(s, {"Status": "CAN"}, COID, TS_ID)
    assert out["Status"] == "ACK"
    s._cancel_was_requested = lambda c: True
    assert C._requested_cancel_filter(s, {"Status": "OUT"}, COID, TS_ID)["Status"] == "OUT"
    assert C._requested_cancel_filter(s, {"Status": "OPN"}, COID, TS_ID)["Status"] == "OPN"


# ------------------------------------------------------------------ shadow mode
def _shadow_client(order, requested=False):
    s = MagicMock()
    s._cache.order.return_value = order
    s._log = MagicMock()
    s._shadow_own_sig = {}
    s._cancel_was_requested = lambda c: requested
    s._remember_shadow_sig = lambda c, g: C._remember_shadow_sig(s, c, g)
    return s


def _lines(s):
    return [c.args[0] for c in s._log.info.call_args_list
            if "[RECON-SHADOW-OWN]" in str(c.args[0])]


def test_shadow_logs_one_json_line_when_broker_differs_and_emits_nothing():
    _, _, cache, order = _engine("accepted")
    s = _shadow_client(order, requested=True)
    C._shadow_own_order(s, ts_order("FLP", exec_qty=2), order.client_order_id, TS_ID)
    (line,) = _lines(s)
    rec = json.loads(line.split("[RECON-SHADOW-OWN] ", 1)[1])
    assert rec["status"] == "FLP" and rec["exec_qty"] == "2" and rec["filled_qty"] == "0"
    assert rec["avg_px_present"] is True and rec["requested_cancel"] is True
    assert rec["cache_status"] == "ACCEPTED"
    # dedup: the same state again logs nothing more
    C._shadow_own_order(s, ts_order("FLP", exec_qty=2), order.client_order_id, TS_ID)
    assert len(_lines(s)) == 1
    for name in ("generate_order_filled", "generate_order_canceled", "generate_order_rejected",
                 "generate_order_updated", "generate_order_status_report"):
        getattr(s, name).assert_not_called()


def test_shadow_silent_when_broker_agrees_with_cache():
    _, _, cache, order = _engine("accepted")
    s = _shadow_client(order)
    C._shadow_own_order(s, ts_order("OPN", exec_qty=0), order.client_order_id, TS_ID)
    assert _lines(s) == []


def test_shadow_avg_px_absent_flag():
    _, _, cache, order = _engine("accepted")
    s = _shadow_client(order)
    C._shadow_own_order(s, ts_order("FLL", exec_qty=3, price="0"), order.client_order_id, TS_ID)
    assert json.loads(_lines(s)[0].split("] ", 1)[1])["avg_px_present"] is False


async def test_mass_status_reports_stay_withheld_and_log_shadow():
    _, _, cache, order = _engine("accepted")
    s = MagicMock()
    s._client.get_orders = AsyncMock(return_value=[ts_order("FLL", exec_qty=3)])
    s._account_id = "SIM0000001F"
    s._ts_order_id_to_client_order_id = {TS_ID: order.client_order_id}
    s._is_own_cached_order = lambda c, t=None: True
    s._shadow_own_order = lambda o, c, t: C._shadow_own_order(s, o, c, t)
    s._cache = cache
    s._log = MagicMock()
    s._shadow_own_sig = {}
    s._cancel_was_requested = lambda c: False
    s._remember_shadow_sig = lambda c, g: C._remember_shadow_sig(s, c, g)
    cmd = NS(instrument_id=None, open_only=False)
    assert await C.generate_order_status_reports(s, cmd) == []
    assert len(_lines(s)) == 1
    s._parse_order_status_report.assert_not_called()


def test_report_own_orders_flag_defaults_false_and_is_unused():
    from tradestation_nt_community.config import TradeStationExecClientConfig
    assert TradeStationExecClientConfig(account_id="x").report_own_orders is False


# ------------------------------------------------------- I-2: CAN/OUT/EXP with executed qty
@pytest.mark.parametrize("deliver", [_sse, _poll])
@pytest.mark.parametrize("code", ["CAN", "OUT", "EXP"])
async def test_cancel_with_executed_qty_delivers_fill_before_cancel(deliver, code):
    m = _m(qty=3)
    order_of_events = []
    m.generate_order_filled.side_effect = lambda **k: order_of_events.append("fill")
    m.generate_order_canceled.side_effect = lambda **k: order_of_events.append("cancel")
    await deliver(m, ts_order(code, exec_qty=2))
    assert order_of_events == ["fill", "cancel"]
    assert float(_fills(m)[0]["last_qty"]) == 2


@pytest.mark.parametrize("deliver", [_sse, _poll])
async def test_cancel_without_executed_qty_has_no_fill(deliver):
    m = _m(qty=3)
    await deliver(m, ts_order("CAN", exec_qty=0))
    assert _fills(m) == []
    m.generate_order_canceled.assert_called_once()


@pytest.mark.parametrize("deliver", [_sse, _poll])
async def test_cancel_with_executed_qty_but_no_price_retries_without_cancelling(deliver):
    m = _m(qty=3)
    m._cache.order.return_value.price = None
    await deliver(m, ts_order("CAN", exec_qty=2, price=None, LimitPrice="0"))
    m.generate_order_canceled.assert_not_called()
    assert TS_ID not in m._order_last_status


@pytest.mark.parametrize("failed_read", [False, True])
def test_missing_terminal_evidence_after_delete_ack(failed_read):
    loop, _, cache, order = _engine("pending_cancel")
    try:
        s = _stub(cache, fail=failed_read)
        s._client.cancel_order = AsyncMock(return_value=None)
        s._note_cancel_requested = partial(C._note_cancel_requested, s)
        s._register_cancel_verify = partial(C._register_cancel_verify, s)
        loop.run_until_complete(C._cancel_order(s, order))

        assert _query(loop, s) is None
        s.generate_order_canceled.assert_not_called()
        assert order.status == OrderStatus.PENDING_CANCEL
        log = s._log.error if failed_read else s._log.warning
        assert "no report, NT will retry" in log.call_args.args[0]
    finally:
        loop.close()


def test_inflight_requested_cancel_with_executed_qty_reports_partial_fill():
    """M-8: not None (NT would fabricate a bare OrderCanceled after its retries) but an
    FPR-shaped PARTIALLY_FILLED report; the real engine applies the executed qty."""
    loop, eng, cache, order = _engine("pending_cancel")
    rep = _query(loop, _stub(cache, [ts_order("CAN", exec_qty=2)], requested=True))
    assert rep is not None and rep.order_status == OrderStatus.PARTIALLY_FILLED
    assert rep.filled_qty == Quantity.from_int(2)
    assert float(rep.avg_px) > 0
    eng._reconcile_order_report(rep, [])
    assert order.filled_qty == Quantity.from_int(2)
    assert order.status != OrderStatus.CANCELED      # never a bare cancel with filled 0
    # no price in the TS order: the order's own limit price is the resolver fallback
    loop, _, cache, _ = _engine("pending_cancel")
    rep = _query(loop, _stub(cache, [ts_order("CAN", exec_qty=2, price=None)], requested=True))
    assert rep.order_status == OrderStatus.PARTIALLY_FILLED and float(rep.avg_px) == 100.0
    # nothing executed: the requested cancel still reports CANCELED
    rep = _query(loop, _stub(cache, [ts_order("CAN", exec_qty=0)], requested=True))
    assert rep.order_status == OrderStatus.CANCELED


def test_shadow_signature_dict_is_bounded():
    s = MagicMock()
    s._shadow_own_sig = {}
    for i in range(2105):
        C._remember_shadow_sig(s, i, "x")
    assert len(s._shadow_own_sig) == 2000 and 0 not in s._shadow_own_sig


# ---------------------------------------------------------------- §225 cancel-event dedup
def _race_stub():
    """A mapped order with a shared SSE/poll cancel deduplication marker."""
    m = _m()
    m._client_order_id_to_ts_order_id = {COID: TS_ID}
    m._emitted_cancel_coids = {}
    return m


async def test_stream_out_during_rest_cancel_emits_one_ordercanceled():
    """§225 (es_30_1440, 2026-10-22/23): the stream's OUT arrived while the REST cancel
    was still awaiting its response; both paths emitted OrderCanceled and NT logged
    `InvalidStateTrigger: CANCELED -> CANCELED` (the strategy saw the event twice)."""
    m = _race_stub()

    async def _stream_wins(**_kw):
        await _sse(m, ts_order("OUT"))

    m._client.cancel_order = AsyncMock(side_effect=_stream_wins)
    await C._cancel_order(m, _cmd())
    assert m.generate_order_canceled.call_count == 1
    m._register_cancel_verify.assert_any_call(TS_ID)  # §111/§149 re-issue keeps requested=True


async def test_stream_out_after_rest_cancel_emits_one_ordercanceled():
    m = _race_stub()
    m._client.cancel_order = AsyncMock(return_value=None)
    await C._cancel_order(m, _cmd())
    m.generate_order_canceled.assert_not_called()
    await _sse(m, ts_order("OUT"))
    assert m.generate_order_canceled.call_count == 1


async def test_cancels_of_different_orders_are_not_deduped():
    m = _race_stub()
    m._client.cancel_order = AsyncMock(return_value=None)
    other = ClientOrderId("O-OTHER")
    m._ts_order_id_to_client_order_id["999"] = other
    await _sse(m, ts_order("OUT"))
    await _sse(m, ts_order("OUT", OrderID="999"))
    assert [call.kwargs["client_order_id"] for call in m.generate_order_canceled.call_args_list] == [
        COID, other,
    ]


async def test_cancel_all_skips_and_logs_a_cancel_the_stream_already_emitted():
    """§225 cancel-all: the stream's OUT emitted first; the REST path emits nothing and
    logs [CANCEL-DUP] so OPEN_POINTS 3.6 can see this path (it was silent)."""
    m = MagicMock()
    q = MagicMock()
    q.client_order_id, q.venue_order_id = COID, VenueOrderId("2")
    m._cache.orders_open.return_value = [q]
    m._cache.orders_inflight.return_value = []
    m._ts_order_id_to_client_order_id = {}
    m._partial_orders = {}
    m._emitted_cancel_coids = {COID: None}
    m._client.cancel_order = AsyncMock()
    cmd = NS(instrument_id=IID, strategy_id=MagicMock(), order_side=OrderSide.NO_ORDER_SIDE)
    await C._cancel_all_orders(m, cmd)
    m.generate_order_canceled.assert_not_called()
    logged = " ".join(str(c.args[0]) for c in m._log.info.call_args_list)
    assert f"[CANCEL-DUP] {COID}" in logged
    m._register_cancel_verify.assert_called_once_with("2")
