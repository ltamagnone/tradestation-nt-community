"""§268 Part A: fast-fill probe for MARKET orders.

The TS order stream can stay connected while it delivers no order events (11-05: an MNQ
MARKET fill seen 35 s late, by the safety poll). ``fast_fill_probe_secs`` after a MARKET
accept, the adapter reads that one order only if its outcome was not already processed;
a fill found there is booked (``fill-source=fast-probe``), ``[ORDER-STREAM-SILENT]`` is
logged, a catch-up poll runs and the order stream is reconnected (at most once per 60 s).
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from nautilus_trader.model.enums import ContingencyType, OrderSide, OrderStatus, OrderType
from nautilus_trader.model.identifiers import ClientOrderId, InstrumentId, StrategyId
from nautilus_trader.model.objects import Quantity

import tradestation_nt_community.execution as ex
from tradestation_nt_community.config import TradeStationExecClientConfig
from tradestation_nt_community.execution import TradeStationExecutionClient as C
from tradestation_nt_community.http import client as http_module
from tradestation_nt_community.http.client import BrokerReadError
from tests.test_http_client import http_client, quota_clock  # noqa: F401 (fixtures)
from tests.test_kit import make_market_order
from tests.test_late_accept_cancel import _group_stub
from tests.test_order_attribution import _build_submit_command, _make_submit_order_stub
from tests.test_order_groups import _limit_order, _market_order, _stop_order

IID = InstrumentId.from_str("MNQZ26.TRADESTATION")
TS_ID = "1001"
COID = ClientOrderId("O-MKT")
DELAY = 0.01


def row(status, exec_qty=1, price="21000.25"):
    return {
        "OrderID": TS_ID, "Status": status, "OrderType": "Market", "FilledPrice": price,
        "Legs": [{"QuantityOrdered": "1", "ExecQuantity": str(exec_qty),
                  "BuyOrSell": "Buy", "Symbol": "MNQZ26"}],
    }


def _client(by_id=None, poll_rows=None):
    """A stub execution client with the real probe/event/poll methods' state."""
    cached = MagicMock()
    cached.is_closed = False
    cached.status = OrderStatus.ACCEPTED
    cached.strategy_id = StrategyId("S-001")
    cached.instrument_id = IID
    cached.quantity = Quantity.from_int(1)
    cached.filled_qty = Quantity.from_int(0)
    cached.trigger_price = None
    cached.price = None
    m = MagicMock()
    m._loop = asyncio.get_running_loop()
    m._account_id = "SIM1"
    m._ts_order_id_to_client_order_id = {TS_ID: COID}
    m._order_last_status = {}
    m._pending_modify_trigger_price = {}
    m._modify_inflight = {}
    m._pending_amend_meta = {}
    m._cancel_verify_pending = {}
    m._status_watch = {}
    m._partial_orders = {}
    m._emitted_exec_hwm = {}
    m._verify_pending_cancels = AsyncMock()
    m._recheck_watched_statuses = MagicMock()
    m._cache = MagicMock()
    m._cache.order.return_value = cached
    m._clock = MagicMock()
    m._clock.timestamp_ns.return_value = 1_800_000_000_000_000_000
    m._log = MagicMock()
    m._fast_fill_probe_secs = DELAY
    m._fast_fill_probes = {}
    m._stream_terminal_seen = {}
    m._disconnecting = False
    m._last_forced_order_reconnect = None
    m._FORCED_RECONNECT_MIN_S = C._FORCED_RECONNECT_MIN_S
    m._stream_client = MagicMock()
    m._stream_client.request_reconnect = MagicMock(return_value=True)
    m._client = MagicMock()
    m._client.get_orders_by_id = AsyncMock(return_value=by_id if by_id is not None else [])
    m._client.get_orders = AsyncMock(return_value=poll_rows or [])
    m._check_order_statuses = AsyncMock()
    return m


def _market():
    return NS(order_type=OrderType.MARKET, client_order_id=COID)


async def _run_probe(m):
    C._schedule_fast_fill_probe(m, _market(), TS_ID)
    tasks = list(m._fast_fill_probes.values())
    assert len(tasks) == 1
    await asyncio.gather(*tasks)


def _fills(m):
    return m.generate_order_filled.call_args_list


def _logs(fn):
    return [str(c.args[0]) for c in fn.call_args_list]


# ------------------------------------------------------------------- config / wiring
def test_config_default_is_five_seconds():
    assert TradeStationExecClientConfig(account_id="X").fast_fill_probe_secs == 5.0


def test_factory_passes_the_setting_through():
    import inspect

    from tradestation_nt_community import factories
    assert "fast_fill_probe_secs=config.fast_fill_probe_secs" in inspect.getsource(factories)
    assert inspect.signature(C.__init__).parameters["fast_fill_probe_secs"].default == 5.0


# ------------------------------------------------------------------------- behaviour
async def test_probe_noop_when_stream_filled_first():
    m = _client(by_id=[row("FLL")])
    C._schedule_fast_fill_probe(m, _market(), TS_ID)
    await C._process_order_event(m, row("FLL"))        # the stream delivers in < 1 s
    await asyncio.gather(*m._fast_fill_probes.values())
    m._client.get_orders_by_id.assert_not_awaited()     # healthy stream: no broker call
    assert len(_fills(m)) == 1
    assert "[fill-source=sse]" in " ".join(_logs(m._log.info))
    m._stream_client.request_reconnect.assert_not_called()
    m._check_order_statuses.assert_not_awaited()


async def test_probe_noop_when_nt_order_already_closed():
    m = _client(by_id=[row("FLL")])
    m._cache.order.return_value.is_closed = True
    await _run_probe(m)
    m._client.get_orders_by_id.assert_not_awaited()


async def test_probe_books_dropped_fill_and_reconnects():
    m = _client(by_id=[row("FLL")])
    await _run_probe(m)
    m._client.get_orders_by_id.assert_awaited_once_with("SIM1", [TS_ID])
    assert len(_fills(m)) == 1
    assert _fills(m)[0].kwargs["client_order_id"] == COID
    assert any("[fill-source=fast-probe]" in s for s in _logs(m._log.info))
    silent = [s for s in _logs(m._log.warning) if "[ORDER-STREAM-SILENT]" in s]
    assert len(silent) == 1
    assert silent[0].startswith(
        f"[ORDER-STREAM-SILENT] TS order {TS_ID} ({COID}): FLL seen by the fast probe ")
    assert silent[0].endswith(
        "s after accept, not by the order stream - catch-up poll + stream reconnect")
    m._check_order_statuses.assert_awaited_once()
    m._stream_client.request_reconnect.assert_called_once_with("orders")
    assert m._order_last_status[TS_ID] == "FLL"
    assert m._fast_fill_probes == {}                     # done callback cleaned up


@pytest.mark.parametrize("status", ["OPN", "ACK", "DON", "FPR", "UCN", "TSC", "ZZZ"])
async def test_probe_still_working_does_nothing(status):
    m = _client(by_id=[row(status)])
    await _run_probe(m)
    m._client.get_orders_by_id.assert_awaited_once()
    m.generate_order_filled.assert_not_called()
    m.generate_order_canceled.assert_not_called()
    m.generate_order_rejected.assert_not_called()
    assert TS_ID not in m._order_last_status            # not fed through the status path
    m._stream_client.request_reconnect.assert_not_called()
    m._check_order_statuses.assert_not_awaited()
    assert not any("[ORDER-STREAM-SILENT]" in s for s in _logs(m._log.warning))


@pytest.mark.parametrize("exc", [BrokerReadError("orders/1001", ["ServiceUnavailable"]),
                                 asyncio.TimeoutError(), RuntimeError("HTTP 503")])
async def test_probe_read_failure_is_unknown(exc):
    m = _client()
    m._client.get_orders_by_id = AsyncMock(side_effect=exc)
    await _run_probe(m)
    m.generate_order_filled.assert_not_called()
    m._stream_client.request_reconnect.assert_not_called()
    m._check_order_statuses.assert_not_awaited()
    assert m._log.warning.call_count == 1
    assert "state unknown" in _logs(m._log.warning)[0]
    assert TS_ID not in m._order_last_status


@pytest.mark.parametrize("rows", [[], None, [{"OrderID": "999", "Status": "FLL"}],
                                  [{"OrderID": TS_ID}]])
async def test_probe_not_found_is_unknown(rows):
    m = _client(by_id=rows)
    m._client.get_orders_by_id = AsyncMock(return_value=rows)
    await _run_probe(m)
    m.generate_order_filled.assert_not_called()
    m._stream_client.request_reconnect.assert_not_called()
    m._check_order_statuses.assert_not_awaited()
    assert m._log.warning.call_count == 1
    assert "not found at the broker - state unknown" in _logs(m._log.warning)[0]


async def test_probe_and_stream_same_fill_once():
    """Review Focus 1: probe, stream and safety poll all see the same FLL -> one fill."""
    m = _client(by_id=[row("FLL")], poll_rows=[row("FLL")])
    m._check_order_statuses = lambda: C._check_order_statuses(m)  # the real catch-up poll
    await _run_probe(m)
    await C._process_order_event(m, row("FLL"))          # the late stream copy
    await C._check_order_statuses(m)                     # the 30 s safety poll
    assert len(_fills(m)) == 1


async def test_stream_fill_during_probe_read_is_not_silent():
    """The stream delivers while the by-id read is in flight: one fill, no false alarm."""
    m = _client()

    async def read(*_a, **_k):
        await C._process_order_event(m, row("FLL"))      # stream lands mid-read
        return [row("FLL")]

    m._client.get_orders_by_id = AsyncMock(side_effect=read)
    await _run_probe(m)
    assert len(_fills(m)) == 1
    assert not any("[ORDER-STREAM-SILENT]" in s for s in _logs(m._log.warning))
    m._stream_client.request_reconnect.assert_not_called()


async def test_probe_finds_rejected_market_books_it_and_flags_stream():
    m = _client(by_id=[{"OrderID": TS_ID, "Status": "REJ", "RejectReason": "margin"}])
    await _run_probe(m)
    m.generate_order_rejected.assert_called_once()
    m._stream_client.request_reconnect.assert_called_once_with("orders")


async def test_reconnect_rate_limited_60s(monkeypatch):
    t = [1000.0]
    monkeypatch.setattr(ex, "_mono", lambda: t[0])
    m = _client(by_id=[row("FLL")])
    await _run_probe(m)
    assert m._stream_client.request_reconnect.call_count == 1
    # a second silent fill on another order 10 s later
    t[0] = 1010.0
    m._ts_order_id_to_client_order_id["1002"] = ClientOrderId("O-MKT2")
    r2 = dict(row("FLL"), OrderID="1002")
    m._client.get_orders_by_id = AsyncMock(return_value=[r2])
    C._schedule_fast_fill_probe(m, NS(order_type=OrderType.MARKET,
                                      client_order_id=ClientOrderId("O-MKT2")), "1002")
    await asyncio.gather(*m._fast_fill_probes.values())
    assert m._stream_client.request_reconnect.call_count == 1   # rate limited
    assert m._check_order_statuses.await_count == 2             # catch-up poll still runs
    # after 60 s another forced reconnect is allowed
    t[0] = 1061.0
    C._force_order_stream_reconnect(m)
    assert m._stream_client.request_reconnect.call_count == 2


@pytest.mark.parametrize("otype", [OrderType.LIMIT, OrderType.STOP_MARKET,
                                   OrderType.STOP_LIMIT, OrderType.MARKET_IF_TOUCHED])
async def test_only_market_orders_probed(otype):
    m = _client()
    C._schedule_fast_fill_probe(m, NS(order_type=otype, client_order_id=COID), TS_ID)
    assert m._fast_fill_probes == {}


async def test_submit_order_schedules_probe_for_market():
    order = make_market_order(tags=None)
    stub = _make_submit_order_stub()
    stub._cancel_if_closed_before_accept = AsyncMock(return_value=False)
    stub._loop = asyncio.get_running_loop()
    stub._fast_fill_probe_secs = 3600.0     # never fires during the test
    stub._fast_fill_probes = {}
    stub._stream_client = MagicMock()
    stub._schedule_fast_fill_probe = MagicMock(side_effect=AssertionError("must be class call"))
    await C._submit_order(stub, _build_submit_command(order))
    stub.generate_order_accepted.assert_called_once()
    stub.generate_order_rejected.assert_not_called()
    assert list(stub._fast_fill_probes) == [order.client_order_id]
    await C._cancel_fast_fill_probes(stub)
    assert stub._fast_fill_probes == {}


async def test_submit_order_never_rejects_when_scheduling_fails():
    """A probe scheduling error must never turn an accepted order into a reject."""
    order = make_market_order(tags=None)
    stub = _make_submit_order_stub()
    stub._cancel_if_closed_before_accept = AsyncMock(return_value=False)
    stub._loop = MagicMock()
    stub._loop.create_task.side_effect = RuntimeError("loop closed")
    stub._fast_fill_probe_secs = 5.0
    stub._fast_fill_probes = {}
    stub._stream_client = MagicMock()
    await C._submit_order(stub, _build_submit_command(order))
    stub.generate_order_accepted.assert_called_once()
    stub.generate_order_rejected.assert_not_called()


async def test_existing_mock_stubs_schedule_nothing():
    """Stubs without the probe attributes (MagicMock secs) schedule no probe."""
    order = make_market_order(tags=None)
    stub = _make_submit_order_stub()
    stub._cancel_if_closed_before_accept = AsyncMock(return_value=False)
    await C._submit_order(stub, _build_submit_command(order))
    stub._loop.create_task.assert_not_called()
    stub.generate_order_rejected.assert_not_called()


async def test_group_orders_never_probed():
    stub, cmd = _group_stub([False, False])
    for o in cmd.order_list.orders:
        o.order_type = OrderType.MARKET
    stub._loop = asyncio.get_running_loop()
    stub._fast_fill_probe_secs = 5.0
    stub._fast_fill_probes = {}
    stub._stream_client = MagicMock()
    await C._submit_order_group(stub, cmd, "OCO", [{}, {}])
    assert stub.generate_order_accepted.call_count == 2
    assert stub._fast_fill_probes == {}


async def test_polling_mode_schedules_nothing():
    m = _client()
    m._stream_client = None
    C._schedule_fast_fill_probe(m, _market(), TS_ID)
    assert m._fast_fill_probes == {}


async def test_probe_cancelled_on_disconnect():
    """Review Focus 2: a pending probe at disconnect -> cancelled, no read, no exception."""
    m = _client(by_id=[row("FLL")])
    m._fast_fill_probe_secs = 3600.0
    C._schedule_fast_fill_probe(m, _market(), TS_ID)
    task = next(iter(m._fast_fill_probes.values()))
    await asyncio.sleep(0)                              # probe is now sleeping
    m._fill_poll_task = None
    m._token_keepalive_task = None
    m._status_safety_poll_task = None
    m._client.close = AsyncMock()
    await C._disconnect(m)
    assert task.cancelled()
    assert m._fast_fill_probes == {}
    m._client.get_orders_by_id.assert_not_awaited()
    m.generate_order_filled.assert_not_called()
    m._log.error.assert_not_called()
    m._client.close.assert_awaited_once()


async def test_probe_cancelled_mid_read_does_nothing():
    m = _client()
    started = asyncio.Event()

    async def hang(*_a, **_k):
        started.set()
        await asyncio.sleep(3600)

    m._client.get_orders_by_id = AsyncMock(side_effect=hang)
    C._schedule_fast_fill_probe(m, _market(), TS_ID)
    await started.wait()
    await C._cancel_fast_fill_probes(m)
    m.generate_order_filled.assert_not_called()
    m._log.warning.assert_not_called()
    m._log.error.assert_not_called()


async def test_probe_disabled_with_zero():
    m = _client(by_id=[row("FLL")])
    m._fast_fill_probe_secs = 0.0
    C._schedule_fast_fill_probe(m, _market(), TS_ID)
    assert m._fast_fill_probes == {}
    await asyncio.sleep(DELAY * 3)
    m._client.get_orders_by_id.assert_not_awaited()


async def test_process_order_event_default_label_is_sse():
    m = _client()
    await C._process_order_event(m, row("FLL"))
    assert any("[fill-source=sse]" in s for s in _logs(m._log.info))


async def test_stream_delivered_but_unprocessed_is_not_silent(monkeypatch):
    """Review minor: the stream DID deliver FLL but processing failed -> the probe retries,
    logs [FAST-PROBE], and neither logs SILENT nor forces a reconnect."""
    m = _client(by_id=[row("FLL")])
    orig = ex._emit_fill_delta
    calls = []

    def flaky(*a, **k):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("boom")
        return orig(*a, **k)

    monkeypatch.setattr(ex, "_emit_fill_delta", flaky)
    C._schedule_fast_fill_probe(m, _market(), TS_ID)
    with pytest.raises(RuntimeError):
        await C._process_order_event(m, row("FLL"))      # stream path: fails, un-advances
    assert TS_ID not in m._order_last_status
    await asyncio.gather(*m._fast_fill_probes.values())
    assert len(_fills(m)) == 1                           # the probe booked it
    warns = _logs(m._log.warning)
    assert not any("[ORDER-STREAM-SILENT]" in w for w in warns)
    assert (f"[FAST-PROBE] TS order {TS_ID} ({COID}): stream delivered FLL but it was not "
            f"processed - retried via the probe, no stream reconnect") in warns
    m._stream_client.request_reconnect.assert_not_called()
    assert TS_ID not in m._stream_terminal_seen          # cleaned with the probe


async def test_probe_own_processing_failure_is_not_silent(monkeypatch):
    m = _client(by_id=[row("FLL")])

    def boom(*a, **k):
        raise RuntimeError("kaput")

    monkeypatch.setattr(ex, "_emit_fill_delta", boom)
    await _run_probe(m)
    assert not any("[ORDER-STREAM-SILENT]" in w for w in _logs(m._log.warning))
    errs = _logs(m._log.error)
    assert any(f"[FAST-PROBE] TS order {TS_ID} ({COID}): processing failed: kaput" in e
               for e in errs)
    m._stream_client.request_reconnect.assert_not_called()
    m._check_order_statuses.assert_not_awaited()


async def test_probe_not_scheduled_while_disconnecting():
    m = _client(by_id=[row("FLL")])
    m._disconnecting = True
    C._schedule_fast_fill_probe(m, _market(), TS_ID)
    assert m._fast_fill_probes == {}
    m._disconnecting = False
    C._schedule_fast_fill_probe(m, _market(), TS_ID)
    assert len(m._fast_fill_probes) == 1
    await C._cancel_fast_fill_probes(m)


async def test_disconnect_sets_flag_and_connect_clears_it():
    import inspect
    src_d = inspect.getsource(C._disconnect)
    assert src_d.index("self._disconnecting = True") < src_d.index("_cancel_fast_fill_probes")
    assert "self._disconnecting = False" in inspect.getsource(C._connect)


@pytest.fixture
async def early_fill(monkeypatch, tmp_path, http_client):  # noqa: F811
    """Run real submit, reply parsing and SSE dispatch against gated broker I/O."""
    m = _client()
    m._client = http_client
    m._early_fill_submits = 0
    m._early_fills = {}
    m._last_early_fill_drop = None
    m._ts_order_id_to_client_order_id.clear()
    m._client_order_id_to_ts_order_id = {}
    m._cancel_after_ack_coids = {}
    m._order_map_path = str(tmp_path / "order_map.json")
    m._ts_id_to_group = {}
    m._node_group = "test"
    cached = {}
    m._cache.order.side_effect = cached.get
    for name in ("_convert_order_to_ts_format", "_cancel_if_closed_before_accept",
                 "_note_cancel_requested", "_persist_order_map", "_process_order_event",
                 "_submit_order_group"):
        setattr(m, name, getattr(C, name).__get__(m))

    time = NS(now=100.0)
    monkeypatch.setattr(ex, "_mono", lambda: time.now)
    posts = asyncio.Queue()
    frames = asyncio.Queue()
    tasks = set()

    async def post(url, *, json, headers):
        assert headers["Authorization"] == "Bearer test_access_token"
        reply = asyncio.get_running_loop().create_future()
        posts.put_nowait((url.rsplit("/", 1)[-1], json, reply))
        return await reply

    monkeypatch.setattr(http_client._httpx, "post", AsyncMock(side_effect=post))
    for name in ("get_orders", "get_orders_by_id", "cancel_order"):
        monkeypatch.setattr(http_client, name, AsyncMock(return_value=[]))

    async def stream(account_id):
        assert account_id == "SIM1"
        while True:
            yield await frames.get()
            frames.task_done()

    m._stream_client.stream_orders = stream
    stream_task = asyncio.create_task(C._stream_order_fills(m))

    async def send(frame):
        time.now += 0.001
        frames.put_nowait(frame)
        await asyncio.wait_for(frames.join(), 2)

    async def start(*orders):
        cached.update((o.client_order_id, o) for o in orders)
        if len(orders) == 1:
            submit = C._submit_order(m, _build_submit_command(orders[0]))
        else:
            cmd = NS(order_list=NS(id=orders[0].order_list_id, orders=orders),
                     strategy_id=orders[0].strategy_id)
            submit = C._submit_order_list(m, cmd)
        task = asyncio.create_task(submit)
        tasks.add(task)
        path, payload, reply = await asyncio.wait_for(posts.get(), 2)

        def respond(body, *, headers=None, next_fill=None):
            reply.set_result(httpx.Response(200, json=body, headers=headers))
            if next_fill is not None:
                # The submit task resumes from HTTP first, then the stream task runs.
                time.now += 0.001
                frames.put_nowait(next_fill)

        async def ack(body, *, headers=None):
            respond(body, headers=headers)
            await task

        return NS(path=path, payload=payload, ack=ack, respond=respond, task=task)

    try:
        yield NS(client=m, start=start, send=send, cached=cached, time=time, drain=frames.join)
    finally:
        for task in {*tasks, stream_task}:
            task.cancel()
        await asyncio.gather(*tasks, stream_task, return_exceptions=True)
        await C._cancel_fast_fill_probes(m)
        await http_client.close()


def _queued_order_events(m):
    return [(c[0], c.kwargs["client_order_id"]) for c in m.mock_calls
            if c[0] in ("generate_order_accepted", "generate_order_filled")]


@pytest.mark.parametrize("order_id", ["", "123\nINJECT", "１２３", "1" * 33])
async def test_early_fill_drop_unsafe_id_is_not_logged(early_fill, order_id):
    m = early_fill.client
    ex._buffer_early_fill(m, order_id, {})
    assert _logs(m._log.warning) == [
        "[EARLY-FILL] Unattributed SSE FLL dropped (no active submit window)"
    ]
    assert m._early_fills == {}
    m.generate_order_filled.assert_not_called()


async def test_early_fill_drop_logs_numeric_id_and_rate_limits(early_fill):
    m = early_fill.client
    first = "12345678901234567890123456789012"
    ex._buffer_early_fill(m, first, {})
    early_fill.time.now += 59.999
    ex._buffer_early_fill(m, "222", {})
    assert _logs(m._log.warning) == [
        f"[EARLY-FILL] Unattributed SSE FLL dropped (no active submit window) ts_order_id={first}"
    ]
    early_fill.time.now += 0.001
    ex._buffer_early_fill(m, "333", {})
    assert _logs(m._log.warning)[-1] == (
        "[EARLY-FILL] Unattributed SSE FLL dropped (no active submit window) ts_order_id=333"
    )
    assert len(_logs(m._log.warning)) == 2
    assert m._early_fills == {}
    m.generate_order_filled.assert_not_called()


def _group(group_type):
    legs = [_stop_order("O-SL", OrderSide.SELL, 3300.0, linked=["O-TP"]),
            _limit_order("O-TP", OrderSide.SELL, 3500.0, linked=["O-SL"])]
    if group_type == "BRK":
        legs.insert(0, _market_order("O-E", OrderSide.BUY, linked=["O-SL", "O-TP"]))
    return legs


@pytest.mark.parametrize("kind", ["single", "OCO", "BRK"])
async def test_early_fill_after_all_accepts_and_deduped(early_fill, kind):
    m = early_fill.client
    orders = [make_market_order(instrument_id=IID)] if kind == "single" else _group(kind)
    pending = await early_fill.start(*orders)
    assert pending.path == ("orders" if kind == "single" else "ordergroups")
    if kind != "single":
        assert pending.payload["Type"] == kind
    fill = row("FLL")
    fill["Legs"][0].update(Symbol=orders[0].instrument_id.symbol.value,
                           BuyOrSell=orders[0].side.name.title())
    await early_fill.send(fill)
    assert _queued_order_events(m) == []
    assert TS_ID not in m._order_last_status

    ids = [TS_ID] + [f"child-{i}" for i in range(len(orders) - 1)]
    await pending.ack({"Orders": [{"OrderID": order_id} for order_id in ids]})
    assert _queued_order_events(m) == [
        ("generate_order_accepted", o.client_order_id) for o in orders
    ] + [("generate_order_filled", orders[0].client_order_id)]
    assert m._early_fills == {} and m._early_fill_submits == 0
    assert m._client._httpx.post.await_count == 1
    m.generate_order_rejected.assert_not_called()
    m._client.cancel_order.assert_not_awaited()

    # The cache still shows no fill. Even before it drains the events, probe and poll
    # recognize the delivered status, and a duplicate SSE frame does not re-emit.
    for probe in list(m._fast_fill_probes.values()):
        await probe
    m._client.get_orders_by_id.assert_not_awaited()
    m._client.get_orders.return_value = [fill]
    await C._check_order_statuses(m)
    await early_fill.send(fill)
    m.generate_order_filled.assert_called_once()
    assert "[fill-source=sse]" in " ".join(_logs(m._log.info))


@pytest.mark.parametrize("kind", ["single", "OCO", "BRK"])
async def test_low_quota_next_turn_fill(early_fill, monkeypatch, kind):
    m = early_fill.client
    m._fast_fill_probe_secs = 0
    m._persist_order_map = MagicMock(wraps=m._persist_order_map)
    orders = [make_market_order(instrument_id=IID)] if kind == "single" else _group(kind)
    fill_order = orders[-1] if kind == "OCO" else orders[0]
    opposite_side = OrderSide.SELL if fill_order.side == OrderSide.BUY else OrderSide.BUY
    co_owner = make_market_order(
        instrument_id=fill_order.instrument_id, side=opposite_side,
        client_order_id="O-OTHER", strategy_id="S-OTHER",
    )
    early_fill.cached[co_owner.client_order_id] = co_owner
    m._ts_order_id_to_client_order_id["other"] = co_owner.client_order_id
    m._client_order_id_to_ts_order_id[co_owner.client_order_id] = "other"
    ids = [str(1001 + i) for i in range(len(orders))]
    added_ids = {ts_id: o.client_order_id for ts_id, o in zip(ids, orders)}

    def assert_mapped_before_accept(**_):
        assert m._ts_order_id_to_client_order_id == {"other": co_owner.client_order_id, **added_ids}
        assert m._client_order_id_to_ts_order_id == {
            co_owner.client_order_id: "other", **{coid: ts_id for ts_id, coid in added_ids.items()},
        }
        m._persist_order_map.assert_called_once()

    m.generate_order_accepted.side_effect = assert_mapped_before_accept
    pending = await early_fill.start(*orders)
    sleeping = asyncio.Event()
    release = asyncio.Event()

    async def hold_sleep(delay):
        assert delay == pytest.approx(0.2)
        sleeping.set()
        await release.wait()

    monkeypatch.setattr(http_module, "asyncio", NS(sleep=hold_sleep))
    fill_id = ids[orders.index(fill_order)]
    fill = dict(row("FLL", price="21000.25" if kind == "single" else "3500.0"), OrderID=fill_id)
    fill["Legs"][0].update(Symbol=fill_order.instrument_id.symbol.value,
                           BuyOrSell=fill_order.side.name.title())
    pending.respond(
        {"Orders": [{"OrderID": ts_id} for ts_id in ids]}, next_fill=fill,
        headers={"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "2",
                 "X-RateLimit-Resource": "orders"},
    )
    await asyncio.wait_for(early_fill.drain(), 2)
    assert sleeping.is_set()
    release.set()
    await asyncio.wait_for(pending.task, 2)

    expected_events = [("generate_order_accepted", o.client_order_id) for o in orders]
    expected_events.append(("generate_order_filled", fill_order.client_order_id))
    await early_fill.send(fill)
    m.generate_order_filled.assert_called_once()
    booked = m.generate_order_filled.call_args.kwargs
    assert (booked["strategy_id"], booked["order_side"]) == (
        fill_order.strategy_id, fill_order.side,
    )
    assert _queued_order_events(m) == expected_events
    assert m._early_fills == {}
    m.generate_order_rejected.assert_not_called()
    m._client.cancel_order.assert_not_awaited()
    m._client._httpx.post.assert_awaited_once()


async def test_early_fill_processing_failure_keeps_probe_recovery(early_fill, monkeypatch):
    m = early_fill.client
    pending = await early_fill.start(make_market_order(instrument_id=IID))
    fill = row("FLL")
    await early_fill.send(fill)
    emit = MagicMock(side_effect=RuntimeError("test fill handler failure"))
    with monkeypatch.context() as patch:
        patch.setattr(ex, "_emit_fill_delta", emit)
        await pending.ack({"OrderID": TS_ID})
    emit.assert_called_once()
    m.generate_order_accepted.assert_called_once()
    m.generate_order_rejected.assert_not_called()
    assert TS_ID not in m._order_last_status

    m._client.get_orders_by_id.return_value = [fill]
    await asyncio.gather(*m._fast_fill_probes.values())
    m.generate_order_filled.assert_called_once()
    m._client.get_orders_by_id.assert_awaited_once_with("SIM1", [TS_ID])
    m._stream_client.request_reconnect.assert_not_called()


async def test_early_fills_across_overlapping_opposite_submits(early_fill):
    m = early_fill.client
    buy = make_market_order(instrument_id=IID, client_order_id="O-BUY", strategy_id="S-BUY")
    sell = make_market_order(instrument_id=IID, side=OrderSide.SELL, client_order_id="O-SELL",
                             strategy_id="S-SELL")
    a = await early_fill.start(buy)
    b = await early_fill.start(sell)
    await early_fill.send(dict(row("FLL"), OrderID="foreign"))
    sell_fill = dict(row("FLL", price="20999.75"), OrderID="sell-id")
    sell_fill["Legs"][0]["BuyOrSell"] = "Sell"
    await early_fill.send(sell_fill)
    await early_fill.send(dict(row("FLL", price="20999.25"), OrderID="buy-id"))
    await early_fill.send(dict(row("FLL", price="21000.25"), OrderID="buy-id"))
    await b.ack({"OrderID": "sell-id"})
    assert set(m._early_fills) == {"foreign", "buy-id"}
    await a.ack({"OrderID": "buy-id"})
    assert [(c.kwargs["client_order_id"], c.kwargs["order_side"], str(c.kwargs["last_px"]))
            for c in _fills(m)] == [
        (sell.client_order_id, OrderSide.SELL, "20999.75"),
        (buy.client_order_id, OrderSide.BUY, "21000.25"),
    ]
    assert m._early_fills == {} and m._early_fill_submits == 0


@pytest.mark.parametrize("cause", ["no-window", "older-window", "expired", "evicted", "reconnect"])
async def test_unattributable_early_fill_is_dropped(early_fill, cause):
    m = early_fill.client
    order = make_market_order(instrument_id=IID)
    if cause != "no-window":
        prior_order = (make_market_order(client_order_id="O-PRIOR")
                       if cause == "older-window" else order)
        prior = await early_fill.start(prior_order)
    await early_fill.send(row("FLL"))
    if cause == "older-window":
        pending = await early_fill.start(order)
        await pending.ack({"OrderID": TS_ID})
        await prior.ack({"OrderID": "prior-id"})
    else:
        if cause == "expired":
            early_fill.time.now += ex._EARLY_FILL_TTL_S
        elif cause == "evicted":
            for i in range(ex._EARLY_FILL_MAX):
                await early_fill.send(dict(row("FLL"), OrderID=f"foreign-{i}"))
            assert len(m._early_fills) == 256
            assert TS_ID not in m._early_fills
        elif cause == "reconnect":
            await early_fill.send({"_reconnected": True})
            m._check_order_statuses.assert_awaited_once()
            assert m._early_fills == {}

        pending = await early_fill.start(order) if cause == "no-window" else prior
        await pending.ack({"OrderID": TS_ID})
    m.generate_order_filled.assert_not_called()
    assert m._early_fills == {} and m._early_fill_submits == 0
    assert sum("[EARLY-FILL]" in msg for msg in _logs(m._log.warning)) == 1


@pytest.mark.parametrize("missing", ["cache", "quantity", "partial", "price", "infinity", "FPR"])
async def test_early_fill_requires_explicit_complete_evidence(early_fill, missing):
    m = early_fill.client
    order = _limit_order("O-CACHE", OrderSide.SELL, 3500.0, ContingencyType.NO_CONTINGENCY)
    pending = await early_fill.start(order)
    fill = row("FLL")
    if missing == "cache":
        early_fill.cached.clear()
    elif missing == "quantity":
        fill["Legs"][0].pop("ExecQuantity")
    elif missing == "partial":
        fill["Legs"][0]["ExecQuantity"] = "0.5"
    elif missing == "price":
        fill.pop("FilledPrice")
    elif missing == "FPR":
        fill["Status"] = "FPR"
    else:
        fill["FilledPrice"] = "1e1000"
    await early_fill.send(fill)
    await pending.ack({"OrderID": TS_ID})
    m.generate_order_accepted.assert_called_once()
    m.generate_order_filled.assert_not_called()
    assert TS_ID not in m._order_last_status
    if missing != "FPR":
        assert any("[EARLY-FILL]" in msg for msg in _logs(m._log.warning))

    early_fill.cached[order.client_order_id] = order
    m._client.get_orders.return_value = [row("FLL")]
    await C._check_order_statuses(m)
    m.generate_order_filled.assert_called_once()


@pytest.mark.xfail(strict=True, reason="early replay does not validate contradictory broker leg identity")
@pytest.mark.parametrize("conflict", ["symbol", "side"])
async def test_early_fill_rejects_conflicting_broker_leg(early_fill, conflict):
    m = early_fill.client
    order = make_market_order(instrument_id=IID)
    pending = await early_fill.start(order)
    fill = row("FLL")
    if conflict == "symbol":
        fill["Legs"][0]["Symbol"] = "MESZ26"
    else:
        fill["Legs"][0]["BuyOrSell"] = "Sell"
    await early_fill.send(fill)
    await pending.ack({"OrderID": TS_ID})
    m.generate_order_accepted.assert_called_once()
    m.generate_order_filled.assert_not_called()
    assert any("[EARLY-FILL]" in msg for msg in _logs(m._log.warning))


@pytest.mark.xfail(strict=True, reason="claimed early fill is silently discarded after queued cancel")
async def test_early_fill_discarded_after_queued_cancel_is_reported(early_fill):
    m = early_fill.client
    order = make_market_order(instrument_id=IID)
    pending = await early_fill.start(order)
    await early_fill.send(row("FLL"))
    C._remember_cancel_after_ack(m, order.client_order_id)
    await pending.ack({"OrderID": TS_ID})
    m._client.cancel_order.assert_awaited_once_with(TS_ID)
    m.generate_order_filled.assert_not_called()
    assert any("[EARLY-FILL]" in msg for msg in _logs(m._log.warning))


@pytest.mark.parametrize("outcome", ["rejection", "mixed-error", "ambiguous", "cancelled"])
async def test_early_fill_single_unsuccessful_ack_clears_window(early_fill, outcome):
    m = early_fill.client
    pending = await early_fill.start(make_market_order(instrument_id=IID))
    await early_fill.send(row("FLL"))
    error = {"Error": "FAILED", "Message": "no margin"}
    if outcome == "rejection":
        await pending.ack({"Errors": [error]})
        m.generate_order_rejected.assert_called_once()
    elif outcome == "mixed-error":
        await pending.ack({"Orders": [{"OrderID": TS_ID}], "Errors": [error]})
        m.generate_order_accepted.assert_called_once()  # legacy handling of a mixed body
    elif outcome == "ambiguous":
        await pending.ack({"Orders": []})
        assert m.generate_order_rejected.call_args.kwargs["reason"].startswith("SUBMIT-AMBIGUOUS:")
    else:
        pending.task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending.task
    m.generate_order_filled.assert_not_called()
    assert m._early_fills == {} and m._early_fill_submits == 0


@pytest.mark.parametrize("outcome", ["partial", "duplicate", "mapped"])
async def test_early_fill_requires_complete_distinct_new_group_ids(early_fill, outcome):
    m = early_fill.client
    pending = await early_fill.start(*_group("OCO"))
    await early_fill.send(row("FLL"))
    if outcome == "partial":
        await pending.ack({"Orders": [{"OrderID": TS_ID}],
                           "Errors": [{"Error": "FAILED", "Message": "second leg rejected"}]})
        m.generate_order_accepted.assert_not_called()
        assert m.generate_order_rejected.call_count == 2
        m._client.cancel_order.assert_awaited_once_with(TS_ID)
    else:
        second_id = TS_ID if outcome == "duplicate" else "already-mapped"
        if outcome == "mapped":
            m._ts_order_id_to_client_order_id[second_id] = COID
        await pending.ack({"Orders": [{"OrderID": TS_ID}, {"OrderID": second_id}]})
        assert m.generate_order_accepted.call_count == 2
        m._client.cancel_order.assert_not_awaited()
    m.generate_order_filled.assert_not_called()
    assert m._early_fills == {} and m._early_fill_submits == 0


@pytest.mark.parametrize("kind", ["single", "OCO"])
@pytest.mark.parametrize("cancel", ["pre-ack", "late-accept"])
async def test_early_fill_preserves_existing_cancels(early_fill, quota_clock, kind, cancel):
    m = early_fill.client
    orders = [make_market_order(instrument_id=IID)] if kind == "single" else _group(kind)
    pending = await early_fill.start(*orders)
    await early_fill.send(row("FLL"))
    cancel_times = []
    m._client.cancel_order.side_effect = lambda _: cancel_times.append(quota_clock.now)
    if cancel == "pre-ack":
        # A queued cancel on either OCO leg bypasses replay for the group.
        C._remember_cancel_after_ack(m, orders[-1].client_order_id)
    else:
        early_fill.cached[orders[-1].client_order_id] = NS(
            is_closed=True, status_string=lambda: "REJECTED")
    ids = [TS_ID] if kind == "single" else [TS_ID, "sibling"]
    await pending.ack({"Orders": [{"OrderID": order_id} for order_id in ids]}, headers={
        "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "2", "X-RateLimit-Resource": "orders",
    })
    if cancel == "pre-ack":
        assert m.generate_order_accepted.call_count == len(orders)
        m._client.cancel_order.assert_awaited_once_with(ids[-1])
    else:
        m.generate_order_accepted.assert_not_called()
        assert [c.args[0] for c in m._client.cancel_order.await_args_list] == ids
    assert cancel_times == [0.2] * m._client.cancel_order.await_count
    m.generate_order_filled.assert_not_called()
    assert m._early_fills == {} and m._early_fill_submits == 0
