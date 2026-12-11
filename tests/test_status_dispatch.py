"""Adapter acts only on statuses the TS spec calls terminal (2026-10-08 UCN finding)."""
from unittest.mock import AsyncMock, MagicMock

import pytest
from nautilus_trader.model.enums import OrderStatus, TimeInForce
from nautilus_trader.model.identifiers import (ClientOrderId, InstrumentId, StrategyId,
                                                Symbol, Venue)

from tradestation_nt_community.execution import TradeStationExecutionClient


def _client(tif=TimeInForce.GTC, closed=False, status=None):
    cached = MagicMock()
    cached.is_closed = closed
    cached.status = status or (OrderStatus.CANCELED if closed else OrderStatus.ACCEPTED)
    cached.time_in_force = tif
    cached.strategy_id = StrategyId("S-001")
    cached.instrument_id = InstrumentId(Symbol("MNQZ26"), Venue("TRADESTATION"))
    m = MagicMock()
    m._ts_order_id_to_client_order_id = {"TS-1": ClientOrderId("O-EXIT")}
    m._order_last_status = {}
    m._terminal_exec_reported = set()
    m._pending_modify_trigger_price = {}
    m._modify_inflight = {}
    m._pending_amend_meta = {}
    m._cancel_verify_pending = {}
    m._status_watch = {}
    m._verify_pending_cancels = AsyncMock()
    m._recheck_watched_statuses = MagicMock()
    m._cache = MagicMock()
    m._cache.order.return_value = cached
    m._clock = MagicMock()
    m._clock.timestamp_ns.return_value = 0
    m._log = MagicMock()
    return m


async def _sse(m, status):
    await TradeStationExecutionClient._process_order_event(m, {"OrderID": "TS-1", "Status": status})


async def _poll(m, status):
    m._client = MagicMock()
    m._client.get_orders = AsyncMock(return_value=[{"OrderID": "TS-1", "Status": status}])
    await TradeStationExecutionClient._check_order_statuses(m)


@pytest.mark.parametrize("deliver", [_sse, _poll])
class TestDispatch:
    async def test_ucn_is_held_and_watched(self, deliver):
        m = _client()
        await deliver(m, "UCN")
        m.generate_order_canceled.assert_not_called()
        m._register_cancel_verify.assert_not_called()
        m._watch_status.assert_called_once()
        assert m._watch_status.call_args.args[0] == "TS-1"

    async def test_lat_and_bro_are_not_rejections(self, deliver):
        for st in ("LAT", "BRO"):
            m = _client()
            await deliver(m, st)
            m.generate_order_rejected.assert_not_called()
            m._watch_status.assert_called_once()

    async def test_don_on_day_order_is_a_pause(self, deliver):
        m = _client(tif=TimeInForce.DAY)
        await deliver(m, "DON")
        m.generate_order_canceled.assert_not_called()
        m._watch_status.assert_not_called()

    async def test_out_cancels_unrequested(self, deliver):
        m = _client()
        await deliver(m, "OUT")
        m.generate_order_canceled.assert_called_once()
        m._register_cancel_verify.assert_called_once_with("TS-1", requested=False)
        m._watch_status.assert_not_called()

    @pytest.mark.parametrize("code", ["TSC", "SCN", "RJR", "UCH"])
    async def test_tsc_is_held_and_watched(self, deliver, code):
        # R24: Canceled-category codes that are also WATCH are held (assume live).
        m = _client()
        await deliver(m, code)
        m.generate_order_canceled.assert_not_called()
        m._register_cancel_verify.assert_not_called()
        m._watch_status.assert_called_once()

    @pytest.mark.parametrize("code", ["CAN", "EXP", "OUT"])
    async def test_plain_canceled_codes_still_cancel(self, deliver, code):
        m = _client()
        await deliver(m, code)
        m.generate_order_canceled.assert_called_once()
        m._register_cancel_verify.assert_called_once_with("TS-1", requested=False)

    @pytest.mark.parametrize("code", ["UCN", "UCH", "RJR"])
    async def test_pending_cancel_order_is_not_watched(self, deliver, code):
        # R25: our own cancel is in flight; the echo is expected.
        m = _client(status=OrderStatus.PENDING_CANCEL)
        await deliver(m, code)
        m._watch_status.assert_not_called()
        m.generate_order_canceled.assert_not_called()

    async def test_rej_rejects(self, deliver):
        m = _client()
        await deliver(m, "REJ")
        m.generate_order_rejected.assert_called_once()

    async def test_unknown_status_is_held_and_watched(self, deliver):
        m = _client()
        await deliver(m, "XYZ")
        m.generate_order_canceled.assert_not_called()
        m.generate_order_rejected.assert_not_called()
        m._watch_status.assert_called_once()
        assert "unknown TS status" in m._watch_status.call_args.kwargs["note"]

    async def test_flp_is_held_and_watched(self, deliver):
        # R6: FLP is in _st.FILLED but is not FLL; the adapter does not handle it.
        m = _client()
        await deliver(m, "FLP")
        m.generate_order_canceled.assert_not_called()
        m.generate_order_rejected.assert_not_called()
        m.generate_order_filled.assert_not_called()
        m._watch_status.assert_called_once()
        assert "Partial Fill UROut" in m._watch_status.call_args.kwargs["note"]

    async def test_ucn_on_already_closed_order_is_ignored(self, deliver):
        # Our own cancel: _cancel_order already emitted OrderCanceled, so NT has
        # the order closed when the UCN for it arrives.
        m = _client(closed=True)
        await deliver(m, "UCN")
        m._watch_status.assert_not_called()
        m.generate_order_canceled.assert_not_called()


@pytest.mark.parametrize("deliver", [_sse, _poll])
async def test_fill_on_cancelled_order_is_loud(deliver):
    m = _client(closed=True)  # NT: CANCELED
    await deliver(m, "FLL")
    m.generate_order_filled.assert_not_called()  # observe only
    msg = m._log.error.call_args.args[0]
    assert "[FILL-AFTER-CANCEL] TS order TS-1 (O-EXIT, MNQZ26) filled at the broker" in msg


# ── spec9 STEP1 R6: CAN/EXP/OUT executing more than NT booked on a closed order ───────

import re  # noqa: E402

from nautilus_trader.model.objects import Quantity  # noqa: E402

# The agent watchdog's regex (exit_order_watchdog._FILL_AFTER_RE), byte for byte.
_FILL_AFTER_RE = re.compile(r"\[FILL-AFTER-CANCEL\] TS order (\d+) \((\S+), (\S+)\)")


def _r6_client(nt_filled=1):
    m = _client(closed=True)
    m._ts_order_id_to_client_order_id = {"977000001": ClientOrderId("O-EXIT")}
    m._cache.order.return_value.filled_qty = Quantity.from_int(nt_filled)
    return m


async def _r6_sse(m, status, exec_qty):
    await TradeStationExecutionClient._process_order_event(
        m, {"OrderID": "977000001", "Status": status, "Legs": [{"ExecQuantity": exec_qty}]})


async def _r6_poll(m, status, exec_qty):
    m._client = MagicMock()
    m._client.get_orders = AsyncMock(return_value=[
        {"OrderID": "977000001", "Status": status, "Legs": [{"ExecQuantity": exec_qty}]}])
    await TradeStationExecutionClient._check_order_statuses(m)


def _fac_lines(m):
    return [c.args[0] for c in m._log.error.call_args_list
            if "[FILL-AFTER-CANCEL]" in c.args[0]]


@pytest.fixture
def _r6_on(monkeypatch):
    monkeypatch.delenv("TS_CAN_EXEC_RECOVERY", raising=False)


@pytest.mark.parametrize("deliver", [_r6_sse, _r6_poll])
class TestFillAfterLocalCancelR6:
    async def test_can_at_nt_filled_qty_is_silent(self, deliver, _r6_on):
        m = _r6_client(nt_filled=1)
        await deliver(m, "CAN", "1")
        assert _fac_lines(m) == []
        m.generate_order_filled.assert_not_called()

    @pytest.mark.parametrize("status", ["CAN", "EXP", "OUT"])
    async def test_cancel_above_nt_filled_qty_logs_one_line(self, deliver, _r6_on, status):
        m = _r6_client(nt_filled=1)
        await deliver(m, status, "2")
        lines = _fac_lines(m)
        assert len(lines) == 1
        mt = _FILL_AFTER_RE.search(lines[0])
        assert mt and mt.groups() == ("977000001", "O-EXIT", "MNQZ26")
        assert lines[0].startswith("[FILL-AFTER-CANCEL] TS order 977000001 (O-EXIT, MNQZ26) ")
        assert f"{status} with 2 executed" in lines[0]
        m.generate_order_filled.assert_not_called()          # observe only (4.218)

    async def test_watch_code_with_exec_is_silent(self, deliver, _r6_on):
        m = _r6_client(nt_filled=0)
        await deliver(m, "UCH", "2")
        assert _fac_lines(m) == []

    async def test_fll_line_unchanged(self, deliver, _r6_on):
        m = _r6_client(nt_filled=1)
        await deliver(m, "FLL", "2")
        assert _fac_lines(m) == [
            "[FILL-AFTER-CANCEL] TS order 977000001 (O-EXIT, MNQZ26) filled at the broker "
            "but NT closed it as CANCELED — position may be untracked (§149)"]

    async def test_switch_off_no_cancel_line(self, deliver, monkeypatch):
        monkeypatch.setenv("TS_CAN_EXEC_RECOVERY", "0")
        m = _r6_client(nt_filled=0)
        await deliver(m, "CAN", "2")
        assert _fac_lines(m) == []

    async def test_compare_failure_falls_back_and_never_raises(self, deliver, _r6_on):
        m = _r6_client()
        m._cache.order.return_value.filled_qty = MagicMock(
            as_decimal=MagicMock(side_effect=RuntimeError("boom")))
        await deliver(m, "CAN", "2")
        assert _fac_lines(m) == []
        assert any("[FILL-AFTER-CANCEL-FALLBACK]" in str(c)
                   for c in m._log.warning.call_args_list)


def test_r6_open_cached_order_is_not_a_fill_after_cancel(_r6_on):
    from tradestation_nt_community.execution import _log_fill_after_cancel
    log = MagicMock()
    order = MagicMock()
    order.status = OrderStatus.ACCEPTED
    _log_fill_after_cancel(log, "CAN", "1", "O-1", order,
                           {"Status": "CAN", "Legs": [{"ExecQuantity": "5"}]})
    log.error.assert_not_called()


@pytest.mark.parametrize("deliver", [_r6_sse, _r6_poll])
async def test_r6_sparse_terminal_frame_does_not_hide_richer_snapshot(deliver, _r6_on):
    client = _r6_client(nt_filled=0)
    await TradeStationExecutionClient._process_order_event(
        client, {"OrderID": "977000001", "Status": "CAN"},
    )
    assert _fac_lines(client) == []
    await deliver(client, "CAN", "1")
    await deliver(client, "CAN", "1")
    assert len(_fac_lines(client)) == 1
    client.generate_order_filled.assert_not_called()


@pytest.mark.parametrize("deliver", [_r6_sse, _r6_poll])
async def test_r6_cache_read_failure_does_not_interrupt_terminal_processing(deliver, _r6_on):
    client = _r6_client(nt_filled=0)
    cached = client._cache.order.return_value
    await deliver(client, "CAN", "0")
    client._cache.order.reset_mock()
    client._cache.order.side_effect = [RuntimeError("cache lookup failed"), cached]
    await deliver(client, "CAN", "1")
    assert _fac_lines(client) == []
    assert client._cache.order.call_count == 2  # observer plus existing terminal housekeeping
