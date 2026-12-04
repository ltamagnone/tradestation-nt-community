"""4.285: exercise the installed engine's unanswered-cancel retry limit offline."""
from functools import partial

import pytest
from nautilus_trader.model.enums import OrderStatus

from tests.test_inflight_and_partials import C, _engine, _query, _stub


@pytest.mark.xfail(strict=True, reason="4.218: installed engine fabricates cancellation after retry limit")
def test_cancel_ack_and_unanswered_queries_remain_pending_at_engine_retry_limit():
    loop, engine, cache, order = _engine("pending_cancel")
    try:
        client = _stub(cache, fail=True)
        client._note_cancel_requested = partial(C._note_cancel_requested, client)
        client._register_cancel_verify = partial(C._register_cancel_verify, client)
        loop.run_until_complete(C._cancel_order(client, order))
        client.generate_order_canceled.assert_not_called()
        for _ in range(20):
            assert _query(loop, client) is None
        engine.inflight_check_max_retries = 20
        engine._recon_check_retries[order.client_order_id] = 20
        engine._inflight_check_threshold_ns = 0
        loop.run_until_complete(engine._check_inflight_orders())
        assert order.status == OrderStatus.PENDING_CANCEL
    finally:
        loop.close()
