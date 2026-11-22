"""4.198 (strategies LESSONS §316): the fill poll walks the order map both nodes share, so a
node sees the OTHER node's orders as "not found in cache". A non-fill status change of an
order tagged to the other node is DEBUG; a fill (FLL/FLP), an untagged order and an own-tagged
order keep the WARNING (and a fill keeps the §151/§233 uncached-fill hand-over)."""
from unittest.mock import AsyncMock, MagicMock

import pytest

from tradestation_nt_community.execution import TradeStationExecutionClient as C
from tradestation_nt_community.execution import _other_node_group

from tests.test_uncached_fill_callback import ALIVE, START, _client, _order


def _poll_client(group, entry_group, status):
    m = _client(group=group, entry_group=entry_group)
    m._client = MagicMock()
    m._client.get_orders = AsyncMock(return_value=[_order(START + 10, status)])
    return m


def _warned(m):
    return [str(c) for c in m._log.warning.call_args_list if "not found in cache" in str(c)]


def _debugged(m):
    return [str(c) for c in m._log.debug.call_args_list if "not found in cache" in str(c)]


@pytest.mark.asyncio
async def test_fill_poll_uncached_other_node_non_fill_is_debug():
    m = _poll_client("stable", "rolling", "OUT")
    await C._check_order_statuses(m)
    assert _warned(m) == []
    assert len(_debugged(m)) == 1 and "other node" in _debugged(m)[0]
    m._uncached_fill_callback.assert_not_called()


@pytest.mark.asyncio
async def test_fill_poll_uncached_other_node_fll_still_warns_and_hands_over():
    m = _poll_client("stable", "rolling", "FLL")
    await C._check_order_statuses(m)
    assert len(_warned(m)) == 1
    m._uncached_fill_callback.assert_called_once()


@pytest.mark.asyncio
async def test_fill_poll_uncached_untagged_warns():
    m = _poll_client("stable", None, "OUT")
    await C._check_order_statuses(m)
    assert len(_warned(m)) == 1 and _debugged(m) == []


@pytest.mark.asyncio
async def test_fill_poll_uncached_own_tag_warns():
    m = _poll_client("stable", "stable", "OPN")
    await C._check_order_statuses(m)
    assert len(_warned(m)) == 1 and _debugged(m) == []


def test_other_node_group_pure():
    m = MagicMock()
    m._node_group, m._ts_id_to_group = "stable", {"1": "rolling", "2": "stable"}
    assert _other_node_group(m, "1") == "rolling"
    assert _other_node_group(m, "2") is None
    assert _other_node_group(m, "3") is None
    m._node_group = None                       # node group unknown -> keep the WARNING
    assert _other_node_group(m, "1") is None
