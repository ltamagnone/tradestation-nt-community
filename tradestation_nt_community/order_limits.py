"""
Hard maximum order quantity (strategies OPEN_POINTS 4.110).

One cap per root limits how much NEW exposure a single order opens. Entries and
increases above it are refused locally (the exec client emits OrderRejected, the HTTP
client raises ``OrderQtyCapRejected``). Exits and closes are never capped here: a close
is bounded by the broker position it closes (TradeStation ignores reduce_only, so an
oversize close flips the position), never chunked.

Pure module: no I/O, no logging, no NautilusTrader imports.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from functools import lru_cache

from tradestation_nt_community.http.client import OrderRejectedException

REVERSAL_FACTOR = 2   # a reversal flip sends 2 x n in one order

# Capability marker (the strategies 2.33 live gate checks for this name).
MAX_ORDER_QTY_CAP = 1

# Byte-stable: reject reasons of a refused order start with it. It must never look like a
# SUBMIT-AMBIGUOUS reject (that one may be live at the broker; this one never left).
ORDER_QTY_CAP_REASON_PREFIX = "ORDER-QTY-CAP: "

_ROOT_RE = re.compile(r"^@?(.+?)[FGHJKMNQUVXZ]\d{2}$")


@lru_cache(maxsize=1024)
def symbol_root(symbol: str) -> str:
    """``ESZ26`` -> ``ES``, ``@MESH27`` -> ``MES``; a symbol that does not parse maps to itself."""
    s = str(symbol).strip().upper()
    m = _ROOT_RE.match(s)
    return m.group(1) if m else s


@dataclass(frozen=True)
class OrderQtyLimits:
    """Per-order quantity limits.

    ``by_strategy``: {strategy id: contracts the runner sized that strategy with} - the cap of
    an entry/increase by that strategy. ``backstop``: the cap of an order with no mapped
    strategy (a strategy missing from the map, an HTTP call with no strategy) = the largest
    per-strategy cap, derived at build time. ``max_order_qty``: OPTIONAL extra hard ceiling
    (0 = none); a set ceiling can only lower a cap. 0 anywhere = unlimited.
    """

    max_order_qty: int = 0
    by_strategy: Mapping[str, int] = field(default_factory=dict)
    backstop: int = 0

    @classmethod
    def build(cls, by_strategy: Mapping[str, int] | None = None, ceiling: int = 0,
              backstop: int | None = None) -> "OrderQtyLimits":
        m = {str(k): int(v) for k, v in (by_strategy or {}).items() if int(v) > 0}
        if backstop is None:
            backstop = max(m.values()) if m else 0
        return cls(max_order_qty=int(ceiling or 0), by_strategy=m, backstop=int(backstop))

    @property
    def active(self) -> bool:
        return self.max_order_qty > 0 or self.backstop > 0 or bool(self.by_strategy)

    def sized_for(self, strategy_id=None) -> int:
        """The contracts the strategy was sized with (None / unmapped: the backstop = the
        largest n); 0 = unlimited."""
        v = self.by_strategy.get(str(strategy_id)) if strategy_id is not None else None
        return int(self.backstop if v is None else v)

    def cap_for(self, strategy_id=None) -> int:
        """The largest quantity ONE non-reduce_only order may carry: ``REVERSAL_FACTOR`` x the
        sized n (a reversal flip is 2n by design and is never refused), lowered by the optional
        ceiling. 0 = unlimited. Gross sizing bugs (30 on n=3) are what this catches."""
        n = self.sized_for(strategy_id)
        v = REVERSAL_FACTOR * n if n > 0 else 0
        c = self.max_order_qty
        if c > 0:
            return min(v, c) if v > 0 else c
        return v


def parse_ceiling(raw: Mapping[str, str | None]) -> int:
    """The optional ``TS_MAX_ORDER_QTY`` hard ceiling (unset/0 = none). Raises ValueError."""
    g_raw = (raw.get("TS_MAX_ORDER_QTY") or "").strip()
    glob = int(g_raw) if g_raw else 0
    if glob < 0:
        raise ValueError(f"TS_MAX_ORDER_QTY={glob} must be >= 0")
    return glob


class OrderQtyCapRejected(OrderRejectedException):
    """An entry above the cap, refused locally before anything was sent.

    The class name contains ``Rejected`` on purpose: the strategies' contract roller treats
    such an error as a definitive reject (nothing reached the broker).
    """

    def __init__(self, detail: str) -> None:
        super().__init__(f"{ORDER_QTY_CAP_REASON_PREFIX}{detail}")

    def __str__(self) -> str:  # the reject reason must START with the prefix
        return self.ts_message
