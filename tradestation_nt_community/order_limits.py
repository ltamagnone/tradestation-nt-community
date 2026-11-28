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

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from functools import lru_cache

from tradestation_nt_community.http.client import OrderRejectedException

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
    """Per-order NEW-exposure cap. ``max_order_qty`` 0 = no global cap; ``by_root`` overrides."""

    max_order_qty: int = 0
    by_root: Mapping[str, int] = field(default_factory=dict)

    @property
    def active(self) -> bool:
        return self.max_order_qty > 0 or bool(self.by_root)

    def cap_for(self, symbol: str) -> int:
        """The cap for ``symbol``'s root; 0 = unlimited."""
        v = self.by_root.get(symbol_root(symbol))
        if v is not None:
            return int(v)
        return int(self.max_order_qty)


def parse_by_root(raw: str | None) -> dict[str, int]:
    """``"ES:1,NQ:1,MES:4"`` -> ``{"ES": 1, "NQ": 1, "MES": 4}``. Raises ValueError."""
    out: dict[str, int] = {}
    for part in (raw or "").split(","):
        part = part.strip()
        if not part:
            continue
        root, sep, val = part.partition(":")
        root = root.strip().upper()
        if not sep or not root:
            raise ValueError(f"bad TS_MAX_ORDER_QTY_BY_ROOT entry {part!r} (want ROOT:N)")
        n = int(val.strip())
        if n < 1:
            raise ValueError(f"TS_MAX_ORDER_QTY_BY_ROOT {root}={n} must be >= 1")
        out[root] = n
    return out


def parse_limits(
    raw: Mapping[str, str | None],
    margin_by_root: Mapping[str, float] | None = None,
) -> OrderQtyLimits:
    """Build the limits from the ``TS_MAX_ORDER_QTY*`` settings (``raw`` = env-like mapping).

    ``cap(root) = min(by_root.get(root, global), max(1, floor(MARGIN_USD / margin(root))))``;
    the margin term applies only to roots in ``margin_by_root`` (a root the registry does not
    know gets the plain cap). Raises ValueError on a malformed or out-of-range value (each
    by-root value must be 1..4*global when a global cap is set).
    """
    g_raw = (raw.get("TS_MAX_ORDER_QTY") or "").strip()
    glob = int(g_raw) if g_raw else 0
    if glob < 0:
        raise ValueError(f"TS_MAX_ORDER_QTY={glob} must be >= 0")
    by_root = parse_by_root(raw.get("TS_MAX_ORDER_QTY_BY_ROOT"))
    if glob > 0:
        for root, n in by_root.items():
            if n > 4 * glob:
                raise ValueError(
                    f"TS_MAX_ORDER_QTY_BY_ROOT {root}={n} exceeds 4 x TS_MAX_ORDER_QTY ({glob})")
    m_raw = (raw.get("TS_MAX_ORDER_MARGIN_USD") or "").strip()
    margin_usd = float(m_raw) if m_raw else 0.0
    if margin_usd < 0 or not math.isfinite(margin_usd):
        raise ValueError(f"TS_MAX_ORDER_MARGIN_USD={m_raw} must be a positive number")
    if margin_usd > 0 and margin_by_root:
        for root, margin in margin_by_root.items():
            if not margin or margin <= 0:
                continue
            mcap = max(1, int(math.floor(margin_usd / float(margin))))
            base = by_root.get(root.upper(), glob)
            by_root[root.upper()] = min(base, mcap) if base > 0 else mcap
    return OrderQtyLimits(max_order_qty=glob, by_root=dict(by_root))


def opening_qty(is_buy: bool, qty: float, own_signed_pos: float) -> float:
    """The part of an order that opens or increases exposure: ``qty`` minus the part that
    reduces the own opposite position (floor 0). Long 8 + SELL 16 -> 8."""
    q = abs(float(qty))
    pos = float(own_signed_pos)
    reduces = min(q, -pos) if is_buy and pos < 0 else (min(q, pos) if (not is_buy and pos > 0) else 0.0)
    return max(0.0, q - reduces)


class OrderQtyCapRejected(OrderRejectedException):
    """An entry above the cap, refused locally before anything was sent.

    The class name contains ``Rejected`` on purpose: the strategies' contract roller treats
    such an error as a definitive reject (nothing reached the broker).
    """

    def __init__(self, detail: str) -> None:
        super().__init__(f"{ORDER_QTY_CAP_REASON_PREFIX}{detail}")

    def __str__(self) -> str:  # the reject reason must START with the prefix
        return self.ts_message
