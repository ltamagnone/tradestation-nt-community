"""
TradeStation async HTTP API client.

Uses ``httpx.AsyncClient`` for all API calls so callers can ``await`` them
directly without ``asyncio.to_thread`` wrappers.
"""

import asyncio
import logging
import math
import os
import time
import uuid
from collections.abc import Callable
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import Any
from urllib.parse import urlparse

import httpcore
import httpx

_log = logging.getLogger(__name__)


def _header_float(resp: Any, name: str) -> float | None:
    """A numeric response header, or None when it is missing or not a number (4.109)."""
    try:
        raw = resp.headers.get(name)
        return None if raw is None else float(raw)
    except Exception:
        return None


def reported_order_ids(body: Any) -> list[str]:
    """IDs named in the response, irrespective of errors or acceptance."""
    if not isinstance(body, dict):
        return []
    rows = [body]
    for field in ("Orders", "Errors"):
        entries = body.get(field)
        if isinstance(entries, list):
            rows.extend(entries)
    return list(dict.fromkeys(row["OrderID"] for row in rows
                              if isinstance(row, dict)
                              and isinstance(row.get("OrderID"), str) and row["OrderID"]))


class DuplicateOrderConfirmIdException(Exception):
    """
    Raised when TradeStation reports an OrderConfirmID it has already seen.

    This adapter never re-sends a confirm id (no 5xx retry), and broker orders do not echo
    it, so the original cannot be looked up: the original order MAY be live at the broker.
    Treat it as ambiguous - check /orders (strategies LESSONS §207).

    Attributes
    ----------
    confirm_id : str
        The OrderConfirmID(s) that were re-submitted.
    message : str
        The body-level error message returned by TradeStation.
    """

    def __init__(self, message: str, confirm_id: str, *, order_ids: list[str] | None = None) -> None:
        super().__init__(
            f"Duplicate OrderConfirmId '{confirm_id}' reported by TradeStation - the original "
            f"order may be live (it cannot be looked up). TS message: {message}"
        )
        self.confirm_id = confirm_id
        self.message = message
        self.reported_order_ids = order_ids or []


class OrderRejectedException(Exception):
    """
    Raised when TradeStation returns HTTP 200 but the response body contains
    a FAILED error that is NOT a duplicate-confirm report.

    This covers real rejections: invalid symbol, insufficient margin,
    quantity limits, session restrictions, etc.

    Attributes
    ----------
    ts_message : str
        The rejection message returned by TradeStation.
    """

    def __init__(self, ts_message: str, *, order_ids: list[str] | None = None,
                 duplicate_confirm: bool = False) -> None:
        super().__init__(f"TradeStation order rejected: {ts_message}")
        self.ts_message = ts_message
        self.reported_order_ids = order_ids or []
        self.duplicate_confirm = duplicate_confirm


class OrderGroupPartialException(OrderRejectedException):
    """
    Raised when a group POST answers HTTP 200 but only some legs landed.

    TradeStation's response legs carry only OrderID / Message / Error, so the request leg
    each landed OrderID belongs to cannot be known: every id in ``landed_order_ids`` must
    be cancelled and the whole group treated as rejected (strategies LESSONS §207).
    """

    def __init__(
        self, ts_message: str, landed_order_ids: list[str], body: dict | None = None, *,
        duplicate_confirm: bool = False,
    ) -> None:
        super().__init__(ts_message, duplicate_confirm=duplicate_confirm)
        self.landed_order_ids = landed_order_ids
        self.body = body  # the raw HTTP-200 response, so the first real case can be classified


class OrderResponseAmbiguousException(Exception):
    """
    Raised when an order POST was answered HTTP 200/201 with an unreadable body, a
    top-level single-order error (4.277), or a group answer with no acknowledged leg
    and no error (strategies OPEN_POINTS 4.109).

    The HTTP status alone leaves the order outcome unknown. The execution client
    treats it like a lost answer: the NT reject reason starts with ``SUBMIT-AMBIGUOUS: ``
    and the runner resolves it at the broker (strategies LESSONS §235/§239).
    """

    def __init__(self, message: str, *, order_ids: list[str] | None = None) -> None:
        super().__init__(message)
        self.reported_order_ids = order_ids or []


class OrderExpiredBeforeSendException(Exception):
    """
    Raised when an order carrying a ``send_deadline`` (an operator approval with a PIN
    expiry, strategies OPEN_POINTS 4.437) would be sent, or re-sent after a 401 refresh or a
    429 ``Retry-After`` wait, at or after that deadline.

    Not ambiguous: the request was never sent, or every earlier attempt was answered 401/429,
    which TradeStation answers before it processes an order. No order was placed.
    """

    def __init__(self, deadline: datetime) -> None:
        super().__init__(
            f"order not sent: its approval deadline {deadline:%Y-%m-%d %H:%M:%S}Z passed "
            "before the request could be sent (no order was placed)")
        self.deadline = deadline


class ReplaceBodyErrorException(Exception):
    """
    Raised when a replace (``PUT /orders/{id}``) is answered HTTP 200 with an ``Error`` in
    the body (strategies OPEN_POINTS 4.143). The broker most likely kept the old price; the
    execution client hands the amend to the §241 recovery, which reads the broker and emits
    ``OrderUpdated`` (new price at the broker) or ``OrderModifyRejected`` (old price).

    Attributes
    ----------
    failures : list[str]
        The error messages found in the body.
    body : Any
        The raw HTTP-200 response body.
    """

    def __init__(self, order_id: str, failures: list[str], body: Any = None) -> None:
        super().__init__(f"Replace of {order_id} answered HTTP 200 with an error: {failures}")
        self.failures = failures
        self.body = body


class SymbolNotFoundException(Exception):
    """
    Raised when TradeStation answers HTTP 200 for a symbol lookup but the body
    has an empty ``Symbols`` list and an ``Errors`` entry — i.e. the broker does
    not list that symbol (e.g. ``{"Error": "NotFound", "Message": "invalid symbol"}``).

    Same "HTTP 200 != success" family as :class:`OrderRejectedException`.

    Attributes
    ----------
    symbol : str
        The symbol TradeStation reported (falls back to the requested symbol).
    ts_error : str
        TradeStation's ``Error`` code (e.g. ``"NotFound"``); may be empty.
    ts_message : str
        TradeStation's ``Message`` (e.g. ``"invalid symbol"``).
    """

    def __init__(self, symbol: str, ts_error: str, ts_message: str) -> None:
        detail = ": ".join(p for p in (ts_error, ts_message) if p) or "unknown error"
        super().__init__(f"TradeStation symbol not found: {symbol} ({detail})")
        self.symbol = symbol
        self.ts_error = ts_error
        self.ts_message = ts_message


class GetBarsFailedException(Exception):
    """
    Raised by :meth:`TradeStationHttpClient.get_bars` on a non-200 answer.

    Carries ``status_code`` so the warm-up history retry can tell a transient 5xx from a
    permanent 4xx (strategies LESSONS §210 addendum, 2026-10-19). The message text is the
    one the plain ``Exception`` had (``TradeStation get bars failed: HTTP <code>``): log
    greps and callers that test ``"HTTP 5" in str(e)`` still match.

    Attributes
    ----------
    status_code : int
        The HTTP status code TradeStation answered.
    """

    def __init__(self, status_code: int) -> None:
        super().__init__(f"TradeStation get bars failed: HTTP {status_code}")
        self.status_code = status_code


class BrokerReadError(Exception):
    """
    Raised when a TradeStation READ failed, after the bounded retry (strategies LESSONS §217).

    "HTTP 200 != data": TradeStation answers an outage with HTTP 200 and an account-level
    ``Errors`` entry (e.g. ``{"Errors":[{"AccountID":...,"Error":"ServiceUnavailable"}]}``)
    and no ``Orders`` / ``Positions`` container. Returning ``[]`` for that made the book look
    flat (2026-10-19 incident). A read now raises instead, so every caller takes its existing
    "could not read -> do nothing" branch. Also raised for HTTP 5xx and an unparseable body.

    Attributes
    ----------
    endpoint : str
        The read that failed, e.g. ``"GET /orders"``.
    errors : list
        TradeStation's ``Errors`` entries (or one synthetic entry for an HTTP / JSON failure).
    """

    def __init__(self, endpoint: str, errors: list | None = None, detail: str = "") -> None:
        self.endpoint = endpoint
        self.errors = list(errors or [])
        summaries = (
            ": ".join(str(e.get(k)) for k in ("Error", "Message") if e.get(k))
            if isinstance(e, dict) else str(e)
            for e in self.errors[:3]
        )
        shown = detail or "; ".join(filter(None, summaries))
        message = f"TradeStation read failed: {endpoint}"
        super().__init__(f"{message}: {shown}" if shown else message)


from tradestation_nt_community.common.enums import TradeStationBarUnit

_ALLOWED_HOSTS = frozenset({
    "api.tradestation.com",
    "sim-api.tradestation.com",
})
_SUBMIT_FAMILIES = frozenset({"/orderexecution/orders", "/orderexecution/ordergroups"})


class TradeStationHttpClient:
    """
    Async HTTP client for TradeStation REST APIs.

    All public methods are coroutines — call them with ``await``.

    Parameters
    ----------
    client_id : str, optional
        TradeStation API client ID (falls back to ``TRADESTATION_CLIENT_ID`` env var).
    client_secret : str, optional
        TradeStation API client secret (falls back to ``TRADESTATION_CLIENT_SECRET``).
    refresh_token : str, optional
        OAuth refresh token (falls back to ``TRADESTATION_REFRESH_TOKEN``).
    use_sandbox : bool, default False
        If ``True``, use the TradeStation sandbox/simulation API.
    base_url : str, optional
        Override the default API base URL. Must be HTTPS to a known
        TradeStation domain unless ``allow_custom_base_url`` is set.
    allow_custom_base_url : bool, default False
        If ``True``, skip hostname validation on ``base_url``. Use for
        local proxies or mock servers only.

    """

    def __init__(
        self,
        client_id: str | None = None,
        client_secret: str | None = None,
        refresh_token: str | None = None,
        use_sandbox: bool = False,
        base_url: str | None = None,
        allow_custom_base_url: bool = False,
        max_retries: int = 3,
        retry_delay_initial_ms: int = 1000,
        retry_delay_max_ms: int = 60_000,
    ) -> None:
        self.client_id = client_id or os.getenv("TRADESTATION_CLIENT_ID")
        self._client_secret = client_secret or os.getenv("TRADESTATION_CLIENT_SECRET")
        self._refresh_token = refresh_token or os.getenv("TRADESTATION_REFRESH_TOKEN")

        if not all([self.client_id, self._client_secret, self._refresh_token]):
            raise ValueError(
                "TradeStation credentials required. "
                "Provide via parameters or set environment variables: "
                "TRADESTATION_CLIENT_ID, TRADESTATION_CLIENT_SECRET, TRADESTATION_REFRESH_TOKEN",
            )

        self.auth_url = "https://signin.tradestation.com/oauth/token"
        if base_url:
            if not allow_custom_base_url:
                parsed = urlparse(base_url)
                if parsed.scheme != "https" or parsed.hostname not in _ALLOWED_HOSTS:
                    raise ValueError(
                        f"base_url must be HTTPS to a TradeStation domain "
                        f"({', '.join(sorted(_ALLOWED_HOSTS))}). "
                        f"Got: {base_url}  "
                        f"Set allow_custom_base_url=True to override.",
                    )
            self.base_url = base_url
        elif use_sandbox:
            self.base_url = "https://sim-api.tradestation.com/v3"
        else:
            self.base_url = "https://api.tradestation.com/v3"

        self._access_token: str | None = None
        self.token_expiry: datetime | None = None
        self._on_token_rotated: Callable[[str], None] | None = None
        self._auth_lock = asyncio.Lock()
        # §4.107/4.108: monotonic stamps of the last refresh outcome (None = never).
        self._last_refresh_ok_mono: float | None = None
        self._last_refresh_fail_mono: float | None = None
        self._last_refresh_fail_exc: Exception | None = None

        # 4.110: hard per-order quantity cap (None = off). Installed once per process.
        self._order_qty_limits = None

        self._max_retries: int = max(1, max_retries)
        self._retry_delay_initial_s: float = retry_delay_initial_ms / 1000.0
        self._retry_delay_max_s: float = retry_delay_max_ms / 1000.0
        # 4.96: last X-RateLimit-* (remaining, limit, reset, monotonic) - see last_rate_limit
        self._last_rate_limit: tuple | None = None
        self._last_submit_quota_warning: dict[str, float] = {}

        # Persistent async HTTP client — reuses TCP connections across requests.
        # Closed in close(); callers should not share instances across event loops.
        # pool_keepalive=1200 keeps connections warm for 20 min (matches token
        # refresh cycle), so orders never pay a TCP+TLS cold-start penalty.
        self._httpx = httpx.AsyncClient(
            timeout=30.0,
            limits=httpx.Limits(keepalive_expiry=1200),
        )

    @property
    def access_token(self) -> str | None:
        """Current OAuth access token (read-only)."""
        return self._access_token

    @property
    def is_closed(self) -> bool:
        """True once :meth:`close` closed the underlying httpx client (read-only)."""
        return self._httpx.is_closed

    def set_token_rotation_callback(self, callback: Callable[[str], None]) -> None:
        """Register a callback invoked whenever the OAuth refresh token rotates.

        The callback receives the new refresh token as its only argument. Use
        this to persist the rotated token to disk so process restarts succeed
        without manual credential renewal.
        """
        self._on_token_rotated = callback

    # A forced refresh (after a 401) is skipped when a refresh succeeded this recently.
    _FORCE_REFRESH_MIN_INTERVAL_S = 30.0
    # A failed refresh is shared with every other caller that needs one for this long.
    _REFRESH_FAILURE_SHARE_S = 5.0

    def _recent_refresh_failure(self) -> Exception | None:
        """The failure of a refresh < ``_REFRESH_FAILURE_SHARE_S`` ago, else None."""
        if (
            self._last_refresh_fail_mono is not None
            and self._last_refresh_fail_exc is not None
            and time.monotonic() - self._last_refresh_fail_mono < self._REFRESH_FAILURE_SHARE_S
        ):
            return self._last_refresh_fail_exc
        return None

    async def _refresh_recording(self) -> None:
        """Refresh; stamp the outcome (monotonic) for the 30 s / 5 s sharing windows."""
        try:
            await self._refresh_access_token()
        except Exception as err:
            self._last_refresh_fail_mono = time.monotonic()
            self._last_refresh_fail_exc = err
            raise
        self._last_refresh_ok_mono = time.monotonic()
        self._last_refresh_fail_mono = None
        self._last_refresh_fail_exc = None

    # 4.87: a read (GET, the 30 s status poll, the 10-min keepalive) refreshes once 7 min or
    # less are left; an order write only at 5 min. The poll therefore always refreshes in the
    # 2-min band before any order could, and an order POST never pays the refresh (unless
    # every read failed for 2 min).
    _REFRESH_MARGIN_READ = timedelta(minutes=7)
    _REFRESH_MARGIN_WRITE = timedelta(minutes=5)

    # 4.437: an attempt under a send_deadline is not started with less time left than this,
    # and neither is a request write (headers or body).
    _SEND_DEADLINE_FLOOR_S = 1.0
    # Round 3: each request write is capped at the time left minus this margin. The write
    # timeout is relative and starts when the write starts, not when the hook samples the
    # clock, so the margin absorbs a stall of the process between the two (descheduling, GC).
    # A stall longer than this margin between the hook and the write could still let bytes
    # leave after the deadline: no user-space code can rule that out.
    _SEND_WRITE_MARGIN_S = 0.5

    def _deadline_timeout(self, left_s: float) -> httpx.Timeout:
        """The client's timeouts with pool, connect and write capped at ``left_s``.

        Those three phases end before or while the request bytes go out, so a request
        started before the deadline cannot transmit after it. Read stays as configured: it
        only runs after the order was sent, and a shorter one would only turn a known answer
        into an unknown outcome."""
        base = self._httpx.timeout

        def cap(value: float | None) -> float:
            return left_s if value is None else min(value, left_s)

        return httpx.Timeout(connect=cap(base.connect), read=base.read,
                             write=cap(base.write), pool=cap(base.pool))

    async def _ensure_authenticated(self, margin: timedelta | None = None) -> None:
        if margin is None:
            margin = self._REFRESH_MARGIN_READ
        async with self._auth_lock:
            now = datetime.now(tz=timezone.utc)
            if not self._access_token or not self.token_expiry:
                may_keep = False
            elif now >= self.token_expiry - margin:
                may_keep = now < self.token_expiry
            else:
                return
            shared = self._recent_refresh_failure()
            if shared is not None:
                if may_keep:
                    return
                raise shared
            try:
                await self._refresh_recording()
            except Exception as err:
                if not may_keep:
                    raise
                _log.warning(
                    f"[AUTH] refresh failed, keeping the current token "
                    f"(expires {self.token_expiry:%Y-%m-%d %H:%M:%S}Z): {err}"
                )

    async def force_refresh(self) -> None:
        """Refresh the token now because a request was answered 401 (§4.107).

        Skipped when a refresh succeeded < 30 s ago (N callers hitting 401 together cause
        ONE refresh). A failure raises: the token was just rejected, nothing to keep.
        """
        async with self._auth_lock:
            ok = self._last_refresh_ok_mono
            if ok is not None and time.monotonic() - ok < self._FORCE_REFRESH_MIN_INTERVAL_S:
                return
            shared = self._recent_refresh_failure()
            if shared is not None:
                raise shared
            _log.info("[AUTH-401] forced token refresh")
            try:
                await self._refresh_recording()
            except Exception as err:
                _log.warning(f"[AUTH-401] forced token refresh failed: {err}")
                raise
            _log.info("[AUTH-401] forced token refresh ok")

    async def _refresh_access_token(self) -> None:
        data = {
            "grant_type": "refresh_token",
            "client_id": self.client_id,
            "client_secret": self._client_secret,
            "refresh_token": self._refresh_token,
        }
        response = None
        for attempt in range(3):
            if attempt > 0:
                await asyncio.sleep(3.0)
                _log.info(f"Retrying token refresh (attempt {attempt + 1}/3)")
            response = await self._httpx.post(self.auth_url, data=data)
            if response.status_code == 200:
                token_data = response.json()
                self._access_token = token_data["access_token"]
                expires_in = token_data.get("expires_in", 1200)
                self.token_expiry = datetime.now(tz=timezone.utc) + timedelta(seconds=expires_in)
                if "refresh_token" in token_data:
                    self._refresh_token = token_data["refresh_token"]
                    _log.debug("OAuth refresh token rotated — updated in memory")
                    if self._on_token_rotated:
                        try:
                            self._on_token_rotated(self._refresh_token)
                        except Exception as cb_err:
                            _log.warning(f"Token rotation callback failed: {cb_err}")
                return
            if response.status_code < 500:
                break  # 4xx: credential problem — retrying won't help
            _log.warning(f"Auth server error (HTTP {response.status_code}) — retrying")
        _log.debug(f"Auth failed (HTTP {response.status_code}): {response.text[:500]}")
        raise Exception(f"TradeStation authentication failed: HTTP {response.status_code}")

    async def _get_headers(self, margin: timedelta | None = None) -> dict[str, str]:
        await self._ensure_authenticated(margin)
        return {
            "Authorization": f"Bearer {self._access_token}",
            "Content-Type": "application/json",
        }

    async def _request(self, method: str, url: str, **kwargs) -> httpx.Response:
        """Send an authenticated request, retrying on HTTP 429; one resend after a 401.

        Reads Retry-After on 429 and sleeps accordingly. Also proactively
        sleeps when X-RateLimit-Remaining drops below 5 to avoid hitting
        the wall. Retries up to self._max_retries times total.

        ``send_deadline`` (aware datetime, optional; 4.437): no attempt is sent at or after
        it, and a 429 wait that would end after it is not taken. An attempt needs at least
        ``_SEND_DEADLINE_FLOOR_S`` left, and its pool, connect and write timeouts are capped
        at the time left (``_deadline_timeout``). The last check runs inside httpcore
        (``trace`` extension) right before the request headers are written: less than the
        floor left after connecting sends nothing; otherwise the header write and then the
        body write each need the floor left at their start and are capped at the time left
        minus ``_SEND_WRITE_MARGIN_S``, so a slow connect, a reconnect, a slow write or a
        process stall shorter than that margin cannot carry the request past it. Each raises
        :class:`OrderExpiredBeforeSendException`, as does a connect or pool timeout the
        deadline cut short; a body write refused or cut short stays an ambiguous
        ``httpx.WriteTimeout`` (the headers left). The read timeout is not capped: it runs
        after the order went out. Without a deadline, nothing changes.
        """
        send_deadline: datetime | None = kwargs.pop("send_deadline", None)
        if send_deadline is not None:
            async def _before_send(event: str, info: dict) -> None:
                # httpcore calls this after the pool wait, connect, TLS and any reconnect,
                # right before the request headers are written, and again right before the
                # body. httpcore reads the write timeout after this hook, per write, so each
                # write is capped at the time left NOW minus the margin: the timeouts set
                # before the request were sampled before connection setup, and a timeout of
                # exactly the time left would restart its count if the process stalled
                # between this hook and the write.
                headers = event.endswith(".send_request_headers.started")
                if not headers and not event.endswith(".send_request_body.started"):
                    return
                left = (send_deadline - datetime.now(tz=timezone.utc)).total_seconds()
                if left < self._SEND_DEADLINE_FLOOR_S:
                    if headers:
                        _log.warning(f"[SEND-DEADLINE] {method} {url} not sent: "
                                     f"{max(left, 0.0):.1f}s left before approval deadline "
                                     f"{send_deadline:%H:%M:%S}Z after connecting")
                        raise OrderExpiredBeforeSendException(send_deadline)
                    # The headers already left: never the unambiguous "not sent".
                    _log.warning(f"[SEND-DEADLINE] {method} {url}: body not written, "
                                 f"{max(left, 0.0):.1f}s left before approval deadline "
                                 f"{send_deadline:%H:%M:%S}Z")
                    raise httpcore.WriteTimeout("approval deadline too close for the request body")
                budget = left - self._SEND_WRITE_MARGIN_S
                timeouts = info["request"].extensions.setdefault("timeout", {})
                write = timeouts.get("write")
                timeouts["write"] = budget if write is None else min(write, budget)

            kwargs["extensions"] = {**kwargs.get("extensions", {}), "trace": _before_send}
        method = method.upper()
        httpx_fn = getattr(self._httpx, method.lower())
        margin = (self._REFRESH_MARGIN_READ if method == "GET"
                  else self._REFRESH_MARGIN_WRITE)
        resp: httpx.Response | None = None
        attempt = 0
        auth_retried = False
        while attempt < self._max_retries:
            kwargs["headers"] = await self._get_headers(margin)
            if send_deadline is not None:
                # After any refresh: the request goes out now or not at all.
                left = (send_deadline - datetime.now(tz=timezone.utc)).total_seconds()
                if left < self._SEND_DEADLINE_FLOOR_S:
                    _log.warning(f"[SEND-DEADLINE] {method} {url} not sent: {max(left, 0.0):.1f}s "
                                 f"left before approval deadline {send_deadline:%H:%M:%S}Z")
                    raise OrderExpiredBeforeSendException(send_deadline)
                kwargs["timeout"] = self._deadline_timeout(left)
            sent_token = self._access_token
            try:
                resp = await httpx_fn(url, **kwargs)
            except (httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
                # Both end before the first request byte. Only a timeout the deadline cut
                # short is reported as expired; any other keeps its own error.
                if (send_deadline is None or datetime.now(tz=timezone.utc)
                        + timedelta(seconds=self._SEND_DEADLINE_FLOOR_S) < send_deadline):
                    raise
                _log.warning(f"[SEND-DEADLINE] {method} {url} not sent: approval deadline "
                             f"{send_deadline:%H:%M:%S}Z reached while connecting "
                             f"({type(exc).__name__})")
                raise OrderExpiredBeforeSendException(send_deadline) from exc
            if resp.status_code == 401 and not auth_retried:
                # §4.107: TradeStation answers 401 before it processes a request, so one
                # resend with a fresh token (any method) cannot create a second order (and a
                # resend reuses the OrderConfirmID, which TS refuses twice: §207).
                auth_retried = True
                if self._access_token == sent_token:
                    # Another caller has not refreshed since this request was sent.
                    try:
                        await self.force_refresh()
                    except Exception as refresh_err:
                        _log.warning(
                            f"[AUTH-401] refresh failed, returning the 401: {refresh_err}")
                        return resp
                continue
            self._note_rate_limit(resp)
            if resp.status_code == 429:
                attempt += 1
                # Retry-After may be an HTTP-date or garbage: then the initial delay.
                retry_after = _header_float(resp, "Retry-After")
                if retry_after is None or retry_after < 0:
                    retry_after = self._retry_delay_initial_s
                retry_after = min(retry_after, self._retry_delay_max_s)
                self._log_quota_response(
                    method, url, resp, retry_after,
                    f"Rate limited (429) on {url} (attempt {attempt}/{self._max_retries})",
                )
                if send_deadline is not None and (
                        datetime.now(tz=timezone.utc) + timedelta(seconds=retry_after)
                        >= send_deadline):
                    _log.warning(f"[SEND-DEADLINE] {method} {url} not re-sent: the 429 wait "
                                 f"({retry_after:.1f}s) ends after approval deadline "
                                 f"{send_deadline:%H:%M:%S}Z")
                    raise OrderExpiredBeforeSendException(send_deadline)
                await asyncio.sleep(retry_after)
                continue
            # 4.109: this runs after the answer arrived (an order may be live), so it must
            # never raise. An unparseable header skips the proactive sleep (a later 429 is
            # still retried); the sleep is capped like the 429 one.
            remaining = _header_float(resp, "X-RateLimit-Remaining")
            if remaining is not None and remaining < 5:
                reset_epoch = _header_float(resp, "X-RateLimit-Reset") or 0.0
                sleep_secs = min(max(0.1, reset_epoch - time.time()) + 0.1,
                                 self._retry_delay_max_s)
                self._log_quota_response(
                    method, url, resp, sleep_secs, "Rate limit nearly exhausted",
                )
                await asyncio.sleep(sleep_secs)
            else:
                self._log_quota_response(method, url, resp, 0.0)
            return resp
        return resp  # type: ignore[return-value]  # exhausted retries

    def _log_quota_response(
        self, method: str, url: str, resp: httpx.Response, legacy_delay: float,
        pacing_reason: str | None = None,
    ) -> None:
        """Record submit quota headers for the 4.273 decision."""
        try:
            is_submit = method == "POST" and url.removeprefix(self.base_url) in _SUBMIT_FAMILIES
            if pacing_reason is None and not is_submit and not _log.isEnabledFor(logging.DEBUG):
                return
            path = urlparse(url.removeprefix(self.base_url)).path.strip("/")
            parts = path.removeprefix("v3/").split("/")
            family = "/" + "/".join(parts[:2])
            if family == "/brokerage/accounts" and len(parts) > 3:
                family += f"/*/{parts[3]}"
            resource = resp.headers.get("X-RateLimit-Resource")
            raw_remaining = resp.headers.get("X-RateLimit-Remaining")
            raw_reset = resp.headers.get("X-RateLimit-Reset")
            detail = (
                "[RATE-LIMIT] %s method=%s endpoint=%s status=%s resource=%r "
                "remaining=%r reset=%r legacy_delay_s=%.3f"
            )
            fields = (method, family, resp.status_code, resource, raw_remaining, raw_reset,
                      legacy_delay)
            if pacing_reason is not None:
                _log.warning(detail, pacing_reason, *fields)
            if not is_submit:
                if pacing_reason is None and any(
                    value is not None for value in (resource, raw_remaining, raw_reset)
                ):
                    _log.debug(detail, "quota response", *fields)
                return
            remaining = _header_float(resp, "X-RateLimit-Remaining")
            reset = _header_float(resp, "X-RateLimit-Reset")
            if (remaining is not None and remaining.is_integer() and remaining >= 0
                    and reset is not None and math.isfinite(reset) and reset >= 0):
                if pacing_reason is None:
                    # The runner does not configure stdlib INFO logging.
                    _log.warning(detail, "quota response", *fields)
                return
            now = time.monotonic()
            last = self._last_submit_quota_warning.get(family)
            if last is None or now - last >= 60.0:
                self._last_submit_quota_warning[family] = now
                _log.warning(detail, "missing or invalid submit quota evidence", *fields)
        except Exception:
            # Diagnostics must not turn a received order response into a submit failure.
            pass

    def _note_rate_limit(self, resp: httpx.Response) -> None:
        """4.96: keep the X-RateLimit-* headers of the last answer that carried them.
        Never raises (it runs after an order POST was answered)."""
        try:
            remaining = resp.headers.get("X-RateLimit-Remaining")
            if remaining is None:
                return
            self._last_rate_limit = (
                remaining,
                resp.headers.get("X-RateLimit-Limit"),
                resp.headers.get("X-RateLimit-Reset"),
                time.monotonic(),
            )
        except Exception:
            pass

    @property
    def last_rate_limit(self) -> tuple | None:
        """4.96: ``(remaining, limit, reset, monotonic_stamp)`` as raw header strings from
        the last answer that carried ``X-RateLimit-Remaining``, or None. The client is
        shared by the data and execution clients: it is whatever request came last."""
        return getattr(self, "_last_rate_limit", None)

    # -- §217 read-side "HTTP 200 != data" ------------------------------------------------
    # Sleeps between the 3 attempts of a READ. Never used for a write (POST/PUT/DELETE):
    # a re-sent order is a second order (§37/§207).
    _READ_RETRY_DELAYS: tuple[float, ...] = (0.5, 1.0)

    @staticmethod
    def _check_read_body(
        data: Any,
        *,
        container: str,
        endpoint: str,
        scoped_keys: tuple = (),
        scoped_errors: frozenset[str] | None = None,
    ) -> dict[str, Any]:
        """Return ``data`` if it is a real answer, else raise :class:`BrokerReadError` (§217).

        Same rule as the runner's ``_sync_ts_get_json`` (§217):
        - The body must be a dict holding ``container`` as a list. A missing or null
          container is a failed read, never "empty": TS answers an outage with HTTP 200 and
          only ``Errors``. This holds even when every ``Errors`` entry is scoped (e.g. /quotes
          answering only per-symbol errors and no ``Quotes``): it raises on purpose - the
          conservative side.
        - A singular top-level ``Error`` fails order and position reads even with a list.
        - An ``Errors`` entry is *scoped* (data about one item, not a failure) only when it
          carries a non-empty value for one of ``scoped_keys`` and, if ``scoped_errors`` is
          given, its lower-cased ``Error`` is one of them. Per read:
          list reads (orders / positions / balances) pass ``()`` - ANY entry fails, because a
          scoped error there means that item is missing from the list; ``get_orders_by_id``
          passes ``OrderID`` + ``{"notfound"}``; ``get_quotes`` / ``get_bars`` pass ``Symbol``
          (an invalid symbol beside good data). Every other entry, e.g.
          ``{"AccountID":..,"Error":"ServiceUnavailable"}``, raises even when the container
          is present: partial data next to an error is not the truth.
        """
        if not isinstance(data, dict):
            raise BrokerReadError(
                endpoint, [], f"no '{container}' in the reply (got {type(data).__name__})")
        if container in ("Orders", "Positions") and data.get("Error"):
            raise BrokerReadError(endpoint, [{"Error": data["Error"],
                                              "Message": data.get("Message", "")}])
        errors = data.get("Errors") or []
        if not isinstance(errors, list):
            errors = [errors]

        def _scoped(e: Any) -> bool:
            if not isinstance(e, dict) or not any(e.get(k) for k in scoped_keys):
                return False
            return scoped_errors is None or str(e.get("Error") or "").lower() in scoped_errors

        failing = [e for e in errors if not _scoped(e)]
        if not isinstance(data.get(container), list):
            raise BrokerReadError(
                endpoint, errors, "" if errors else f"no '{container}' in the reply")
        if failing:
            raise BrokerReadError(endpoint, failing)
        return data

    async def _read(
        self,
        url: str,
        *,
        label: str,
        endpoint: str,
        container: str,
        params: dict[str, str] | None = None,
        scoped_keys: tuple = (),
        scoped_errors: frozenset[str] | None = None,
        not_found_ok: bool = False,
    ) -> dict[str, Any] | None:
        """One GET with the §217 bounded retry; returns the checked body.

        Retried (3 attempts, sleeps ``_READ_RETRY_DELAYS``): a body that fails
        ``_check_read_body``, HTTP 5xx, an unparseable body. Not retried: 4xx (429 is
        already retried by ``_request``; 404 is "none found" when ``not_found_ok``, which
        returns None) and transport exceptions (they raise as before). WARNING per failed
        attempt with the TS error text, ERROR when the retries are exhausted.
        """
        kwargs: dict[str, Any] = {"params": params} if params is not None else {}
        attempts = len(self._READ_RETRY_DELAYS) + 1
        for attempt in range(1, attempts + 1):
            status = None
            try:
                response = await self._request("GET", url, **kwargs)
                status = response.status_code
                if status == 404 and not_found_ok:
                    return None
                if status == 429:
                    raise BrokerReadError(endpoint, [{"Error": "HTTP 429"}],
                                          f"{label} failed: HTTP 429")
                if status >= 500:
                    raise BrokerReadError(
                        endpoint,
                        [{"Error": f"HTTP {status}", "Message": str(response.text)[:200]}],
                        f"{label} failed: HTTP {status}",
                    )
                if status != 200:
                    _log.debug(f"{label} failed (HTTP {status}): {response.text[:500]}")
                    raise Exception(f"{label} failed: HTTP {status}")
                try:
                    data = response.json()
                except ValueError as e:
                    raise BrokerReadError(endpoint, [], f"unparseable body: {e}") from e
                return self._check_read_body(
                    data, container=container, endpoint=endpoint,
                    scoped_keys=scoped_keys, scoped_errors=scoped_errors,
                )
            except BrokerReadError as e:
                if status == 429:
                    raise  # The request layer already exhausted its 429 retries.
                if attempt < attempts:
                    delay = self._READ_RETRY_DELAYS[attempt - 1]
                    _log.warning(
                        f"[TS-READ-RETRY] {e} (attempt {attempt}/{attempts}) - "
                        f"retrying in {delay:g}s"
                    )
                    await asyncio.sleep(delay)
                    continue
                _log.warning(f"[TS-READ-RETRY] {e} (attempt {attempt}/{attempts})")
                _log.error(
                    f"[TS-READ-FAILED] {e} - gave up after {attempts} attempts; raising "
                    f"(never read as empty / flat). Errors: {e.errors[:3]}"
                )
                raise
        raise AssertionError("unreachable")  # pragma: no cover

    async def get_bars(
        self,
        symbol: str,
        interval: str,
        unit: TradeStationBarUnit,
        barsback: int | None = None,
        first_date: str | None = None,
        last_date: str | None = None,
    ) -> list[dict[str, Any]]:
        """
        Request historical bar data from TradeStation.

        Parameters
        ----------
        symbol : str
            The symbol to request bars for (e.g., 'GCG25' for Gold Feb 2025).
        interval : str
            The bar interval (e.g., '1', '5', '15', '60').
        unit : TradeStationBarUnit
            The unit type (Minute, Daily, Weekly, Monthly).
        barsback : int, optional
            Number of bars to retrieve (alternative to date range).
        first_date : str, optional
            Start date in ISO format 'YYYY-MM-DD' (e.g. '2026-01-01'). Other formats
            (e.g. 'MM-DD-YYYY') are rejected by the API with HTTP 400 "Invalid
            firstdate format" — confirmed empirically, 2026-07-11.
        last_date : str, optional
            End date in ISO format 'YYYY-MM-DD', same constraint as first_date.

        Return
        -------
        list[dict[str, Any]]
            List of bar data dictionaries.

        Raises
        ------
        GetBarsFailedException
            On any non-200 answer (after ``_request``'s own 429 retries); carries
            ``status_code``.

        Notes
        -----
        TradeStation enforces a hard per-request cap of 57,600 intraday bars —
        confirmed via the API's own error message ("Request exceeds history limit: a
        maximum of 57600 intraday bars is allowed") — regardless of whether the
        request uses `barsback` or a `first_date`/`last_date` range. Callers needing
        more history than that must paginate across multiple date-range requests.
        """
        url = f"{self.base_url}/marketdata/barcharts/{symbol}"
        params: dict[str, str] = {"interval": interval, "unit": unit.value}
        if barsback:
            params["barsback"] = str(barsback)
        else:
            if first_date:
                params["firstdate"] = first_date
            if last_date:
                params["lastdate"] = last_date

        response = await self._request("GET", url, params=params)
        if response.status_code != 200:
            _log.debug(f"Get bars failed (HTTP {response.status_code}): {response.text[:500]}")
            raise GetBarsFailedException(response.status_code)
        # §217 on HTTP 200: the body check, WITHOUT the read retry - the warm-up history
        # layer ([HIST-RETRY], §210 addendum) is the single retrier for bars and treats a
        # BrokerReadError as permanent (one ERROR, answers []); polling backs off 5 s.
        endpoint = f"GET /marketdata/barcharts/{symbol}"
        try:
            data = response.json()
        except ValueError as e:
            raise BrokerReadError(endpoint, [], f"unparseable body: {e}") from e
        try:
            checked = self._check_read_body(
                data, container="Bars", endpoint=endpoint, scoped_keys=("Symbol",),
            )
        except BrokerReadError as e:
            _log.warning(f"[TS-READ-FAILED] {e} (get_bars: not retried here)")
            raise
        return checked["Bars"]

    async def search_symbols(
        self,
        search_text: str,
        category: str | None = None,
    ) -> list[dict[str, Any]]:
        """
        Search for symbols in TradeStation.

        Parameters
        ----------
        search_text : str
            The search query (partial symbol or description).
        category : str, optional
            Filter by category (STOCK, FUTURE, OPTION, etc.).

        Return
        -------
        list[dict[str, Any]]
            List of symbol search results.

        """
        url = f"{self.base_url}/marketdata/symbols/search/{search_text}"
        params = {}
        if category:
            params["category"] = category
        response = await self._request("GET", url, params=params)
        if response.status_code != 200:
            _log.debug(f"Symbol search failed (HTTP {response.status_code}): {response.text[:500]}")
            raise Exception(f"Symbol search failed: HTTP {response.status_code}")
        return response.json()

    async def get_symbol_details(self, symbol: str) -> dict[str, Any]:
        """
        Get detailed information about a symbol.

        Parameters
        ----------
        symbol : str
            The symbol to get details for.

        Return
        -------
        dict[str, Any]
            Symbol details including contract specifications.

        Raises
        ------
        SymbolNotFoundException
            If TradeStation answers 200 with no symbol and an ``Errors`` entry.

        """
        url = f"{self.base_url}/marketdata/symbols/{symbol}"
        response = await self._request("GET", url)
        if response.status_code != 200:
            _log.debug(f"Get symbol details failed (HTTP {response.status_code}): {response.text[:500]}")
            raise Exception(f"Get symbol details failed: HTTP {response.status_code}")
        data = response.json()
        if isinstance(data, dict) and "Symbols" in data:
            symbols = data.get("Symbols", [])
            if symbols:
                return symbols[0]
            errors = data.get("Errors") or []
            if errors:
                # HTTP 200 for an unlisted symbol (LESSONS §146): raise instead of
                # returning {} so callers see "invalid symbol", not a blank payload.
                # Only TS's NotFound means "not listed"; any other error is a failed
                # lookup (callers report it as unverified, not as a dead contract).
                first = errors[0]
                if isinstance(first, dict) and (
                    str(first.get("Error") or "").lower() == "notfound"
                    or "invalid symbol" in str(first.get("Message") or "").lower()
                ):
                    raise SymbolNotFoundException(
                        str(first.get("Symbol") or symbol),
                        str(first.get("Error") or ""),
                        str(first.get("Message") or ""),
                    )
                raise Exception(f"Get symbol details failed for {symbol}: {first}")
            return {}
        return data[0] if isinstance(data, list) and data else data

    # =========================================================================
    # Account & Order Execution Methods
    # =========================================================================

    async def get_accounts(self) -> list[dict[str, Any]]:
        """
        Get user accounts from TradeStation.

        Return
        -------
        list[dict[str, Any]]
            List of account information dictionaries.

        """
        url = f"{self.base_url}/brokerage/accounts"
        response = await self._request("GET", url)
        if response.status_code != 200:
            _log.debug(f"Get accounts failed (HTTP {response.status_code}): {response.text[:500]}")
            raise Exception(f"Get accounts failed: HTTP {response.status_code}")
        data = response.json()
        return data.get("Accounts", []) if isinstance(data, dict) else data

    async def get_balances(self, account_keys: str) -> dict[str, Any]:
        """
        Get account balances from TradeStation.

        Parameters
        ----------
        account_keys : str
            Account key(s) — single or comma-separated.

        Return
        -------
        dict[str, Any]
            Account balance information.

        """
        url = f"{self.base_url}/brokerage/accounts/{account_keys}/balances"
        data = await self._read(
            url, label="Get balances", endpoint=f"GET /accounts/{account_keys}/balances",
            container="Balances",
        )
        balances = data["Balances"]
        return balances[0] if balances else {}

    async def get_positions(
        self, account_keys: str, *, strict: bool = False
    ) -> list[dict[str, Any]]:
        """
        Get current positions from TradeStation.

        Parameters
        ----------
        account_keys : str
            Account key(s) — single or comma-separated.

        Return
        -------
        list[dict[str, Any]]
            List of position dictionaries.

        """
        url = f"{self.base_url}/brokerage/accounts/{account_keys}/positions"
        data = await self._read(
            url, label="Get positions", endpoint=f"GET /accounts/{account_keys}/positions",
            container="Positions",
        )
        if strict and data.get("NextToken") not in (None, ""):
            raise BrokerReadError("Get positions returned an unexpected continuation token")
        return data["Positions"]

    def _generate_order_confirm_id(self) -> str:
        """Generate a unique 22-character order confirm ID (TS max length)."""
        return uuid.uuid4().hex[:22]

    def _is_duplicate_confirm_error(self, err: str | None, msg: str) -> bool:
        """Return True if the body-level error is a TS dedup acknowledgement."""
        return (
            err == "FAILED"
            and "unique" in msg
            and ("orderconfirmid" in msg or "orderconfirm" in msg)
        )

    @staticmethod
    def _body_failures(body: Any) -> list[str]:
        """Failure messages in an HTTP-200 order body: top-level Error, Orders[i].Error, Errors[]."""
        if not isinstance(body, dict):
            return []
        entries = [body] + list(body.get("Orders") or []) + list(body.get("Errors") or [])
        return [str(e.get("Message") or e.get("Error")) for e in entries
                if isinstance(e, dict) and e.get("Error")]

    def _check_order_body_error(
        self,
        response_json: dict[str, Any],
    ) -> tuple[bool, bool, str, str]:
        """
        Parse the response body for a body-level error.

        Returns
        -------
        tuple of (has_error, is_duplicate, err, msg)
            has_error : bool — True if ``Error`` field is present and truthy.
            is_duplicate : bool — True if this is a dedup acknowledgement.
            err : str — raw ``Error`` value (empty string if absent).
            msg : str — lowercased ``Message`` value (empty string if absent).
        """
        orders_in_response = response_json.get("Orders") or []
        errors_in_response = response_json.get("Errors") or []
        first = (orders_in_response[0] if orders_in_response else {}) or {}
        if not first.get("Error") and not first.get("OrderID") and errors_in_response:
            first = errors_in_response[0] or {}
        err = first.get("Error") or ""
        msg = (first.get("Message") or "").lower()
        has_error = bool(err)
        is_duplicate = self._is_duplicate_confirm_error(err if err else None, msg)
        return has_error, is_duplicate, err, msg

    def set_order_qty_limits(self, limits) -> None:
        """Install the 4.110 per-order quantity limits (``order_limits.OrderQtyLimits``).

        ``None`` or an inactive limit turns the backstop off. No I/O; call once at start."""
        self._order_qty_limits = limits if (limits is not None and limits.active) else None

    def _enforce_qty_cap(
        self,
        symbol: str,
        quantity: Any,
        qty_checked: bool,
        closes_position_qty: float | None,
    ) -> None:
        """4.110 backstop, synchronous, no I/O. Raises ``OrderQtyCapRejected`` before any request.

        - no limits installed, or ``qty_checked`` (the exec client already decided): no-op;
        - ``closes_position_qty`` given: refuse only when qty exceeds the position it closes
          (an oversize close flips the position); a close above the cap only warns;
        - neither: refuse when qty exceeds the cap.
        """
        limits = self._order_qty_limits
        if limits is None or qty_checked:
            return
        from tradestation_nt_community.order_limits import OrderQtyCapRejected
        from tradestation_nt_community.order_limits import symbol_root

        cap = limits.cap_for(None)   # no strategy on an HTTP call: the backstop
        try:
            qty = abs(float(quantity))
        except (TypeError, ValueError) as e:
            raise OrderQtyCapRejected(
                f"{symbol} quantity {quantity!r} is not a number - refused, nothing sent") from e
        if closes_position_qty is not None:
            closes = abs(float(closes_position_qty))
            if qty > closes:
                raise OrderQtyCapRejected(
                    f"{symbol} close of {qty:g} exceeds the position it closes ({closes:g}) "
                    f"- refused, nothing sent")
            if cap > 0 and qty > cap:
                _log.warning(
                    f"[ORDER-QTY-CAP-CLOSE] {symbol} close of {qty:g} > cap {cap} "
                    f"({symbol_root(symbol)}) - sent (bounded by the position {closes:g})")
            return
        if cap > 0 and qty > cap:
            raise OrderQtyCapRejected(
                f"{symbol} {qty:g} > cap {cap} ({symbol_root(symbol)}) - refused, nothing sent")

    async def place_order(
        self,
        account_id: str,
        symbol: str,
        quantity: str,
        order_type: str,
        trade_action: str,
        time_in_force: str = "DAY",
        limit_price: str | None = None,
        stop_price: str | None = None,
        order_confirm_id: str | None = None,
        qty_checked: bool = False,
        closes_position_qty: float | None = None,
        send_deadline: datetime | None = None,
    ) -> dict[str, Any]:
        """
        Place an order with TradeStation.

        4.110: with limits installed (``set_order_qty_limits``) an order above the cap raises
        ``OrderQtyCapRejected`` before any request, unless ``qty_checked`` (the exec client
        already checked) or ``closes_position_qty`` is given (a close is bounded by the
        broker position it closes, never by the cap).

        An ``OrderConfirmID`` (≤ 22 chars) is sent with every order. TradeStation
        rejects a re-used id; this adapter never re-sends one (``_request`` retries
        only HTTP 429, which TradeStation did not process), so a duplicate report
        means the original may be live - see ``DuplicateOrderConfirmIdException``
        (strategies LESSONS §207).

        Parameters
        ----------
        account_id : str
            The account ID to place the order for.
        symbol : str
            The symbol to trade (e.g., 'ESH25').
        quantity : str
            Order quantity.
        order_type : str
            Order type: 'Market', 'Limit', 'StopMarket', 'StopLimit'.
        trade_action : str
            'Buy', 'Sell', 'BuyToCover', 'SellShort'.
        time_in_force : str, default 'DAY'
            Time in force: 'DAY', 'GTC', 'GTD', etc.
        limit_price : str, optional
            Limit price for Limit or StopLimit orders.
        stop_price : str, optional
            Stop price for StopMarket or StopLimit orders.
        order_confirm_id : str, optional
            Caller-supplied idempotency key (≤ 22 chars). If omitted, one is
            generated automatically via ``uuid4().hex[:22]``.
        send_deadline : datetime, optional
            Timezone-aware expiry of the operator approval this order runs under (4.437).
            No attempt (first send, 401 resend, 429 retry) is sent at or after it:
            ``OrderExpiredBeforeSendException``. Never pass it for a protective order.

        Return
        -------
        dict[str, Any]
            Order confirmation response
            (``{"Orders": [{"OrderID": ..., "Message": ...}]}``).

        Raises
        ------
        OrderRejectedException
            If TS returns HTTP 200 with a FAILED error in ``Orders[]`` or ``Errors[]``
            that is not a duplicate report (e.g. invalid symbol, insufficient margin).
        DuplicateOrderConfirmIdException
            If TS reports the confirm id as already used: the original may be live.
        OrderResponseAmbiguousException
            If TS answered 200/201 with an unreadable body (4.109) or a top-level
            Error (4.277): the order may be live.
        Exception
            If TS returns a non-200/201 HTTP status.
        """
        self._enforce_qty_cap(symbol, quantity, qty_checked, closes_position_qty)
        confirm_id = order_confirm_id or self._generate_order_confirm_id()

        url = f"{self.base_url}/orderexecution/orders"
        order_data: dict[str, Any] = {
            "AccountID": account_id,
            "Symbol": symbol,
            "Quantity": quantity,
            "OrderType": order_type,
            "TradeAction": trade_action,
            "TimeInForce": {"Duration": time_in_force},
            "OrderConfirmID": confirm_id,
        }
        if order_type in ("Limit", "StopLimit") and limit_price:
            order_data["LimitPrice"] = limit_price
        if order_type in ("StopMarket", "StopLimit") and stop_price:
            order_data["StopPrice"] = stop_price

        if send_deadline is not None and send_deadline.tzinfo is None:
            raise ValueError("send_deadline must be timezone-aware")
        deadline = {"send_deadline": send_deadline} if send_deadline is not None else {}
        response = await self._request("POST", url, json=order_data, **deadline)
        if response.status_code not in (200, 201):
            _log.debug(f"Place order failed (HTTP {response.status_code}): {response.text[:500]}")
            raise Exception(f"Place order failed (HTTP {response.status_code}): {response.text[:200]}")

        response_json = None
        try:
            response_json = response.json()
            top_error = response_json.get("Error")
            if not top_error:
                has_error, is_duplicate, err, msg = self._check_order_body_error(response_json)
        except Exception as e:
            # 4.109: TS accepted the POST; an unreadable answer means the order may be live.
            raise OrderResponseAmbiguousException(
                f"Place order answered HTTP {response.status_code} with an unreadable body "
                f"({type(e).__name__}: {e}): {response.text[:200]}",
                order_ids=reported_order_ids(response_json)) from e

        if top_error:
            message = str(response_json.get("Message") or top_error)
            if self._is_duplicate_confirm_error(top_error, message.lower()):
                raise DuplicateOrderConfirmIdException(message=message, confirm_id=confirm_id,
                                                       order_ids=reported_order_ids(response_json))
            raise OrderResponseAmbiguousException(message, order_ids=reported_order_ids(response_json))

        if not has_error:
            # (a) Normal success — return as-is
            return response_json

        if is_duplicate:
            # (b) TS saw this confirm id before; the original cannot be looked up (§207)
            raise DuplicateOrderConfirmIdException(message=msg, confirm_id=confirm_id,
                                                   order_ids=reported_order_ids(response_json))

        # (c) Real rejection — raise so the caller sees it
        failures = self._body_failures(response_json)
        raw_msg = failures[0] if failures else err
        _log.debug(f"Place order rejected by TS (body-level): {raw_msg}")
        raise OrderRejectedException(raw_msg, order_ids=reported_order_ids(response_json))

    async def replace_order(
        self,
        order_id: str,
        quantity: str,
        order_type: str,
        limit_price: str | None = None,
        stop_price: str | None = None,
        qty_checked: bool = False,
        closes_position_qty: float | None = None,
    ) -> dict[str, Any]:
        """
        Replace (modify) an existing open order (``PUT /orderexecution/orders/{orderID}``).

        Sends only the spec ``OrderReplaceRequest`` fields - Quantity, LimitPrice, StopPrice.
        ``order_type`` selects which prices apply; it is not sent (the spec allows changing
        OrderType only to Market). Verified on the sim account 2026-10-16 (§207).

        Raises ``ReplaceBodyErrorException`` on HTTP 200 with an ``Error`` body (4.143).
        """
        # 4.110: a replace carries no strategy, so only the backstop applies here; the exec
        # client (which knows the strategy) always passes qty_checked=True.
        self._enforce_qty_cap("", quantity, qty_checked, closes_position_qty)
        url = f"{self.base_url}/orderexecution/orders/{order_id}"
        order_data: dict[str, Any] = {"Quantity": quantity}
        if order_type in ("Limit", "StopLimit") and limit_price:
            order_data["LimitPrice"] = limit_price
        if order_type in ("StopMarket", "StopLimit") and stop_price:
            order_data["StopPrice"] = stop_price
        response = await self._request("PUT", url, json=order_data)
        if response.status_code not in (200, 201):
            _log.debug(f"Replace order failed (HTTP {response.status_code}): {response.text[:500]}")
            raise Exception(f"Replace order failed (HTTP {response.status_code}): {response.text[:200]}")
        body = response.json()
        failures = self._body_failures(body)
        if failures:
            _log.warning(f"[ORDER-BODY-ERROR] replace {order_id}: HTTP 200 with {failures}")
            # 4.143: never report a replace the broker refused as done. The execution client
            # hands it to the §241 recovery (a broker read decides updated / rejected).
            raise ReplaceBodyErrorException(order_id, failures, body=body)
        return body

    async def cancel_order(self, order_id: str) -> dict[str, Any]:
        """
        Cancel an open order.

        Parameters
        ----------
        order_id : str
            The order ID to cancel.

        Return
        -------
        dict[str, Any]
            Cancellation confirmation response.

        """
        url = f"{self.base_url}/orderexecution/orders/{order_id}"
        response = await self._request("DELETE", url)
        if response.status_code not in (200, 204):
            _log.debug(f"Cancel order failed (HTTP {response.status_code}): {response.text[:500]}")
            raise Exception(f"Cancel order failed (HTTP {response.status_code}): {response.text[:200]}")
        try:
            body = response.json()
        except Exception:
            return {"OrderID": order_id, "Status": "Cancelled"}
        failures = self._body_failures(body)
        if failures:
            # Observe-only (§207): a wrong raise here would emit cancel_rejected for an order
            # the broker did cancel.
            _log.warning(f"[ORDER-BODY-ERROR] cancel {order_id}: HTTP 200 with {failures}")
        return body

    _ORDERS_PAGE_SIZE = 600  # the spec maximum
    _ORDERS_MAX_PAGES = 20   # loop guard (12,000 orders), not a business limit
    _ORDERS_BY_ID_CHUNK = 50  # the spec maximum ids per GET /orders/{orderIds}

    async def get_orders(
        self,
        account_keys: str,
        since: str | None = None,
        status: str | None = None,
        strict: bool = False,
    ) -> list[dict[str, Any]]:
        """
        Get today's and open orders for account(s) (``GET /orders``), every page.

        Window semantics (Q3 probe, sim account, 2026-10-12): ``/orders`` returns the
        current/last trading-day window plus every open order and is **disjoint from**
        ``/historicalorders`` (``since`` REQUIRED there; it excludes the current day).
        Without ``pageSize`` TradeStation returns at most 600 orders, so this always pages
        (``pageSize`` 600, ``nextToken``; probed 2026-10-16) - strategies LESSONS §207.
        A page answered with an ``Errors`` entry or without ``Orders`` (HTTP 200 outage) is
        retried, then raises :class:`BrokerReadError` - never an empty or truncated list
        (§217). ``{"Orders": []}`` with no ``Errors`` is a genuine empty.

        Parameters
        ----------
        account_keys : str
            Account key(s) — single or comma-separated.
        since : str, optional
            Accepted for compatibility and **never sent** - not a ``/orders`` parameter
            (TradeStation ignored it). Use ``/historicalorders`` for older orders.
        status : str, optional
            Filter by order status: ``Open``, ``Filled``, ``Canceled``, ``Rejected``
            (comma-separated allowed). Case-sensitive.
        strict : bool, default False
            Raise :class:`BrokerReadError` when still paging after ``_ORDERS_MAX_PAGES``
            instead of logging ``[ORDERS-PAGE-CAP]`` and returning the truncated list.

        Return
        -------
        list[dict[str, Any]]
            Order dictionaries from every page.

        """
        params: dict[str, str] = {"pageSize": str(self._ORDERS_PAGE_SIZE)}
        if status:
            params["status"] = status
        return await self._paged_orders(
            f"{self.base_url}/brokerage/accounts/{account_keys}/orders",
            f"/accounts/{account_keys}/orders", params, strict,
        )

    async def get_historical_orders(
        self, account_keys: str, since: str, strict: bool = True,
    ) -> list[dict[str, Any]]:
        """
        Get orders before the current trading day (``GET /historicalorders?since=``), every page.

        ``since`` is ``MM-DD-YYYY`` (required by TradeStation). Paged and checked exactly like
        :meth:`get_orders` (§217 per-page retry, ``BrokerReadError``). ``strict`` defaults to
        True: still paging after ``_ORDERS_MAX_PAGES`` raises instead of returning a
        truncated list.
        """
        params = {"since": since, "pageSize": str(self._ORDERS_PAGE_SIZE)}
        return await self._paged_orders(
            f"{self.base_url}/brokerage/accounts/{account_keys}/historicalorders",
            f"/accounts/{account_keys}/historicalorders", params, strict,
        )

    async def _paged_orders(
        self, url: str, endpoint: str, params: dict[str, str], strict: bool,
    ) -> list[dict[str, Any]]:
        orders: list[dict[str, Any]] = []
        seen_tokens: set[str] = set()
        for page in range(self._ORDERS_MAX_PAGES):
            # Each page is checked and retried on its own (same nextToken): a failed page
            # raises, never returns the truncated list (§217).
            data = await self._read(
                url, label="Get orders",
                endpoint=f"GET {endpoint} (page {page + 1})",
                container="Orders", params=params,
            )
            orders.extend(data["Orders"])
            token = data.get("NextToken")
            if strict and token not in (None, ""):
                if not isinstance(token, str) or not token.strip() or token in seen_tokens:
                    raise BrokerReadError(f"{endpoint}: invalid or repeated continuation token")
                seen_tokens.add(token)
            if not token:
                return orders
            params = {**params, "nextToken": token}
        msg = (
            f"[ORDERS-PAGE-CAP] {endpoint} still paging after {self._ORDERS_MAX_PAGES} pages "
            f"({len(orders)} orders) - the list is truncated"
        )
        _log.error(msg)
        if strict:
            raise BrokerReadError(msg)
        return orders

    async def get_orders_by_id(
        self, account_keys: str, order_ids: list[str],
    ) -> list[dict[str, Any]]:
        """
        Get specific orders (``GET /orders/{orderIds}``, at most 50 ids per request).

        Only the orders found are returned. TradeStation lists unknown ids in ``Errors``
        (``NotFound``) and answers **HTTP 404 when none of the ids is found** (probed
        2026-10-16) - both mean "not found", never a failure. Any other error (unscoped, or
        a non-NotFound error on an id) raises :class:`BrokerReadError` after the retry: that
        order's state is unknown, not absent (§217 M10).
        """
        ids = [str(i) for i in order_ids if i]
        out: list[dict[str, Any]] = []
        for k in range(0, len(ids), self._ORDERS_BY_ID_CHUNK):
            chunk = ",".join(ids[k:k + self._ORDERS_BY_ID_CHUNK])
            url = f"{self.base_url}/brokerage/accounts/{account_keys}/orders/{chunk}"
            data = await self._read(
                url, label="Get orders by id",
                endpoint=f"GET /accounts/{account_keys}/orders/{chunk}",
                container="Orders", scoped_keys=("OrderID",),
                scoped_errors=frozenset({"notfound"}), not_found_ok=True,
            )
            if data is None:  # HTTP 404: none of these ids found
                continue
            out.extend(data["Orders"])
        return out

    async def place_order_group(
        self,
        group_type: str,
        orders: list[dict[str, Any]],
        order_confirm_ids: list[str] | None = None,
        qty_checked: bool = False,
        closes_position_qty: float | None = None,
    ) -> dict[str, Any]:
        """
        Submit a group of orders (OCO or bracket) atomically.

        4.110: same backstop as ``place_order``, applied to every leg (``qty_checked`` /
        ``closes_position_qty`` as there).

        TradeStation group orders are submitted to
        ``POST /v3/orderexecution/ordergroups`` and link orders so that
        fills or cancellations on one leg affect the others.

        An ``OrderConfirmID`` is sent with each leg (same rules as ``place_order``:
        never re-sent, so a duplicate report means the originals may be live).

        Parameters
        ----------
        group_type : str
            ``"OCO"`` (Order Cancels Order) or ``"BRK"`` (Bracket/OSO).
        orders : list[dict[str, Any]]
            List of individual order dicts, each in the same format as
            ``place_order`` — i.e. with ``AccountID``, ``Symbol``,
            ``Quantity``, ``OrderType``, ``TradeAction``, ``TimeInForce``
            (and optional ``LimitPrice`` / ``StopPrice``).
        order_confirm_ids : list[str], optional
            Caller-supplied idempotency keys, one per leg (each ≤ 22 chars).
            If omitted (or shorter than ``orders``), missing entries are
            generated automatically.

        Return
        -------
        dict[str, Any]
            Group order confirmation response containing ``OrderGroupId``
            and a ``Orders`` list with individual ``OrderID`` values, one per leg.

        Raises
        ------
        OrderGroupPartialException
            If only some legs landed (the landed ids cannot be mapped to legs; the
            caller must cancel every one of ``landed_order_ids``).
        OrderRejectedException
            If no leg landed and TS returned a FAILED error that is not a duplicate
            report.
        DuplicateOrderConfirmIdException
            If TS reports the confirm ids as already used: the originals may be live.
        OrderResponseAmbiguousException
            If TS answered 200/201 but the body cannot be read, or acknowledges no leg and
            names no error: legs may be live (4.109).
        Exception
            If TS returns a non-200/201 HTTP status.
        """
        for leg in orders:
            self._enforce_qty_cap(
                leg.get("Symbol", ""), leg.get("Quantity", 0), qty_checked, closes_position_qty)
        # Inject OrderConfirmID into each leg
        confirm_ids: list[str] = list(order_confirm_ids or [])
        stamped_orders: list[dict[str, Any]] = []
        for i, leg in enumerate(orders):
            if i < len(confirm_ids):
                cid = confirm_ids[i]
            else:
                cid = self._generate_order_confirm_id()
                confirm_ids.append(cid)
            stamped_orders.append({**leg, "OrderConfirmID": cid})

        url = f"{self.base_url}/orderexecution/ordergroups"
        payload = {"Type": group_type, "Orders": stamped_orders}
        response = await self._request("POST", url, json=payload)
        if response.status_code not in (200, 201):
            _log.debug(f"Place order group failed (HTTP {response.status_code}): {response.text[:500]}")
            raise Exception(f"Place order group failed (HTTP {response.status_code}): {response.text[:200]}")

        try:
            response_json = response.json()
            _has_error, is_duplicate, _err, msg = self._check_order_body_error(response_json)
            entries = response_json.get("Orders") or []
            landed = [str(o.get("OrderID")) for o in entries
                      if isinstance(o, dict) and o.get("OrderID") and not o.get("Error")]
            # 4.109 review: success needs exactly one dict entry with a string OrderID per
            # leg; the caller pairs legs with ``Orders`` by position.
            shape_ok = (isinstance(entries, list) and len(entries) == len(stamped_orders)
                        and all(isinstance(o, dict) and isinstance(o.get("OrderID"), str)
                                for o in entries))
            failures = self._body_failures(response_json)
        except Exception as e:
            # 4.109: TS accepted the POST; an unreadable answer means legs may be live.
            raise OrderResponseAmbiguousException(
                f"Place order group answered HTTP {response.status_code} with an unreadable "
                f"body ({type(e).__name__}: {e}): {response.text[:200]}") from e

        if not failures and shape_ok and len(landed) == len(stamped_orders):
            # (a) Normal success — return as-is
            return response_json

        if is_duplicate:
            # (b) TS saw these confirm ids before; the originals cannot be looked up (§207)
            raise DuplicateOrderConfirmIdException(message=msg, confirm_id=", ".join(confirm_ids),
                                                   order_ids=reported_order_ids(response_json))

        raw_msg = "; ".join(failures) or (
            f"{len(landed)} of {len(stamped_orders)} legs acknowledged, no error given"
            + ("" if shape_ok or not landed else
               f" (answer lists {len(entries) if isinstance(entries, list) else '?'} "
               f"entries, not one string OrderID per leg)"))
        # A duplicate in another error row is telemetry. Keep the existing selection
        # of the outcome and the existing partial-group cleanup.
        duplicate_confirm = any(
            self._is_duplicate_confirm_error(str(row.get("Error") or ""),
                                             str(row.get("Message") or "").lower())
            for row in [response_json, *entries, *(response_json.get("Errors") or [])]
            if isinstance(row, dict) and row.get("Error")
        )
        if landed:
            # (c) Some legs landed: they cannot be mapped to request legs - caller cancels them
            _log.debug(f"Place order group partially placed: {raw_msg}")
            raise OrderGroupPartialException(raw_msg, landed, body=response_json,
                                             duplicate_confirm=duplicate_confirm)
        if not failures:
            # (d) 4.109: HTTP 200, no leg acknowledged and no error named - the answer does
            # not say what happened, so the legs may be live.
            raise OrderResponseAmbiguousException(
                f"Place order group answered HTTP {response.status_code}: {raw_msg}",
                order_ids=reported_order_ids(response_json))
        # (e) Nothing landed — a real rejection
        _log.debug(f"Place order group rejected by TS (body-level): {raw_msg}")
        raise OrderRejectedException(raw_msg, order_ids=reported_order_ids(response_json),
                                     duplicate_confirm=duplicate_confirm)

    async def get_quotes(self, symbols: str) -> list[dict[str, Any]]:
        """
        Get real-time quotes for one or more symbols.

        Parameters
        ----------
        symbols : str
            Symbol or comma-separated list (e.g. 'GCJ26' or 'GCJ26,ESM26').

        Return
        -------
        list[dict[str, Any]]
            List of quote dicts with Bid, Ask, Last, BidSize, AskSize,
            LastSize, Volume, Symbol, and TimeStamp.

        """
        url = f"{self.base_url}/marketdata/quotes/{symbols}"
        # A per-symbol error (it carries Symbol, e.g. an invalid symbol) is data: the other
        # quotes are returned. An unscoped error or a missing Quotes raises (§217) - even
        # when the only errors are per-symbol: no container is never read as "no quotes"
        # (deliberately conservative; callers already catch and skip).
        data = await self._read(
            url, label="Get quotes", endpoint=f"GET /marketdata/quotes/{symbols}",
            container="Quotes", scoped_keys=("Symbol",),
        )
        return data["Quotes"]

    async def close(self) -> None:
        """Close the underlying HTTP client and clear credentials from memory."""
        self._access_token = None
        self._client_secret = None
        self._refresh_token = None
        self.token_expiry = None
        await self._httpx.aclose()
