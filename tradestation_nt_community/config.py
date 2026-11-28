"""
TradeStation adapter configuration.
"""

from typing import Literal

from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig


BAR_RELEASE_MODES = ("off", "shadow", "on", "backfill")


class TradeStationDataClientConfig(LiveDataClientConfig, frozen=True):
    """
    Configuration for ``TradeStationDataClient`` instances.

    Parameters
    ----------
    client_id : str, optional
        The TradeStation API client ID.
        If ``None`` then will source from the `TRADESTATION_CLIENT_ID` environment variable.
    client_secret : str, optional
        The TradeStation API client secret.
        If ``None`` then will source from the `TRADESTATION_CLIENT_SECRET` environment variable.
    refresh_token : str, optional
        The TradeStation OAuth refresh token.
        If ``None`` then will source from the `TRADESTATION_REFRESH_TOKEN` environment variable.
    use_sandbox : bool, default False
        If True, use the TradeStation sandbox/simulation API.
        If False, use the production API.
    account_id : str, optional
        The TradeStation account ID for account-specific operations.
    base_url_http : str, optional
        Override the default HTTP API base URL.
    recv_window_ms : int, default 5000
        The API request signature receive window in milliseconds.
    max_retries : int, optional
        The maximum number of retry attempts for failed requests.
    retry_delay_initial_ms : int, default 1000
        The initial delay (milliseconds) between retry attempts (exponential backoff).
    retry_delay_max_ms : int, default 60000
        The maximum delay (milliseconds) between retry attempts.
    bar_release_mode : {"off", "shadow", "on", "backfill"}, default "off"
        Late thin-hour stream bars (strategies plan 2026-10-23). TradeStation can close a bar
        only with the next trade, merge the next period's trades into it, and never send the
        next bar. "on" emits a bar with no ``Closed`` by end + 10 s as it stood, and fetches a
        missing period from REST history before the next bar. "shadow" only logs what "on"
        would do (``[BAR-RELEASE-SHADOW]``, ``[BAR-BACKFILL-SHADOW]``, ``[BAR-SNAPSHOT]``);
        emissions are unchanged. "off" is the plain gate. "backfill" recovers closed bars
        from REST and keeps the timed snapshot release in shadow. Never for DAY bars nor polling.
    bar_timing_enabled : bool, default False
        Log closed intraday stream receipts with their connection generation at DEBUG.

    """

    client_id: str | None = None
    client_secret: str | None = None
    refresh_token: str | None = None
    use_sandbox: bool = False
    account_id: str | None = None
    base_url_http: str | None = None
    allow_custom_base_url: bool = False  # Skip hostname validation on base_url_http
    recv_window_ms: int = 5000
    max_retries: int | None = None
    retry_delay_initial_ms: int = 1000
    retry_delay_max_ms: int = 60000
    instrument_ids: tuple[str, ...] = ()  # Pre-load these instruments during _connect()
    use_streaming: bool = True  # Use SSE streaming for bars (lower latency than polling)
    streaming_reconnect_delay_secs: float = 5.0  # Initial SSE reconnect delay (doubles on failure)
    extended_hours: bool = False  # If True, use USEQPreAndPost session template for equity bar streams
    bar_release_mode: Literal["off", "shadow", "on", "backfill"] = "off"
    bar_timing_enabled: bool = False


class TradeStationExecClientConfig(LiveExecClientConfig, frozen=True, kw_only=True):
    """
    Configuration for ``TradeStationExecutionClient`` instances.

    Parameters
    ----------
    account_id : str
        The TradeStation account ID for trading operations (required for execution).
    client_id : str, optional
        The TradeStation API client ID.
        If ``None`` then will source from the `TRADESTATION_CLIENT_ID` environment variable.
    client_secret : str, optional
        The TradeStation API client secret.
        If ``None`` then will source from the `TRADESTATION_CLIENT_SECRET` environment variable.
    refresh_token : str, optional
        The TradeStation OAuth refresh token.
        If ``None`` then will source from the `TRADESTATION_REFRESH_TOKEN` environment variable.
    use_sandbox : bool, default False
        If True, use the TradeStation sandbox/simulation API.
        If False, use the production API.
    base_url_http : str, optional
        Override the default HTTP API base URL.
    base_url_ws : str, optional
        Override the default WebSocket API base URL (for future streaming implementation).
    recv_window_ms : int, default 5000
        The API request signature receive window in milliseconds.
    max_retries : int, optional
        The maximum number of retry attempts for failed requests.
    retry_delay_initial_ms : int, default 1000
        The initial delay (milliseconds) between retry attempts (exponential backoff).
    retry_delay_max_ms : int, default 60000
        The maximum delay (milliseconds) between retry attempts.

    """

    account_id: str  # Required for execution
    client_id: str | None = None
    client_secret: str | None = None
    refresh_token: str | None = None
    use_sandbox: bool = False
    base_url_http: str | None = None
    allow_custom_base_url: bool = False  # Skip hostname validation on base_url_http
    base_url_ws: str | None = None
    recv_window_ms: int = 5000
    max_retries: int | None = None
    retry_delay_initial_ms: int = 1000
    retry_delay_max_ms: int = 60000
    use_streaming: bool = True  # Use SSE order stream for fill notifications (lower latency than polling)
    streaming_reconnect_delay_secs: float = 5.0  # Initial SSE reconnect delay
    # §95: low-frequency HTTP status poll alongside the SSE stream.  The SSE
    # stream can go one-way-dead (heartbeats flow, FLL events dropped) — without
    # this net, missed fills stay invisible until a reconnect (observed 2-3h
    # gaps in production paper trading).  0 disables.
    streaming_status_poll_secs: float = 60.0
    # §268: one-shot by-id read of a MARKET order this many seconds after its accept,
    # only when the order stream has not delivered its fill yet (a silently dead stream).
    # A fill found there is booked and the order stream is reconnected. 0 disables.
    fast_fill_probe_secs: float = 5.0
    extended_hours: bool = False  # If True, use DYP duration for equity orders (pre/post market)
    order_map_path: str | None = None  # Path to persist order-ID map across restarts (T-2)
    # E2 act mode (a LATER plan): hand reports for own cached orders to NT reconciliation.
    # Defined but UNUSED today: the own-order guard always withholds them and only logs
    # [RECON-SHADOW-OWN] (shadow mode). Must stay False.
    report_own_orders: bool = False
    # 4.110: hard maximum order quantity. max_order_qty = OPTIONAL extra ceiling (0 = none);
    # max_order_qty_by_strategy = {strategy id: contracts the runner sized it with}, the cap of
    # each strategy's entries/increases (the largest value is the backstop for any strategy
    # missing from the map). Neither set = no cap (a plain adapter user). The strategies runner
    # passes both only when execution.MAX_ORDER_QTY_CAP exists.
    max_order_qty: int = 0
    max_order_qty_by_strategy: dict | None = None
    node_group: str | None = None  # §151: node group (stable/rolling) stamped on order-map entries + alive stamps
