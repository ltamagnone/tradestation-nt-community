# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Community-contributed TradeStation adapter for [NautilusTrader](https://github.com/nautechsystems/nautilus_trader). Provides live market data (bars, quotes, trades) and order execution (market, limit, stop, OCO/bracket groups) via TradeStation's REST and SSE streaming APIs. Production-tested with 20+ concurrent futures strategies in paper trading. Status: Beta (v0.1.0).

## Development Commands

```bash
# Install from source with dev dependencies
pip install -e ".[dev]"

# Run all tests
pytest tests/ -q

# Run a single test file
pytest tests/test_parsing.py -v

# Run a specific test
pytest tests/test_parsing.py::TestParseQuoteTick::test_parse_quote_tick -v

# Lint
ruff check tradestation_nt_community/ tests/
ruff format --check tradestation_nt_community/ tests/
```

- **Build system:** Hatchling (pyproject.toml only, no setup.py)
- **Python:** 3.11+
- **Test framework:** pytest with `asyncio_mode = "auto"` (async tests run without decorators)
- **Linter:** ruff, line-length 100, target py311
- **No CI/CD, pre-commit hooks, tox, or Makefile configured**

## Architecture

The adapter bridges NautilusTrader's event-driven engine to TradeStation's REST/SSE API. Key design principles:

- **Async throughout** -- all I/O uses `httpx.AsyncClient`; no blocking calls on the event loop
- **Pure parsing layer** -- `parsing/` contains stateless functions that convert between TradeStation API dicts and NautilusTrader domain objects; easy to test in isolation
- **Factory + caching pattern** -- `factories.py` uses `@lru_cache(1)` on `get_cached_tradestation_http_client()` and `get_cached_tradestation_instrument_provider()` to ensure a single HTTP client and provider instance per process

### Data flow

```
TradingNode
  -> TradeStationLiveDataClientFactory.create()
     -> TradeStationDataClient (data.py)
        -> TradeStationHttpClient (http/client.py)      # REST: historical bars, symbol details
        -> TradeStationStreamClient (streaming/client.py) # SSE: live quotes, bars, orders
        -> parsing/data.py                                # dict -> Bar/QuoteTick/TradeTick
        -> TradeStationHistoricalClient (historical/)     # bar-count estimation + fetch
```

Execution follows the same pattern through `TradeStationExecutionClient` -> HTTP client -> `parsing/execution.py`.

### Key modules

| Module | Role |
|--------|------|
| `config.py` | `TradeStationDataClientConfig` / `TradeStationExecClientConfig` -- NautilusTrader config objects |
| `data.py` | `TradeStationDataClient` -- bar/tick subscriptions via polling or SSE streaming |
| `execution.py` | `TradeStationExecutionClient` -- order submit/cancel/modify, OCO/bracket groups, reconciliation |
| `http/client.py` | `TradeStationHttpClient` -- OAuth 2.0 token management, all REST endpoints |
| `streaming/client.py` | `TradeStationStreamClient` -- SSE with exponential-backoff reconnect |
| `parsing/` | Pure functions: `data.py` (bars/ticks), `execution.py` (orders/fills), `instruments.py` (symbol -> Equity/Futures/Option) |
| `providers.py` | `TradeStationInstrumentProvider` -- on-demand instrument loading (load-all not supported) |
| `historical/client.py` | `TradeStationHistoricalClient` -- `estimate_barsback()` converts date ranges to bar counts |

### Data client modes

The data client supports two modes configured via `use_streaming`:
- **HTTP polling (default):** Periodic REST requests at intervals (60s for MINUTE bars, 300s for HOUR/DAY, 1s for quotes)
- **SSE streaming (recommended):** Real-time delivery via Server-Sent Events; quote and trade tick subscriptions share a single SSE connection per instrument
- **Bars (both modes, strategies LESSONS §207):** emitted when TradeStation marks them `BarStatus` Closed (~0.1 s after the boundary), through one `BarCloseGate` per bar type (`bar_gate.py`). Its watermark (newest bar end delivered) is seeded from warm-up history and survives reconnects, so seeds and repeats are dropped; every (re)connect asks for `_STREAM_BARSBACK` (10) bars so bars that closed during a gap are replayed. Bar history drops the still-forming bar (`BarStatus` Open). A bar released without a Closed event logs `[BAR-CLOSE-FALLBACK]`. Keep the DEBUG line `Bar emitted for {bar_type}: ts=...` unchanged: `scripts/diagnostics/bar_stream_latency_report.py` (strategies repo) parses it.
- **Late thin-hour bars (`bar_release_mode`, strategies plan 2026-10-23):** `TradeStationDataClientConfig.bar_release_mode` is `"off"` (default, the plain gate), `"shadow"` (log what "on" would do; emissions identical to off), `"backfill"` (REST-only recovery: the release timer stays shadow, a hole of 1-3 periods is read from REST history and the Closed bar is emitted tagged `rest_backfill`, which the runner treats as exits-only) or `"on"`. An unknown value falls back to off with an ERROR. Intraday SSE stream bars only: DAY bars and polling never arm a timer or read REST.
  - Release: a forming bar with no `Closed` by end + `_CLOSE_GRACE_NS` (10 s) is emitted as it stood (one `loop.call_later` timer per bar type, never a LiveClock timer).
  - Backfill: a later bar arriving over a hole of 1-3 periods triggers a REST read of the missing period(s), never the wall clock. Mode on reads at missing_end + 120 s and retries once 60 s later; shadow reads at +60/120/180/300 s and stops once every period is Closed or absent.
  - Barrier (mode on): while a backfill is in flight, every emission above the hole is parked (and counts as emitted). The backfilled bar goes out first, then the parked bars in order. The watermark (`mark_emitted`) blocks any later seed or poll of a released or backfilled bar.
  - A late `Closed` bar N that carries N+1's trades (volume N + N+1, closed at or after N+1's end) is TradeStation's thin-hour merge (§226), not a gate drop: the stream never sends an N+1 event, so only the REST backfill (mode `backfill` or `on`) recovers N+1; bar N stays the merged stream bar (strategies LESSONS §330). Real-sequence tests: `test_backfill_recovers_bar_merged_into_late_closed_previous`. Optional `bar_timing_enabled` logs `[BAR-STREAM-RECEIPT]` (DEBUG) per received stream event.
  - Every reset path cancels the timer and the backfill: stream start, `_reconnected`, unsubscribe, `reconnect_bar_streams` and disconnect. A cancelled hold rolls the watermark back to the barrier, so the new connection's seed replays the parked bars.
  - A session break of at most 3 periods looks like a hole on bar types of 20 min or more (1-HOUR across CME's daily break: 1 period): one REST read per break per such bar type, `[BAR-BACKFILL-SKIP]`. Nothing is parked there, because the next bar closes after the read. The hold delays a later bar only on 1-3 minute bar types after a real hole (the design's cost).

### Order groups

- **OCO:** All orders have `ContingencyType.OCO` -> submitted as `"Type": "OCO"`
- **Bracket:** One OTO + two or more OCO legs -> submitted as `"Type": "BRK"`
- Both submitted atomically to `POST /orderexecution/ordergroups`

## Testing

Tests use a `MockTradeStationHttpClient` (in `tests/mock_http_client.py`) that returns fixture data from `tests/resources/*.json`. Test stubs and factory helpers are in `tests/test_kit.py`.

For offline runs, deselect `tests/test_http_client.py::test_http_error_handling_401`. That test mocks the GET, but a 401 now triggers a forced OAuth refresh and its POST is unmocked. The dedicated `tests/test_auth_401_4107.py` tests exercise the refresh behavior with mocks.

Core dependencies for the adapter: `nautilus_trader >= 1.200`, `httpx >= 0.27`, `pandas`.

> **Test interpreter:** run `python3 -m pytest` with `/usr/bin/python3` and the `.[dev]` extras. OpenAPI-spec tests need the sibling strategies checkout. The consumer's NautilusTrader venv has a different httpx environment that has failed `tests/test_streaming.py::TestAuthErrorRefresh`.

## Observability (June 2026)

Structured, greppable log lines aid post-incident reconstruction:
- **`[ORDER-SUBMIT]`** — emitted by `execution._submit_order` for every order we submit, carrying the order attribution (`client_order_id`, `strategy_id`, `instrument_id`, side, type, `tags`, `ts_order_id`) from `_attribution.order_attribution`. TradeStation has no round-tripping tag field, so attribution is kept on our side.
- **`[RECON-SHADOW]`** (observe-only) — emitted by `generate_order_status_reports` for any broker order absent from `_ts_order_id_to_client_order_id` **and** the NT cache: the "adopted/external order" gap where `_check_order_statuses` (the §95 safety poll) double-skips, so a dropped fill is invisible. This **measures** the gap (it does not fix it — no map registration, no behavior change); a later phase uses the soak data to close it.
- **Fast-fill probe and reconnect lever (§268, 2026-11):** `fast_fill_probe_secs` (exec config, default 5.0, 0 = off) schedules a one-shot probe per accepted single MARKET order, streaming mode only (polling mode already reads every 5 s). If the order stream has not delivered the outcome by then, one `get_orders_by_id` read follows. A fill/terminal status found there is booked with `fill-source=fast-probe` (the label in the fill log line, next to `sse`/poll). `[ORDER-STREAM-SILENT]` (WARNING, text byte-stable) means the probe saw a fill/terminal status the stream never delivered; it is followed by one catch-up poll and one forced order-stream reconnect (at most one per 60 s). `[FAST-PROBE]` (WARNING) covers: read failed / order not found / no active stream to reconnect / stream delivered the status but it was not processed (retried via the probe, no reconnect); a probe's own processing failure is logged `[FAST-PROBE] ... processing failed` (ERROR), no SILENT, no reconnect. No probe is scheduled while a disconnect is under way (`_disconnecting`). `TradeStationStreamClient.request_reconnect(kind="orders") -> bool` is the lever: True only when a connection of the account order stream was armed and not already asked; it logs `[STREAM-RECONNECT-REQUESTED]` when the stream drops, the normal reconnect path follows (no delay, `{"_reconnected": True}` sentinel); never raises, a cancel of the consumer still ends the stream. The order map is persisted once per OCO group via `json.dumps` (§268 B3).
- **TradeStation API spec alignment (strategies LESSONS §207, 2026-10-16):**
  - `[BAR-CLOSE-FALLBACK]` (INFO) — a bar emitted on the next bar's first update because no `BarStatus` Closed came for it.
  - `[BAR-GAP-REPLAY]` (INFO) — a closed bar replayed from a stream reconnect seed (it closed while the stream was down); counted as `gap_recovery` by the strategies' `bar_stream_latency_report.py`. Polling never tags. The line ends with ` IsRealtime=<value>` (§260).
  - `[BAR-LATE] {bar_type} ts=<end> IsRealtime=True|False|None lag_s=<s.mmm> batch=i/n` (INFO, §260) — a late intraday stream bar (Closed with `IsRealtime` False, or closed more than step + 10 s after its end; `None` = TradeStation omitted the field). Late bars are held at most 0.5 s (a fixed deadline from the first one) so one reconnect batch goes out together, oldest first; an on-time bar, a forming event, a reset or a stop flushes the batch at once, and an on-time bar is never held. Just before NT gets each bar it is tagged in `bar_tags` (`lookup(bar.bar_type, bar.ts_event) -> BarTag | None`, `API = 1`, 64 per bar type): every bar of a batch except the newest is `superseded=True`, and every bar is when the flush is made by a newer bar of the same type emitted right after it — an on-time Closed bar or a `[BAR-RELEASE]` (it is the newest; only the newest bar of a burst may place entries). An on-time emission drops any stale tag of its own (bar type, ts). A batch split by the 0.5 s deadline or the 64-bar cap leaves the first part's newest bar unsuperseded; reconnect seeds arrive within milliseconds and hold ≤ 10 bars, so this is practically unreachable. Polling, DAY bars and on-time bars are never tagged (a reader treats None as not late). Emitted bars and their order are unchanged. `[BAR-LATE-ERROR]` (ERROR): a tag/timer/emit failure in that path; the bar still goes out.
  - `[STREAM-GOAWAY]` (WARNING) — the server announced shutdown (`{"Error":"GoAway"}` market data, `{"StreamStatus":"GoAway"}` brokerage); reconnect at once, or after the max delay if the connection was < 30 s old.
  - `[STREAM-ERROR]` (ERROR) — an in-band stream error (`BadRequest`, `DualLogon`, `Forbidden`, `Failed`...; except `Failed: No data available.`, a closed market's idle stream, which logs `[STREAM-STATUS] ... (market closed or contract not traded yet)` at INFO — during market hours only a listed, never-traded contract (ESZ28) gives it; strategies LESSONS §210); the next reconnect waits the max delay so two logons cannot loop. `[STREAM-STATUS]` logs `EndSnapshot` (DEBUG) and other statuses. A quote's own per-symbol `Error` (it carries `Symbol`) is data, never control.
  - `[ORDERS-PAGE-CAP]` (ERROR) — `/orders` still paging after 20 pages of 600; the list is truncated. `get_orders` always pages (`pageSize`/`nextToken`); single-order reads use `get_orders_by_id` (`GET /orders/{ids}`, HTTP 404 = none found).
  - `[GROUP-PARTIAL]` (ERROR) — a group POST where only some legs landed: the landed ids are cancelled at the broker and every leg is rejected in NT (no strategy submits brackets as of 2026-10-16). The ERROR carries the raw response body (`OrderGroupPartialException.body`, truncated, `json.dumps(..., default=str)` like every log-formatting `json.dumps` in `execution.py`, so a log line can never stop the cancel or an `[ORDER-SUBMIT]` accept) and every leg is rejected, cached or not (§210). Since 2026-11-11 (OPEN_POINTS 4.109) it also fires when a 200 answer has extra, odd or non-string entries in `Orders`: success needs exactly one dict entry with a string `OrderID` per leg.
  - `[SUBMIT-AMBIGUOUS]` (ERROR) — a submit failed after the POST was sent (read timeout, dropped connection, duplicate-confirm report): the order may be live; it is still rejected in NT, with a reject reason that starts with `SUBMIT_AMBIGUOUS_REASON_PREFIX` (`"SUBMIT-AMBIGUOUS: "` + exception type + message; single orders and group legs). Byte-stable: the strategies runner never resends a close rejected that way (strategies LESSONS §235). Since 2026-11-11 (4.109) also after HTTP 200: an unreadable/null body, a missing or non-string `OrderID`, or a group answer that is not one `OrderID` per leg or names no leg and no error (`OrderResponseAmbiguousException`). A non-200 / 5xx stays a plain reject.
  - `[ORDER-BODY-ERROR]` (WARNING) — a replace/cancel answered HTTP 200 with an `Error`. Since 2026-11-11 (4.143) a replace logs it and then raises `ReplaceBodyErrorException`; `_modify_order` routes it to the §241 ambiguous amend, so a broker read decides `OrderUpdated` vs `OrderModifyRejected` (NT never claims an amend the broker refused). Cancel stays observe-only.
  - **Late bars (`bar_release_mode`, plan 2026-10-23)** — formats are parsed by the strategies' `bar_release_shadow_report.py` / `bar_stream_latency_report.py`; keep them byte-stable:
    - `[BAR-SNAPSHOT] {bar_type} ts=<end> closed_lag_s=<s.mmm> eq0=… eq2=… eq10=… eq30=… vol_closed=<V> vol10=<V|None>` (DEBUG, shadow+on, per realtime Closed emitted). `eqN` = the last non-Closed update at or before end + N s equals the Closed OHLCV; `None` = no update by then.
    - `[BAR-RELEASE-SHADOW] {bar_type} would emit ts=<end> O/H/L/C/V=o/h/l/c/v` (INFO, once per bar).
    - `[BAR-RELEASE] {bar_type} ts=<end>: no Closed event by end + 10 s - emitted as it stood O/H/L/C/V=…` (INFO, mode on).
    - `[BAR-RELEASE-DIVERGED] {bar_type} ts=<end> snapshot=o/h/l/c/v closed=o/h/l/c/v rest_eq_snapshot=True|False|open|missing|error|cancelled rest=o/h/l/c/v|None` (INFO): a released bar (or shadow candidate) whose later Closed differs. Exactly one line, after one REST read at end + 120 s; `True` = TradeStation merged the next period into the stream's Closed.
    - `[BAR-BACKFILL-SHADOW] {bar_type} delay_s=<actual s after missing_end> missing=[ts,…] status=[Closed|Open|absent,…] history_has=[ts,…] vol=[V,…]` (INFO, one per poll).
    - `[BAR-BACKFILL] {bar_type} ts=<end>: never sent by the stream - emitted from REST history O/H/L/C/V=…` (INFO, mode on).
    - `[BAR-BACKFILL-SKIP] {bar_type} ts=<end>: no history bar (no trades)` or `…: history bar still Open after the last read` (INFO).
    - `[BAR-BACKFILL-FAILED] {bar_type} missing=[…]: <error>` (WARNING): the parked bars are still released, and the period is not retried.
    - `[BAR-BACKFILL-CANCELLED] {bar_type} missing=[ts,…] reason=reset` (INFO, shadow+on): a reset path cancelled a backfill still in flight (nothing else is logged for that episode).
    - `[BAR-RELEASE-ERROR] {bar_type} <step> failed: <error>` (ERROR): a release/backfill/snapshot/divergence helper raised in `_emit_gated`; the bar is still emitted as in mode off, and the stream continues.
  - `[BAR-PARSE-SKIP]` (WARNING) — a bar event that does not parse is not fed to the `BarCloseGate`, so it cannot consume the watermark (§210).
  - A bar request (`_request_bars`) is always answered — with `[]` when the instrument or the history is missing — so a requester's callback always fires; the strategies runner's `[WARMUP-HOLD]` relies on it (§210).
  - `[HIST-RETRY]` (WARNING) — `TradeStationHistoricalClient.get_bars` (warm-up history only; never bar polling, never an order call) retries a failed request on a transient failure only (`httpx.TransportError`/`TimeoutException`, HTTP 5xx via `GetBarsFailedException.status_code`): 3 attempts, backoff 1 s then 3 s; line `[HIST-RETRY] {bar_type} attempt {n}/3 after {error}`, `n` = the attempt about to run. HTTP 4xx (incl. a 429 `_request` gave up on) and parse errors fail at once, and so does any failure once the shared HTTP client is closed (`TradeStationHttpClient.is_closed`, checked after the failure and again after the backoff): a node shutdown closes it under an in-flight GET (`ReadError('')`, 6 of the 7 kept-log history failures), so a shutdown logs only the ERROR below, never `[HIST-RETRY]`. The final failure keeps `Historical bar request failed for {bar_type}: {e}` (ERROR) and answers `[]`. Worst case ~94 s (3 x 30 s timeouts + 4 s; not a hard ceiling, see the docstring). `get_bars` raises `GetBarsFailedException` with the old message text (`TradeStation get bars failed: HTTP <code>`) (strategies LESSONS §210 addendum, 2026-10-19).
- **Read side: "HTTP 200 ≠ data" (strategies LESSONS §217, 2026-10-19).** TS answers an outage on a READ with HTTP 200, an account-level `Errors` entry and no container (`{"Errors":[{"AccountID":..,"Error":"ServiceUnavailable"}]}` on `GET /orders`). The adapter returned `[]`, and the agent's invariant check called all 9 positions NAKED. Every read (`get_orders` (each page), `get_positions`, `get_balances`, `get_orders_by_id`, `get_quotes`) now goes through `TradeStationHttpClient._read` and `_check_read_body`:
  - A missing or null container (even if every `Errors` entry is scoped; deliberately conservative), a non-dict / JSON-null / unparseable body, an unscoped `Errors` entry (even next to partial data), or HTTP 5xx is a failed read.
  - A failed read is retried 3 attempts in total (`_READ_RETRY_DELAYS` 0.5 s, 1.0 s). Each failed attempt logs `[TS-READ-RETRY]` (WARNING, with the TS error text); exhaustion logs `[TS-READ-FAILED]` (ERROR) and raises `BrokerReadError(endpoint, errors)`, exported at the package top level.
  - `{"Orders": []}` with no `Errors` is a genuine empty and stays `[]`.
  - Scoping (same rule as the runner's `_sync_ts_get_json`): list reads (`get_orders`, `get_positions`, `get_balances`) fail on ANY `Errors` entry, even one carrying `OrderID`/`Symbol` (a scoped error there means that item is missing from the list). `get_orders_by_id`: only `Error` NotFound with a non-empty `OrderID` is scoped; any other entry raises (the order's state is unknown, not absent; HTTP 404 still means none found). `get_quotes` / `get_bars`: an entry with a non-empty `Symbol` is scoped (e.g. `{"Symbol":"XYZ","Error":"InvalidSymbol"}` beside good quotes).
  - 4xx and transport exceptions are not retried (`_request` already retries 429). **Writes (POST/PUT/DELETE) are never retried** (§37/§207), except ONE resend after an HTTP 401 with a fresh token (4.107: TS refuses before processing; the resend reuses the OrderConfirmID). `get_symbol_details` keeps its §146 behaviour.
  - A mid-pagination failure retries that page with the same `nextToken`, then raises; it never returns a truncated list.
  - Never turn a read exception back into "flat / no orders" in a caller.
  - `get_bars` is the exception to the retry: on a non-200 it raises `GetBarsFailedException(status_code)` (§210 addendum), and on HTTP 200 it runs `_check_read_body` (container `Bars`, `Symbol`-scoped) and raises `BrokerReadError` (WARNING `[TS-READ-FAILED] ... (get_bars: not retried here)`). It never does the §217 retry: the warm-up history layer `[HIST-RETRY]` is the only retrier for bars, so nothing retries 3x3. That layer treats `BrokerReadError` as permanent: one ERROR `Historical bar request failed for ...`, then `[]`. Bar polling backs off 5 s.
  - Log tags in `execution.py`: `[INFLIGHT-QUERY-READ-FAILED]` and `[ORDER-STATUS-READ-FAILED]` (M10: read failed means the state is unknown, not "not found"; still None). `[RECON-REPORT-READ-FAILED]` (L4): `generate_*_reports` still return `[]` to NT on a failed read, so **never enable `open_check_interval_secs` or reconnect mass-status** while that holds: NT would infer flattening fills.

## Hard maximum order quantity (strategies OPEN_POINTS 4.110)

- `order_limits.py` (pure): `MAX_ORDER_QTY_CAP` (capability marker the strategies live gate checks; also in `execution`), `ORDER_QTY_CAP_REASON_PREFIX = "ORDER-QTY-CAP: "` (byte-stable reject-reason prefix, never `SUBMIT-AMBIGUOUS`), `OrderQtyLimits` (`build(by_strategy, ceiling)`, `sized_for(id)` = n, `cap_for(id)` = the largest quantity of ONE non-reduce_only order = `REVERSAL_FACTOR` (2) x n, lowered by the optional ceiling), `parse_ceiling`, `OrderQtyCapRejected(OrderRejectedException)`.
- The limit is per strategy and automatic: {strategy id: contracts the runner sized it with}, installed AFTER the strategies are registered (their ids exist only then) with `TradeStationExecutionClient.set_order_qty_limits(by_strategy, ceiling)` (also on the HTTP client); the exec config fields `max_order_qty` / `max_order_qty_by_strategy` do the same at construction. A strategy missing from the map (and an HTTP call with no strategy) gets the backstop = the largest n. `max_order_qty` is an OPTIONAL extra ceiling (0 = none). Nothing configured = off (plain adapter users).
- `_submit_order` / `_submit_order_group` refuse a non-reduce_only order of more than 2 x n: a reversal flip (2n) is never refused (no netting against the NT position, which can be partial/EXTERNAL at restart), a gross sizing bug is. `[ORDER-QTY-CAP]` ERROR, REJECTED (never denied), nothing sent; a group rejects every leg (a bracket child is exempt unless larger than its parent). `reduce_only` orders are never refused (`[ORDER-QTY-CAP-EXIT]` WARNING above the limit). `_modify_order` rejects a quantity increase over the limit before the PUT.
- HTTP backstop: `TradeStationHttpClient.set_order_qty_limits`; `place_order` / `place_order_group` / `replace_order` take `qty_checked` (the exec client already decided) and `closes_position_qty` (a close is bounded by the broker position it closes, never chunked; over the limit only warns `[ORDER-QTY-CAP-CLOSE]`). Cancels are untouched. No I/O on any of these paths.

## Known Constraints

- `60-MINUTE` bar spec is invalid in NautilusTrader -- use `1-HOUR`
- TradeStation rejects FOK orders -- use `TimeInForce.DAY`
- `reduce_only` is silently ignored (no broker-side effect)
- The order map is shared by both nodes, so the fill poll also sees the OTHER node's orders as "not found in cache": a non-fill status (not FLL/FLP) of an order whose order-map group tag names the other node is logged at DEBUG (`_other_node_group`, 4.198 / strategies LESSONS §316); own, untagged and FLL/FLP lines keep the WARNING and the uncached-fill hand-over.
- Fills carry the EXECUTED qty (`Legs[*].ExecQuantity` summed, as a delta vs `order.filled_qty`) and ONE price resolver for SSE/poll/FLP/in-flight: AveragePrice/FilledPrice, `Legs[0].ExecutionPrice`, then the order's own stop/limit price (WARNING `[FILL-PRICE-FALLBACK]`); all missing -> ERROR `[FILL-NO-PRICE]`, `_order_last_status` not advanced (next poll retries), an FLP does not cancel its remainder, the in-flight report returns None. Status reports use `ClosedDateTime` for `ts_last`.
- Amend recovery (§212, reworked by strategies LESSONS §241, 2026-10-27). The amend record is `(trigger_price, price)` plus an `_AmendMeta` (send time, failure time, previous prices, read counters). A LIMIT modify used to store None and was always rejected (fixed in §212).
  - **Recording:** `_modify_order` counts PUTs in flight per client order id (`_modify_inflight`). It records the amend only when the PUT fails ambiguously: a 5xx, a timeout or another exception raised after the PUT was sent. A 200 or a 4xx clears any pending amend of the order. A local exception before the PUT is sent (e.g. `_convert_order_type`) is rejected at once like a 4xx (reason `local error: …`), no amend recorded.
  - **What the recovery ignores:** an order with a PUT in flight is never recovered (the safety poll and the in-flight query skip it). An NT in-flight query during a PUT gets no report (`[INFLIGHT-QUERY] … modify PUT in flight`). A broker read that started before the failure never counts.
  - **Each broker read is classified** against the amend, then decided by the pure `_decide_amend`: new (TS shows EVERY requested price: StopPrice for the trigger, LimitPrice for the limit, both for STOP_LIMIT) means OrderUpdated; old (every previous price) means wait; neither (incl. a STOP_LIMIT with one field moved) means one WARNING `[MODIFY-UNKNOWN]` and keep pending.
  - **Four constants:** `_MODIFY_OLD_READS_TO_REJECT = 2`, `_MODIFY_REJECT_MIN_AGE_S = 20.0`, `_MODIFY_RECOVERY_DEADLINE_S = 60.0`, `_MODIFY_HARD_DEADLINE_S = 90.0`.
  - **Reject:** `OrderModifyRejected` (`reason` starts `modify recovery:`) after 2 consecutive non-overlapping old reads and 20 s since the failure.
  - **Deadline:** fires at `since_send >= 60 and (now - stamp >= 20 or since_send >= 90)`: not before max(sent + 60, failure + 20), never later than sent + 90. At the deadline, old means reject and neither means OrderUpdated with the broker's actual prices (ERROR `[MODIFY-UNKNOWN] … deadline`). An unusable broker price at the deadline is a reject with reason `modify recovery: outcome unknown at deadline, broker price unusable (…)` plus the same ERROR tag.
  - **Why a deadline:** NT's in-flight resolver queries a PENDING_UPDATE order about every 6 s and fabricates `OrderCanceled` after `inflight_check_retries` (runner: 20, about 126 s). Every decision is kept before that.
  - **Logs:** every outcome logs `[MODIFY-RECOVERY]` with broker vs requested vs previous prices. The text "5xx recovery" no longer exists.
- Event stamps use `ClosedDateTime`, else now (F3). FLP is terminal: fill for the delta, then OrderCanceled for the remainder (`[FLP-TERMINAL]`); FLP without a qty stays `[FLP-NO-QTY]` (runner pending path). FPR is only tracked: `[PARTIAL-FILL]` WARNING once, `partial_orders()` -> {coid: (exec_qty, since_ns)}, no NT event; cleared on any terminal status.
- F4: `generate_order_status_report` for an own cached order reads the broker (`_inflight_status_report`): open/held codes -> ACCEPTED, FLL -> FILLED, FLP -> PARTIALLY_FILLED, REJ -> REJECTED, CAN/OUT/EXP -> CANCELED/EXPIRED only if `_cancel_was_requested(coid)` (cancel attempts + §111 registry), else ACCEPTED + `[CANCEL-MISMATCH]`; broker read failure or order absent -> None (NT retries; runner sets `inflight_check_retries=20`).
- `DON` ('Queued', Open category) is a session pause for every time-in-force, never a cancel (§149)
- `[UNCACHED-FILL]` WARNING = a mapped TS order filled but NT's cache has no order (placed before a node restart — startup reconciliation rebuilds 0 orders), so the strategy never sees that fill; HEAL CASE-A / PERIODIC-RECON must reconcile it. Fills whose `ClosedDateTime` predates this adapter instance (already delivered by the previous process) log at INFO only (40b9a55). A fill inside the downtime band (last-alive − 60 s .. instance start) is still `delivered` (INFO `... fill predates this session — already delivered by the previous process (delivered list)`, no runner callback) when the previous process of THIS group listed it in `_meta.delivered[group]` = `{ts_id: qty}`: written ONLY by the forced clean-stop stamp (`_stamp_alive(force=True)` in `_disconnect`) from `_delivered_fills` (every emitted fill, plus an FLL found `already_applied` via in-flight reconciliation; FIFO 2000), only ids whose NT order shows `filled_qty >= qty`, newest 500; a periodic stamp removes the own group's list; a list failure writes none (WARNING). `_load_order_map` reads it into `_previous_delivered` before the first stamp. Stays loud: id not listed, partial grew (listed qty < ExecQuantity sum), crash/SIGKILL (no list), old process (no key), the other group's list. `classify_uncached_fill(..., delivered_prev=False)` (checked after `live`); `_handle_uncached_fill` reads `_previous_delivered` via getattr (fake clients: loud). Incident 2026-11-17 03:45Z (fill 9 s before a planned restart -> false `downtime`).
- Options: instrument loading works, but order submission is not implemented
- TradeStation uses SSE (not WebSocket) for streaming
- Instruments should be pre-loaded via `instrument_ids` config for reliable subscriptions

## Order status categories (§149)

- Source of truth: `tradestation_nt_community/common/order_status.py`, copied verbatim from the TS OpenAPI spec (never import status sets from elsewhere).
- Four categories: Open (incl. ACK, DON, UCN, LAT, BRO), Canceled, Rejected, Filled.
- Held (no NT event; `[TS-STATUS-WATCH]`, then `[TS-STATUS-RECHECK]` for WATCH codes): Open-category codes (incl. DON, UCN, LAT, BRO, RJC), plus the Canceled-category WATCH codes TSC/SCN/RJR/UCH (R24: held, assume live), plus FLP and unknown codes. Orders whose NT status is PENDING_CANCEL are NOT watched (R25: our own cancel is in flight; the UCN echo is expected).
- Acted on as cancels immediately: the remaining Canceled-category codes (CAN, EXP, OUT). The held TSC/SCN/RJR/UCH are closed only by the recheck: when the broker then shows a terminal Canceled status and the NT order is still open, it emits `generate_order_canceled` and registers `_register_cancel_verify(requested=False)` (never re-cancelled); the verdict gains ` - NT order closed`. A broker order with no Status gives `broker status=UNKNOWN -> no Status reported at broker` (§150). The old adapter never logged these codes, so their real frequency is unknown.
- `parse_order_status` also feeds NT reconciliation reports (mass status, in-flight check): Open, unknown and TSC/SCN/RJR/UCH codes map to ACCEPTED (assume live, agreeing with the live paths); other Canceled codes (CAN, OUT) to CANCELED, EXP to EXPIRED.
- UCN = Cancel Sent (Open) -- never a cancel. DON = Queued (Open) -- a pause for every TIF.
- `CSN` (deprecated spec code, "Cancel Sent") is treated exactly like UCN (open, WATCH, CANCEL_PENDING, not CANCELLABLE). `UPD` in `common/enums.py` is not a spec code and is unused. The SSE and poll paths share one status tail, `_apply_status_tail`; `_watch_status` logs `[TS-STATUS-WATCH]` once per parked order. EXP stays a cancel event: the adapter has no `generate_order_expired` path. `_is_own_cached_order` also resolves via `cache.client_order_id(VenueOrderId)` when the ts->coid mapping is missing. `tests/test_order_status.py` checks the sets against the real OpenAPI JSON (`TS_OPENAPI_SPEC` or the sibling strategies repo; skipped if absent).
- `CANCEL_PENDING = {UCN, CSN, LAT}` (`common/order_status.py`): a cancel is already in flight or too late; never re-cancel, never treat as gone. Used by `_verify_pending_cancels`.
- §111 re-cancel spacing is in seconds, independent of the status poll interval (attempt n+1 not before 120/180/240 s, counted before the await). `CANCEL_VERIFY_SPACING_S` is a cross-repo capability marker read by the runner (`_build_exec_client_config`): renaming/removing it silently drops the runner back to a 60 s poll.
- §111 re-cancels only cancels we requested; an unrequested cancel still live at the broker logs `[CANCEL-MISMATCH]` (ERROR) and is not re-cancelled.
- Log tags: `[TS-STATUS-WATCH]`, `[TS-STATUS-RECHECK]` (5-min broker recheck), `[CANCEL-MISMATCH]`, `[CANCEL-STUCK]` (ERROR once per order: a cancel we requested still UCN/LAT after 600 s; never re-cancelled, §150), `[FILL-AFTER-CANCEL]` (broker fill on an order NT closed as CANCELED/EXPIRED; observe-only), `[CANCEL-AFTER-ACK]` (see below).
- Cancel before the ack (strategies LESSONS §166): `_cancel_order` with no TS id still emits `OrderCancelRejected` ("not acknowledged"), and queues the request (`_cancel_after_ack_coids`, bounded 500). Right after `_submit_order` / `_submit_order_group` maps the TS id and emits `OrderAccepted`, `_cancel_after_ack` sends the cancel, registered via `_note_cancel_requested` (F4/§111: the CAN is ours). A failed submit forgets it; "Not an open order" (OCO sibling already gone) is INFO; any other failure is ERROR "cancel it manually". Before this, the order lived on at the broker (fc_5_699 #974504866, 2026-10-12, 8 min). Residual: a fill between ack and cancel. `ExitSiblingsMixin` hosts also cancel on accept, so those orders get two cancels; the second is benign. `[FILL-AFTER-ACK-CANCEL]` (ERROR, observe-only): a fill on an order `_cancel_after_ack` cancelled (`_cancel_after_ack_sent`, bounded 500) - the residual race; the fill is still emitted. Soak count decides whether park+flatten (§166 plan A step 2) is built.
- Do not add status sets elsewhere -- import `common/order_status`.
- Uncached fills and v3 order shape (strategies LESSONS §151/§153): `set_uncached_fill_callback` hands every uncached FLL/FLP (kind live/downtime/unknown) to the runner via `loop.call_soon` (callback must not block the loop); with a callback registered a tag mismatch is handed to the runner (`tag_mismatch` in the payload, timed by this node's own alive stamp); `delivered_other` only without a callback (§233); legacy group-less order-map entries are stamped when seen in the own NT cache. The parser reads the TS v3 order shape (`Legs[]`), and `_is_own_cached_order` + `filter_unclaimed_external_orders` keep EXTERNAL orders out of NT reconciliation.


**2026-11-11 batch (OPEN_POINTS 4.87, 4.95, 4.96):** reads refresh the token at ≤ 7 min left (writes at 5 min), so the 30 s status poll refreshes before an order POST pays for it; `_persist_order_map` prunes entries older than 7 days on save (keeps `_meta`, group tags, ids still working or named by a POR exit id; never writes back a pruned id); `_request` parses `X-RateLimit-*` tolerantly, caps every rate-limit sleep at `_retry_delay_max_s`, and `[STATUS-POLL]` prints remaining/limit/reset with their age.
