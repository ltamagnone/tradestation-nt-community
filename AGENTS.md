# AGENTS.md: tradestation-nt-community

Guide for Codex (GPT) and other agents working in this checkout. `CLAUDE.md` is the long reference
(Claude Code) and `README.md` the public description. The workspace rules live in
`my-nautilus-strategies/docs/OPERATOR_RULES.md` (sibling checkout), read it and
`my-nautilus-strategies/AGENTS.md` first.

## PRODUCTION: read first

This adapter sends the orders of the **REAL TradeStation futures account (~20K USD) since
2026-11-29**. A wrong order loses real money.

- **Weekend-only changes.** Code reaches the main checkout (`/home/claude/git/tradestation-nt-community`)
  only on Saturday or Sunday with the operator's OK, followed by a re-arm of
  `my-nautilus-strategies/config/live_armed.yaml` (it names this repo's HEAD) and a node restart. On
  weekdays use a worktree and never commit, fast-forward, reset, checkout or stash in the main
  checkout. Deploy order: agent, strategies, adapter.
- **Independent review by a different model before push** for `execution.py`, `order_limits.py`,
  `http/`, `streaming/`, and anything that changes what is sent to or read from the broker.
- Never call the live API from a test or worktree. Never print or commit credentials; OAuth values
  come from `~/.config/nautilus/tradestation.yaml` or `TRADESTATION_*` env vars of the node, never
  exported in a shell. Tests use `MockTradeStationHttpClient` and `tests/resources/*.json`.
- Git: stage explicit paths, no `git commit -a`, `git add -A` or `git stash`. Another session may share
  the checkout, check `git status` first.

## Commands

```bash
pip install -e ".[dev]"                       # Python 3.11+, hatchling, pytest asyncio_mode=auto
# system Python with the dev extras (the trading venv's httpx has broken streaming tests)
python3 -m pytest tests/ -q --deselect tests/test_http_client.py::test_http_error_handling_401
python3 -m pytest tests/test_parsing.py -v    # one file
ruff check tradestation_nt_community/ tests/ && ruff format --check tradestation_nt_community/ tests/
```

The deselected test leaves the forced OAuth refresh POST unmocked (`tests/test_auth_401_4107.py`
covers the refresh). OpenAPI-spec tests need the sibling strategies checkout. There is no CI, hook or
Makefile, so run tests and ruff (line length 100, py311) yourself before reporting done.

## Contract with the rest of the system

- Imported as `tradestation_nt_community`, never `nautilus_trader.adapters.tradestation`.
- Strategies use only NautilusTrader's abstract `Strategy` API. Adapter changes must not require
  strategy changes, and the public exceptions are exported from the top-level package.
- Every `_subscribe_*` / `_unsubscribe_*` / `_request_*` override in `data.py` takes its NT message
  object, never raw field values.

## Broker facts that bite

- **HTTP 200 is not success.** The rejection is in the body (`Orders[i].Error` or top-level `Errors`).
  The same holds for reads: a 200 with an `Errors` body is a failed read (`BrokerReadError`); callers
  treat it as unknown, never as flat, empty or cancelled.
- Every order carries a 22-char `OrderConfirmID`. There is no 5xx retry (only 429, and one resend
  after a 401 with a fresh token). A submit lost after the POST is `SUBMIT-AMBIGUOUS`: it may be live.
- TradeStation rejects FOK (use DAY), silently ignores `reduce_only`, and `60-MINUTE` is invalid in
  NautilusTrader (use `1-HOUR`). `DON` ("Queued") is a session pause, never a cancel. `UCN` is
  "cancel sent", not cancelled. Streaming is SSE, with a catch-up after every reconnect.
- Hard cap: a non-reduce-only order may be at most 2 x the strategy's sized quantity (`order_limits.py`,
  strategies OPEN_POINTS 4.110). A reversal (2n) is allowed, a gross sizing bug is refused.
- A group submit where only some legs landed cancels the landed legs (`OrderGroupPartialException`).
  Amend recovery uses a broker read and fixed deadlines (`_MODIFY_*` constants). Do not shorten them.
- Prices must sit on the instrument's tick grid. Options load but cannot be ordered.
- Keep log markers byte-stable (`[SUBMIT-AMBIGUOUS]`, `[MODIFY-RECOVERY]`, `[BAR-BACKFILL]`, ...):
  the strategies' diagnostics and review proofs grep them.

## Docs

`CLAUDE.md` (architecture, data-client modes, observability markers, constraints), `README.md`,
`SECURITY_REVIEW.md`, and in the strategies checkout `docs/ADAPTER_LESSONS.md`, `docs/LESSONS_LEARNED.md`,
`docs/OPEN_POINTS.md`. Keep existing `§` and point numbers. For a Claude-Codex handoff record the
checkout, branch and HEAD, files changed, checks with results, and open decisions.
