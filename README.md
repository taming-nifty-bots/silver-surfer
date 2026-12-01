# Silver Surfer

The paper implementation uses separate morning and evening signal and executor
jobs, with separate signal and executor images and shared Mongo collections.
Morning jobs start at 08:58 IST;
evening jobs start at 16:58 IST, subject to the MCX calendar. Morning entries
end at 16:55, when any open morning position is force-exited. After a session's
trade is closed, its jobs stop. If a morning position remains open
at 17:00, the evening executor waits one minute and then retries its exit.
Evening entries are permitted no later than 22:50:00 IST; any open evening
position is force-exited starting at 23:10 IST. Quote or service failures
can delay the simulated fill, so the executor continues retrying and alerts.
The prior 23:00-cutoff replay does not validate these changed evening rules.
Signal publication and executor startup were verified for the earlier
single-day deployment; a completed paper trade, scheduled restart and
real-world recovery remain unverified.
Setting `live_trading` to `true` places real Dhan MCX orders instead of
paper fills; `false` keeps the executor on simulated fills as before, and any
other value fails at startup. A live trade occupies the session slot from the
moment its entry order is submitted (`pending`), through `active`, to
`closing` while its exit order is in flight, until `closed`; `aborted` marks
a zero-fill entry that still consumed the session. Live orders go through
Dhan's `MCX_COMM`/`MARGIN` depth-based pricing (`best_price_first`, no spread
check) for both entry and exit, on either side; tamingnifty's BUY-only
price-cap/deadline escalation is not used, so a live order can fill at a
worse price than the last quote with no cancel-and-retry ceiling. Entry and
exit orders are correlation-ID keyed and idempotent: a crash between
submitting and recording the broker's response is recovered from Dhan rather
than resubmitted. A partially filled entry is flattened immediately at the
actual filled quantity; an exit order must fill in full or it is left for
reconciliation rather than quietly accepted. Order intents and fills are kept
in `Bots.orders_silver_surfer_<user>`, with execution-quote audit entries in
the paired `Bots.order_quotes_silver_surfer_<user>` collection, alongside the
existing `Bots.silver_surfer_<user>` trade documents.
Each executor requires the `quantity` environment variable, a positive whole
number of contract units and a multiple of the Dhan lot size. Set it to `1`
for the current one-lot forward test. A position retains its entry quantity
for exit and accounting even if the configured quantity later changes.
Paper accounting currently requires the Silver Micro contract lot size to be
one unit and rejects an unexpected contract lot size.
The first session minute (09:00 / 17:00) waits for its first completed candle;
no entry is possible yet. Per the November30 owner revision, delayed OHLC
does not raise a freshness error or stop chart/exit evaluation. Candle API
responses that are behind emit an informational notice with the last observed
and completed OHLC times, expected completed time and the latest five received
OHLC rows (or fewer if the response has fewer rows). Fresh responses do not
send snapshots. A returned unfinished candle is identified as potentially
included; it is not used as a completed chart candle. Signal notices occur
per delayed API call; executor notices are limited to one per minute, with
additional same-minute notices printed to console.
The existing newly completed Renko-brick entry condition is retained; an old
entry signal is not replayed. Open-position evaluation refreshes delayed
signals from the candle API and uses the available observed data, without
an OHLC-age gate. Unobserved moves cannot be reconstructed. Future signals,
contract mismatches, invalid data and insufficient chart history still fail
explicitly. Forced exits remain independent of signal freshness. Recovery
requires an actual signal/order check and any required P&L mark to succeed.
Daily contract and session signals reuse fixed document IDs in
`Bots.supertrend`, alongside Interceptor's signals. Open and closed paper
trades use `Bots.silver_surfer_<user>`; this collection contains only trades.
Trade documents follow Interceptor's common identifiers, strategy, broker,
simulation, quantity, signal and date/time fields. Silver keeps `side`,
`entry_price` and `exit_price` for futures and retains its paper quote and
recovery details; option-specific fields do not apply.
While a trade is open, `running_pnl`, `max_pnl_reached` and `min_pnl_reached`
are gross estimates based on commodity LTP, not executable bid/ask or net
P&L. `last_mark` records the mark time. `pnl_tracking_since` identifies when
extrema tracking began; older untracked periods cannot be reconstructed.
`net_pnl` is null until closure; then `pnl` is gross and `net_pnl` deducts
estimated itemized charges.
The MCX calendar remains shared in `Bots.exchange_calendars`.

`strategy.py` contains the calendar, contract selection, Renko rules, signal
construction and recovery helpers. `signal/signal_job.py` publishes the contract
lock and independently rebuilt session signals. `executor/executor.py` handles quotes, paper
trades, recovery and configured quantity. Entry and exit are recorded in the
same trade document. A failed exit quote leaves the signal checkpoint
unchanged so the exit can be reconstructed when fresh candles and signals are
available. If the signal is unavailable, the executor alerts and reconstructs
it from available candles instead. Forced exits retry without a signal.
Each job has its own Dockerfile. Both images include `strategy.py`; the signal
image also includes `executor.py` because the signal job imports its trade-state
and session helpers. Docker builds use the repository root as the build context.
After tests pass on `main`, the pipeline deploys and restarts each running
signal job before deploying and restarting each running executor job. Stopped
jobs remain stopped. The pipeline waits for restarted executions to reach
Running; this does not prove that the signal has published a fresh candle or
that an executor has recovered its position.
Paper BUYs use the best ask and SELLs the best bid, with no spread filter.
Insufficient best-level size is recorded and alerted, but the full paper fill
is optimistic. Request duration is checked; the REST response does not establish
an independent exchange order-book timestamp.
The Silver Micro contract is the nearest listed expiry strictly more than
seven calendar days after today's IST date (`expiry > today + 7 days`).
Expiry selection does not use holiday calendars or count future trading days.
The `MCX:YYYY` calendar separately validates today's morning/evening sessions;
a missing or invalid calendar for today still fails explicitly.
Daily contract locks and open-position contract checks are retained. Intraday
positions are closed, not carried or transferred to another contract.

The jobs alert on missing observed candles and continue, as requested. On
restart, missed observed candles are reconstructed for activation and the
stop/trail exit; missed exits fill only at a current quote. Unobserved
candles cannot be reconstructed. Activation is recalculated from completed
candle closes since entry, not from LTP-based maximum P&L. Since 2026-11-19,
the exit rule is a hybrid: before `SL_BRICKS` (6) bricks of favorable
movement, the stop is the channel10 rolling-channel stop (price closing
beyond the trailing 10-brick high/low channel against the trade). Once
price has moved `SL_BRICKS` bricks in favor, the stop ratchets into a
single-brick trailing stop that exits the instant the latest completed
Renko brick's color flips against the trade's direction (one-brick
reversal) -- except that once price has moved `BOOK_BRICKS` (10) bricks in
favor, the full position is booked immediately regardless of brick color,
so a strong trend isn't given back one brick at a time. A brick's rupee
size is a session-specific percentage of the entry price (0.1% morning,
0.15% evening), so the stop, trail and book level all scale with price
rather than using fixed rupee levels. Removing the minute-reservation
index means a stale concurrent executor can enter in the same minute another
executor closes a trade, although a fresh state check blocks that handoff.
Alert channel defaults to `silver-surfer`. Paper trade
charges are estimates, not reconciled Dhan contract-note rates.

Trade documents do not contain a numeric `version` counter. Like Interceptor,
updates use the trade ID and expected `strategy_state`; identical marks and
checkpoints are valid no-ops. This assumes a single executor writer, not
overlapping workers. `strategy_version` is retained to identify the Renko rules.

## Notifications (November30 update)

Executor alerts identify the actual live/paper mode. Signal startup is
mode-neutral because the executor controls order placement. Entry/exit slot
reservations are console-only; they are not reported as submitted orders.
Routine quote, intent, submission, monitoring, 429 retry, repricing and
broker-result phases print immediately and arrive as one timestamped Slack
timeline after broker-result persistence. No routine Slack call sits between
initial depth and submission. Errors/uncertain outcomes remain immediate;
the shared monitor warns once when still unfilled/partial after two accepted
repricings, retaining its process-local warning state across retry cycles.
No notification counters are stored in Mongo.

Both running signal and executor jobs send an `Hourly status` heartbeat,
once per hour from process startup, including quiet periods without trades.
Signal status reports the last successful completed-candle publication,
publication time and contract. Executor status reports the last completed
signal/order check and its last observed flat/position state. An unresolved
error is shown as `ERROR` alongside the last observed state, not as healthy.
Startup/waiting status is explicit until work completes. These heartbeats
reuse loop observations; they add no broker requests or database fields.
They do not certify fresh market data or detect a hung/killed worker
independently; a blocked loop cannot send its heartbeat. Session-completed
jobs stop normally and do not continue sending hourly messages.

Fill alerts distinguish paper versus broker fills and include contract,
side and quantity. Exit summaries include reason, estimated net P&L, gross
P&L and itemized-charge total; fees are not contract-note verified. Both jobs
share the root `tamingnifty==2.4.7` pin; live startup refuses missing event
hooks. Signal recovery requires a new successful publication. Both jobs
announce normal completion. Renko thresholds, entry conditions, quantity/mode
configuration, order pricing and same-order reconciliation are unchanged.

For offline tests, make the `tamingnifty` source or installed package available:

```powershell
$env:PYTHONPATH = "$PWD;$PWD\executor;$PWD\signal"
python tests\test_silver.py
python tests\test_silver.py --replay
python tests\test_silver.py --compare-cutoff
```

The optional replay reads the historical research data in the surrounding vault;
it compares 66 recorded trades' sides, times and simulated prices. It does not
test job execution, fees, live quotes, broker fills or forward profitability.