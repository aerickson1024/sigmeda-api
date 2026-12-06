# sigmeda-api

A small FastAPI service that evaluates put credit verticals with a GPU-accelerated Monte Carlo simulation (`/evaluate`), derives return metrics from the results (`/analyze`), and lists the stock and ETF symbols available from Tastytrade (`/symbols`).

Simulated results are not market predictions.

## What the API does

| Method | Path       | Purpose                                                              |
|--------|------------|----------------------------------------------------------------------|
| GET    | `/health`  | Liveness check. Returns `{"status": "ok"}`.                          |
| GET    | `/symbols` | Active, liquid stock and ETF symbols from the `symbols` table, refreshed weekdays at 08:00. Needs database settings, see below. |
| POST   | `/market-data` | Volume and IV rank for a list of symbols (up to 10,000). Needs credentials, see below. |
| POST   | `/streamer-symbols` | Starts a background job that writes put streamer symbols to `option-put-streamer-symbols.txt`. Needs credentials, see below. |
| POST   | `/option-volume` | Starts a background job that sums call and put volume per symbol across 20 to 50 DTE expirations. Needs credentials, see below. |
| GET    | `/option-volume` | Returns average daily call and put volume per symbol from the database. |
| GET    | `/table-update-log?date=YYYY-MM-DD` | Returns the `table_update_log` entries logged on that date (server local time). Needs database settings, see below. |
| POST   | `/option-chain` | Deprecated, use `/ws/evaluate`. Picks the expiration nearest `target_dte` and returns put strikes in a delta band, with mid, IV and delta, plus 30-day realized volatility. Needs credentials, see below. |
| WS     | `/ws/evaluate` | Evaluates a batch of symbols. Streams per-symbol status and results, keeping five dxLink sessions busy. See Batch evaluation below. |

## Option chain

Deprecated: `POST /option-chain` is kept for single-symbol use. Batch callers should use `/ws/evaluate`.

`POST /option-chain` takes one symbol and returns the put strikes needed for a credit spread evaluation. It reads the nested chain for expirations with `close_dte` < DTE, picks the one nearest `target_dte`, and keeps short puts with `|delta|` in `[min_delta, max_delta]`. Each kept short strike also gets its long put at `strike - width`, so the long leg is returned even when its delta is outside the band. Greeks and quotes come from dxLink (FULL feed, Greeks and Quote events). Realized volatility is `historical-volatility-30-day` from `/market-metrics`, which Tastytrade reports in percent (30.97 means 30.97%). The API divides it by 100 and returns a fraction.

```json
{"symbol": "SPY", "target_dte": 45, "min_delta": 0.20, "max_delta": 0.35, "width": 10, "close_dte": 21}
```

```json
{"symbol": "SPY", "expiration": "2026-12-18", "dte": 45, "spot": 210.5, "realized_vol": 0.18, "strikes": [{"strike": 195.0, "mid": 0.4, "iv": 0.27, "delta": -0.12}]}
```

- Responses: 422 for an invalid body (`min_delta` must be below `max_delta`, `close_dte` below `target_dte`), 404 when no expiration qualifies, 503 when credentials are missing, 502 when Tastytrade or dxLink fails.
- Checked live for SPY only: dxLink FULL events carry no `eventType` (the type is inferred from the fields), and the 30-day volatility arrives in percent. Symbols with $2.50 or $5 strike spacing are untested, and a short strike is dropped when no put exists at `strike - width`.
- Each dxLink connection is closed when its request finishes. A process-wide semaphore (`DXLINK_SESSION_LIMIT = 5` in `app/option_chain.py`) caps concurrent connections at Tastytrade's limit of five per credential set. Extra requests wait for a free slot instead of failing.
- The dxLink client uses the `websockets` package directly, not an SDK. Its dependency is in `requirements.txt`.
- The pure selection functions (`select_expiration`, `put_legs`, `select_strikes`) are tested in `tests/test_option_chain.py`. The tests need `pytest`, which is not in `requirements.txt`.

## Tastytrade stock data

The symbol sync pages through `GET /instruments/equities/active` on the Tastytrade REST API (production, `https://api.tastyworks.com`) and returns every active symbol with `is-illiquid` set to `false`. `short_description` is Tastytrade's `short-description`. Stocks and ETFs only; indices, futures and crypto are not included.

```json
{"items": [{"symbol": "SPY", "short_description": "SPDR S&P 500 ETF TRUST"}, {"symbol": "AAPL", "short_description": "APPLE INC"}]}
```

- `GET /symbols` does not call Tastytrade. It reads the `symbols` table, which the daily sync fills (see Symbol sync below).
- Access tokens last 15 minutes. They are refreshed from the refresh token and cached in memory.
- Responses: 503 if database settings are missing or the database is unavailable.
- Tastytrade requests are retried on HTTP 429 up to 5 times, waiting 1, 2, 3, 5 and 8 seconds. A 5xx or network error is retried with exponential backoff and jitter (up to 4 attempts, `Retry-After` honored up to 8 s).

## Market data

`POST /market-data` takes a list of symbols and returns `price`, `open`, `volume`, `implied_volatility_index`, `iv_rank` and `liquidity_rank` for each one. Symbols are uppercased and de-duplicated. The list may hold up to 10,000 symbols; larger requests return 422. An empty list also returns 422.

```json
{"symbols": ["SPY", "AAPL"]}
```

```json
{"items": [{"symbol": "SPY", "price": 210.511, "open": 208.693, "volume": 35348839.0, "implied_volatility_index": 0.3125, "iv_rank": 0.4567, "liquidity_rank": 1.0}, {"symbol": "AAPL", "price": null, "open": null, "volume": null, "implied_volatility_index": null, "iv_rank": null, "liquidity_rank": null}]}
```

- `price`, `open` and `volume` come from `GET /market-data/by-type` (`last`, `open` and `volume`). They need a funded Tastytrade account. `price` is the last traded price and `open` is the current session's opening price, so `price` above `open` means the symbol is up from the open. `null` means no value was returned for the symbol.
- `implied_volatility_index` comes from `GET /market-metrics` (`implied-volatility-index`). It is a fraction, so `0.3125` means 31.25%.
- `iv_rank` comes from `GET /market-metrics` (`implied-volatility-index-rank`). It is a fraction, so `0.4567` means 45.67%.
- `liquidity_rank` comes from `GET /market-metrics` (`liquidity-rank`). It is the underlying's average liquidity value divided by SPY's, so SPY is 1.0. It is not capped at 1. `null` means Tastytrade returned no value.
- Tastytrade limits `/market-data/by-type` to 100 symbols per call. The service splits the request into batches of 100, runs up to 4 batches at a time, and returns once every batch has finished. A batch failure fails the whole request with 502.
- Results are cached in memory per symbol for 60 seconds (`MARKET_DATA_TTL_S` in `app/tastytrade.py`). Cached symbols are not fetched again.
- Responses: 422 for an invalid list, 503 if credentials are not set, 502 if Tastytrade fails or cannot be reached.

Create `.env` in this project root (it is git-ignored). Never commit it.

```
TASTY_CLIENT_SECRET=your-oauth-client-secret
TASTY_REFRESH_TOKEN=your-refresh-token
```

Get the client secret and refresh token from your Tastytrade developer application. The sandbox (`api.cert.tastyworks.com`) does not serve market data, so production credentials are required.

## Requirements

- Windows (the project has been run on Windows only).
- Python 3.12. CuPy wheels were not available for Python 3.15 when this was set up.
- For GPU acceleration: an NVIDIA GPU and a driver that supports CUDA 12.x. The CPU fallback works without one.

## Setup

From the project root:

PowerShell:

```powershell
python -m pip install uv
python -m uv venv --python 3.12 .venv312
python -m uv pip install --python .venv312\Scripts\python.exe -r requirements.txt
```

Bash (Git Bash, or the bash terminal in VS Code):

```bash
python -m pip install uv
python -m uv venv --python 3.12 .venv312
python -m uv pip install --python .venv312/Scripts/python.exe -r requirements.txt
```

`uv` downloads Python 3.12 automatically if it is not already installed.

`requirements.txt` installs:

- `fastapi` and `uvicorn[standard]` for the web server.
- `httpx` for calls to Tastytrade and `python-dotenv` to read `.env`.
- `holidays` for the NYSE holiday calendar used by the symbol sync.
- `numpy` and `numba` for the CPU path.
- `numba` runs the CPU kernel in parallel across cores.
- `cupy-cuda12x[ctk]` for the GPU path. The `[ctk]` extra installs the CUDA headers that CuPy needs.

## Running the server

PowerShell:

```powershell
.venv312\Scripts\python.exe -m uvicorn app.main:app --reload
```

Bash:

```bash
./.venv312/Scripts/python.exe -m uvicorn app.main:app --reload
```

Or use the helper script from the project root (Git Bash):

```bash
bash run.sh
```

The script serves on port 8001 by default. Extra arguments go to uvicorn, so `bash run.sh --port 9000` overrides the port. The script sets `SYMBOL_SYNC_ENABLED=false` and `OPTION_VOLUME_SYNC_ENABLED=false` unless they are already set, so the scheduled jobs do not run in development.

The dev server listens on `http://127.0.0.1:8001`, with interactive API docs at `http://127.0.0.1:8001/docs`. The Windows service uses port 8000, see Windows service below.

## Using the API

Health check:

```powershell
curl.exe http://127.0.0.1:8000/health
```

## Option put streamer symbols

`POST /streamer-symbols` starts a background job that reads `GET /option-chains/{symbol}/nested` for each symbol in the request body (same shape as `/market-data`). It keeps expirations with 20 to 50 days to expiration (exclusive) and collects each strike's `put-streamer-symbol`. Results are deduplicated, sorted and written to `option-put-streamer-symbols.txt` in the project root, one per line. The file is git-ignored.

```json
{"symbols": ["SPY", "AAPL"]}
```

- Responds 202 with `{"status": "started", "symbols": 2}` right away. Progress and the result are printed to the server console.
- Up to 4 symbols are fetched at a time. A 404 means no chain and the symbol is skipped. Other failures are logged and the job continues.

## Option volume

`POST /option-volume` starts a background job for the symbols in the request body (same shape as `/market-data`). For each symbol it reads `GET /option-chains/{symbol}/nested`, keeps expirations with 20 to 50 days to expiration (exclusive), and collects every strike's `call` and `put` OCC symbols. It then reads `volume` from `/market-data/by-type` in batches of 100 and sums call and put volume separately, one total per side per symbol.

```json
{"symbols": ["SPY", "AAPL"]}
```

- Every symbol in the request is processed on every call, including symbols already saved today. Responds 202 with `{"status": "started", "symbols": 2}`. Returns 409 while a job is running and 503 when credentials are missing.
- `GET /option-volume` returns one entry per symbol that has a row dated before today: `[{"symbol": "SPY", "average_call_volume": 12345.67, "average_put_volume": 9876.54}]`. Averages are the sum of each side divided by that symbol's row count, rounded to 2 decimals. Today's row is excluded until tomorrow. Returns 503 if database settings are missing or the database is unavailable.
- Each symbol's row is written to MySQL as soon as that symbol finishes, so the results are not held in memory. See Database below.
- Console lines show progress as `X of total`. Skipped and failed symbols are appended to `option-volume-issues.log` in the project root (git-ignored), one line each with a timestamp, status, symbol, progress and reason.
- A symbol with no chain (404) is skipped. A failed request for a symbol marks that symbol failed with no partial totals.
- Scheduled run: at 16:00 server local time on each NYSE trading day, the job runs for every symbol in the `symbols` table. It does not run at startup and does not catch up missed days. To catch up, call `POST /option-volume` manually.
- `OPTION_VOLUME_SYNC_ENABLED=false` turns the scheduled run off. `run.sh` sets it to `false` unless already set. The PC clock must be set to Central Time for the 16:00 run.
- Responses: 422 for an invalid list, 409 if a job is already running, 503 if credentials or database settings are not set.

## Database

Option volume results are stored in MySQL table `option_volume_daily` in database `sigmeda`. Each symbol has at most one row per day, keyed by `(symbol, trade_date)`, so the number of rows for a symbol is the number of days recorded. The trade date is the server's local date. Each run on a day raises that day's call and put volume to the highest value seen so far, per side, and never lowers it. The first run of a new day creates a new row, even if its volumes are lower than the previous day's.

Create the table once, as a MySQL admin:

```sql
USE sigmeda;

CREATE TABLE option_volume_daily (
  symbol       VARCHAR(32)     NOT NULL,
  trade_date   DATE            NOT NULL,
  call_volume  BIGINT UNSIGNED NOT NULL,
  put_volume   BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (symbol, trade_date),
  KEY idx_trade_date (trade_date)
) ENGINE=InnoDB;

GRANT SELECT, INSERT, UPDATE ON sigmeda.option_volume_daily TO 'wonton'@'localhost';
```

Create the symbols table once, as a MySQL admin. Each symbol appears once, keyed by `symbol`. `updated_date` is the date of the last sync that saw it.

```sql
USE sigmeda;

CREATE TABLE symbols (
  symbol            VARCHAR(32)  NOT NULL,
  short_description VARCHAR(512) NULL,
  updated_date      DATE         NOT NULL,
  PRIMARY KEY (symbol)
) ENGINE=InnoDB;

GRANT SELECT, INSERT, UPDATE, DELETE ON sigmeda.symbols TO 'wonton'@'localhost';
```

Create the update log once, as a MySQL admin. Each symbols sync and option volume run writes one row here with the time, the table name, whether it succeeded, and a message.

```sql
USE sigmeda;

CREATE TABLE table_update_log (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  logged_at   DATETIME        NOT NULL,
  table_name  VARCHAR(64)     NOT NULL,
  success     BOOLEAN         NOT NULL,
  message     VARCHAR(1024)   NULL,
  PRIMARY KEY (id),
  KEY idx_table_logged (table_name, logged_at)
) ENGINE=InnoDB;

GRANT SELECT, INSERT ON sigmeda.table_update_log TO 'wonton'@'localhost';
```

Get one day's entries with `GET /table-update-log?date=2026-12-01`. A missing or invalid `date` returns 422.

Create the retention event once, as a MySQL admin. It runs daily at 01:00 server time, deletes `option_volume_daily` rows with `trade_date` before today minus 30 days, and writes one `table_update_log` row with the result. A failure writes a row with `success = FALSE`. The event runs with the creator's privileges, so the creator needs the `EVENT` privilege on `sigmeda`.

```sql
USE sigmeda;

DELIMITER $$

CREATE EVENT purge_option_volume_daily
ON SCHEDULE EVERY 1 DAY
STARTS (TIMESTAMP(CURRENT_DATE) + INTERVAL 1 DAY + INTERVAL 1 HOUR)
COMMENT 'Delete option_volume_daily rows older than 30 days and log the result'
DO
BEGIN
  DECLARE cutoff DATE DEFAULT CURRENT_DATE - INTERVAL 30 DAY;
  DECLARE deleted BIGINT DEFAULT 0;

  DECLARE EXIT HANDLER FOR SQLEXCEPTION
  BEGIN
    GET DIAGNOSTICS CONDITION 1 @purge_err = MESSAGE_TEXT;
    INSERT INTO table_update_log (logged_at, table_name, success, message)
    VALUES (NOW(), 'option_volume_daily', FALSE,
            LEFT(CONCAT('retention purge failed: ', @purge_err), 1024));
  END;

  DELETE FROM option_volume_daily WHERE trade_date < cutoff;
  SET deleted = ROW_COUNT();

  INSERT INTO table_update_log (logged_at, table_name, success, message)
  VALUES (NOW(), 'option_volume_daily', TRUE,
          CONCAT('retention purge: deleted ', deleted, ' rows older than ', cutoff));
END$$

DELIMITER ;
```

Check the event with `SELECT @@event_scheduler;` (must be `ON`) and `SHOW EVENTS FROM sigmeda;`. Because averages in `GET /option-volume` read every row before today, the purge makes them a rolling 30-day average.

Add these to `.env` (git-ignored):

```
DB_HOST=localhost
DB_PORT=3306
DB_USER=wonton
DB_PASSWORD=your-password
DB_NAME=sigmeda
```

## Symbol sync

The `symbols` table holds the list that `GET /symbols` returns. A background task in the API process refreshes it at 08:00 server local time on each NYSE trading day (Monday to Friday, skipping NYSE holidays).

- Each run upserts every symbol from Tastytrade. New symbols are inserted with today's date, existing ones are updated with today's date, and rows not updated today are deleted.
- If the table is empty at startup, the sync runs once right away. Missed runs are not caught up otherwise.
- A failed or empty Tastytrade fetch leaves the table unchanged. Results print to the console with a `[symbols-sync]` prefix.
- `SYMBOL_SYNC_ENABLED=false` turns the scheduler off.

## Windows service

`service/install-service.ps1` installs the API as the Windows service `sigmeda-api` through [NSSM](https://nssm.cc). It listens on `http://127.0.0.1:8000` by default. Install NSSM first with `winget install NSSM.NSSM`, then run from an elevated PowerShell in the project root:

```powershell
.\service\install-service.ps1
.\service\install-service.ps1 -Port 9000
```

- The service runs `app.main:app` with `.venv312` and no `--reload`, under your Windows account (the script prompts for its password). It starts at boot and restarts 5 seconds after a crash.
- Output goes to `logs\service.log` in the project root (git-ignored, rotated at 10 MB).
- Re-running the install script replaces the existing service. Remove it with `.\service\uninstall-service.ps1`.
- Stopping the service waits up to 10 seconds for open requests and background jobs. Any still running after that are cancelled. Symbols already saved by `POST /option-volume` are kept, and rerunning the POST raises today's volumes to any higher values. NSSM force-terminates the process if the stop takes longer than 15 seconds.
- The service reads `.env` from the project root.

## Batch evaluation (WebSocket)

`/ws/evaluate` takes a whole selection and streams results. The first message is a JSON request with the same fields as the Evaluate page's parameters:

```json
{"symbols": ["SPY", "AAPL"], "target_dte": 45, "min_delta": 0.20, "max_delta": 0.35, "width": 10, "close_dte": 21, "risk_free_rate": 0.05, "drift": 0.08, "profit_target": 0.5, "stop_loss": null, "paths": 200000000}
```

- Three prep workers fetch the REST data for each symbol (chain, realized volatility, quote token, spot). Five stream workers, one per dxLink session, take prepared symbols and stream their legs for 5 seconds from when subscriptions are sent. The simulation uses the time-weighted average of those updates for delta, IV and mid. A freed session starts the next symbol straight away, and one simulation worker runs each symbol as soon as its data is ready.
- Server messages: `{"type": "status", "symbol", "status": "loading" | "simulating"}`, then `{"type": "result", "symbol", "expiration", "dte", "realized_vol", "legs", "spreads"}` or `{"type": "error", "symbol", "detail"}`. `legs` is a list of `{"strike", "streamer_symbol"}` for the chain's strikes. A symbol with no strikes in range gets a `result` with an empty `spreads` list and is not simulated. A final `{"type": "complete"}` ends the batch.
- A bad request gets `{"type": "error", "detail"}` and the socket closes. A failing symbol does not stop the others.
- If the client disconnects, pending work is cancelled. A simulation already running in a thread finishes, but its result is discarded.

## Live evaluation (WebSocket)

`/ws/evaluate/live` runs after a `/ws/evaluate` batch finishes. It opens dxLink subscriptions for each symbol's `legs` and underlying, averages the streamed Greeks and quotes over 10-second windows, and simulates each symbol on its latest window. It repeats until the client sends a stop message.

The first message is a JSON request built from the batch `result` messages. Each symbol needs `realized_vol` and `legs` from its result:

```json
{"symbols": [{"symbol": "SPY", "expiration": "2026-12-18", "dte": 45, "realized_vol": 0.2, "legs": [{"strike": 500.0, "streamer_symbol": ".SPY261218P500"}]}], "width": 10, "close_dte": 21, "risk_free_rate": 0.05, "drift": 0.08, "profit_target": 0.5, "stop_loss": null, "paths": 200000000}
```

- Server messages: `{"type": "live_started"}`, then `{"type": "subscriptions", "active", "sessions"}` whenever the subscription count changes, `{"type": "result", ..., "live": true}` for each simulated symbol, and `{"type": "error", "symbol", "detail"}` for a failing symbol.
- `active` is the number of subscriptions the server has sent, not a confirmation from Tastytrade. `sessions` has one entry per dxLink session.
- Send `{"type": "stop"}` to cancel. The server sends `subscriptions` with zeros, then `stopped`, then closes the socket.
- A bad request gets `{"type": "error", "detail"}` and the socket closes. Only one live run can be active at a time; a second one gets an error.
- Live runs share the five-session limit with `/option-chain` and `/ws/evaluate`. While a live run is active, those endpoints wait for a free session.
- Symbols are split across the five sessions. With many symbols, simulation time can exceed 10 seconds, so results arrive less often than each window.

## Evaluating a put credit vertical

Deprecated: `POST /evaluate` is kept for single-spread use. Batch callers should use `/ws/evaluate`.

`POST /evaluate` returns the expected value of each put credit vertical in a request. The caller supplies the strikes (mid, IV, delta) from tastytrade. The endpoint does not choose candidates and does not sort results.

```powershell
curl.exe -X POST http://127.0.0.1:8000/evaluate -H "Content-Type: application/json" -d @request.json
```

Request fields:

| Field              | Required | Meaning |
|--------------------|----------|---------|
| `symbol`           | yes      | Underlying symbol (label only). |
| `option_type`      | yes      | Must be `put_credit_vertical`. |
| `width`            | yes      | Distance between short and long strike. A long strike of `short - width` must be in `strikes`. |
| `dte`              | yes      | Entry days to expiration. One DTE per request. |
| `close_dte`        | yes      | Days to expiration at the time exit. Must be below `dte`. |
| `strikes[]`        | yes      | `strike`, `mid`, `iv` (decimal), `delta` (put delta, negative). Strikes must be unique. |
| `spot`             | yes      | Underlying price. |
| `risk_free_rate`   | yes      | Decimal, for example 0.05. |
| `dividend_yield`   | no       | Decimal, default 0. |
| `realized_vol`     | yes      | Decimal volatility used for simulated paths, for example 0.5. Values above 5.0 are rejected to catch percent-vs-decimal mistakes. |
| `drift`            | yes      | Decimal real-world drift of the underlying, for example 0.08. |
| `profit_target`    | yes      | Fraction of entry credit to buy back at, above 0 and up to 1. |
| `stop_loss`        | no       | Multiple of entry credit. The trade closes when the spread is worth `(1 + stop_loss) * credit`. Omit for no stop. |
| `paths`            | no       | Simulated paths, 1,000 to 2,000,000,000. Default 200,000,000. |

A request is rejected with 422 when `option_type` is not `put_credit_vertical`, `close_dte` is not below `dte`, strikes repeat, a mid is negative, `realized_vol` exceeds 5.0, `profit_target` is outside (0, 1], `stop_loss` is 0 or below, or `paths` is out of range. Strikes without a partner at `strike - width`, and spreads whose credit is not between 0 and `width`, are skipped silently.

Response: each entry in `spreads` has `short_strike`, `long_strike`, `short_delta`, `short_iv`, `long_iv`, `credit`, `max_loss`, `expected_pnl`, `pnl_standard_error`, `win_rate`, `pct_closed_at_profit_target`, `pct_closed_at_stop_loss` (null without a stop), `pct_closed_at_close_dte`, and `avg_days_held`. The response also reports `device`, `paths`, `elapsed_seconds` and `assumptions`.

Model assumptions:

- Each leg is priced with Black-Scholes at its own IV, with the spot and rate from the request and the dividend yield applied. The IV is held fixed through the trade (sticky strike).
- Entry credit is the mid of the short minus the mid of the long. Profit and stop barriers are modelled prices, so a mid that differs from the model price shifts the barriers.
- Paths are GBM with daily steps. Barriers are checked against the Brownian-bridge daily high (profit) and low (stop), with barrier levels taken at mid-day.
- If the stop and the profit target are both hit on the same day, the stop counts first.
- `max_loss` is the smaller of the discounted width minus credit and `stop_loss * credit`.
- Results are undiscounted. The drift is the real-world drift less the dividend yield.
- Spreads are split into chunks of 32 per GPU launch, so runtime grows with spread count: about 1.8 s for 11 spreads and about 8.3 s for 41 spreads at the default paths.

## Analyzing a spread

`POST /analyze` takes one spread object from an `/evaluate` response and returns return and annualized metrics. It does no simulation and needs no GPU.

Request fields:

| Field           | Required | Meaning |
|-----------------|----------|---------|
| `short_strike`  | yes      | Strike sold. Must be above `long_strike`. |
| `long_strike`   | yes      | Strike bought. |
| `credit`        | yes      | Entry credit per share. Must be below the width. |
| `expected_pnl`  | yes      | Expected P&L per share, from `/evaluate`. |
| `avg_days_held` | yes      | Average days held, from `/evaluate`. |
| `max_loss`      | no       | Simulated worst case per share. Only adds a per-contract figure. |
| `profit_target` | no       | Fraction of credit, used for profit target dollars. |

Other fields in the `/evaluate` response (deltas, IVs, win rate) are ignored, so a spread object can be sent as is.

Formulas, with capital at risk $C = \text{width} - \text{credit}$ and $n = 365 / \text{avg\_days\_held}$:

- Return on capital: $r = \text{expected\_pnl} / C$
- APR (simple): $r \cdot n$
- CAGR (compounded): $(1 + r)^n - 1$, or $-1$ when $r \le -1$. Null if the power overflows.
- Breakeven price: short strike minus credit. Max profit: credit. Profit target dollars: credit times `profit_target`.
- Risk/reward: $C / \text{credit}$. EV per day: expected P&L / avg days held.

Assumptions: capital is width minus credit, the year is 365 days, there are no fees or slippage, and capital is redeployed back to back. When a stop loss is used, switch the capital basis to the supplied `max_loss`.

## Project layout

```
app/
  main.py         FastAPI app and route definitions (/health, /symbols, /market-data, /evaluate, /analyze)
  schemas.py      Request models and validation for /market-data, /evaluate and /analyze
  evaluation.py   Put credit vertical engine for /evaluate (CPU and CUDA kernels)
  analysis.py     Return, APR and CAGR metrics for /analyze
  option_job.py   Background job for /streamer-symbols that writes put streamer symbols to a file
  option_volume.py Background job for /option-volume that sums call and put volume per symbol, plus the 16:00 scheduled run
  symbol_sync.py  Weekday 8am sync of the symbols table from Tastytrade
  schedule.py     NYSE trading-day check and next-run calculation shared by the schedulers
service/
  install-service.ps1   Installs the API as a Windows service with NSSM
  uninstall-service.ps1 Removes the Windows service
requirements.txt  Python dependencies
.gitignore        Ignores virtual environments, caches and .env files
README.md         This file
```

## Notes

- A `CuPy` warning about `CUDA_PATH` may appear at startup. It is harmless when the GPU is used. Setting the `CUDA_PATH` environment variable removes it.
- The older `.venv` folder in this project uses Python 3.15 and does not contain the dependencies. Use `.venv312` instead.

## Changelog

- Initial version: `/health` route, and `/compute` GPU Monte Carlo endpoint with CPU fallback and Ryzen 7900 estimate.
- Changed `/compute` from POST to GET.
- Replaced the European call simulation with the managed put credit spread simulation (45 and 38 DTE, 21 spreads each, 50% profit target, 21 DTE time exit). Added Numba CPU kernel and CUDA kernel. `PATHS` is untuned and runs have not been measured yet.
- Scoped to 45 DTE only, short deltas 36 to 10 in 2-point steps (14 spreads). The CUDA kernel takes the entry count as a parameter.
- `max_loss` now reports the simulated worst case (discounted width minus credit) instead of `10 - credit`.
- Rewrote the CUDA kernel: random numbers (splitmix64) are generated in-kernel, results are reduced on the device, and setup arrays are cached on the GPU. 1e9 paths went from about 47 s to about 9 s.
- Fixed overlapping random streams between threads and batches (start state is now a hash of seed and thread id). After the fix the GPU matches the CPU within statistical error (z-scores -0.96 to -0.42 across the 14 spreads at 1e9 GPU vs 5e8 CPU paths). Uniforms now use 23 bits so a draw can never be exactly 1, and non-finite draws raise an error.
- Added the optional `paths` query parameter. Default `PATHS` is now 200,000,000 (about 1.8 s warm). The Ryzen 7900 estimate scales with the requested paths. The CPU fallback uses the same default and is not tuned.
- Added `POST /evaluate`: expected value and odds for caller-supplied put credit verticals, with optional stop loss (multiple of credit), dividend yield, and per-leg IV. Engine in `app/evaluation.py` with CPU and CUDA kernels. Validated against the Black-Scholes closed form (max |z| 0.58 at 2e6 paths) and GPU vs CPU with and without a stop (max |z| 1.34).
- Added `/ws/evaluate`: batch evaluation over one WebSocket. Five dxLink sessions are kept busy and each symbol is simulated as soon as its chain is ready. Added a process-wide cap of five dxLink sessions. `/option-chain` and `/evaluate` are deprecated but kept.
- Added `POST /analyze`: return on capital, APR, CAGR, breakeven, risk/reward, EV per day and per-contract dollars for one spread from `/evaluate`. Pure arithmetic, no simulation.
- `/symbols` now returns every active stock and ETF symbol from Tastytrade, cached for 1 hour. Removed the symbol list, `TASTY_SYMBOLS`, and the quote and IV rank fields.
- Removed `GET /compute` and `app/simulation.py`. `PATHS`, `MIN_PATHS`, `MAX_PATHS` now live in `app/schemas.py`; GPU detection lives in `app/evaluation.py`.
- Added `POST /market-data`: price, open, volume, IV rank and liquidity rank per symbol, batched at 100 symbols with up to 4 concurrent batches, cached per symbol for 60 seconds, limited to 10,000 symbols. Added retry with exponential backoff for Tastytrade 429 and 5xx responses, also applied to `/symbols`.
- Added `POST /streamer-symbols`: background job that collects put streamer symbols from nested option chains (20 to 50 DTE) into `option-put-streamer-symbols.txt`, with completion printed to the console.
- Added `POST /option-volume` and `GET /option-volume`: background job that sums call and put volume per symbol across expirations with 20 to 50 DTE.
- Changed `GET /option-volume` to return per-symbol average daily call and put volume from `option_volume_daily`. Removed the in-memory job status.
- `GET /symbols` now reads the `symbols` table. A scheduled sync at 08:00 on NYSE trading days upserts from Tastytrade and deletes symbols not seen that day. Removed the in-memory symbol cache.
- Added Windows service scripts in `service/` (NSSM, port 8000 by default). Dev server moved to port 8001 in `run.sh`, which also sets `SYMBOL_SYNC_ENABLED=false` by default.
- Added a 16:00 scheduled option volume run on NYSE trading days for symbols not yet saved today. `POST /option-volume` skips symbols already saved for today and returns 200 "nothing to do" when none are pending. Added `OPTION_VOLUME_SYNC_ENABLED`, default `false` in `run.sh`. Trading-day logic moved to `app/schedule.py`.
- Service shutdown is bounded: uvicorn gets `--timeout-graceful-shutdown 10`, NSSM sets `AppStopMethodConsole` to 15000 ms, and `/ws/health` exits on disconnect instead of sleeping. Re-run `install-service.ps1` to apply.
- `option_volume_daily` now keeps a per-day high-water mark. Every run processes all requested symbols and raises each side's volume only when it is higher than the stored value. `POST /option-volume` no longer skips symbols or returns "nothing to do". Averages exclude today's row. Added `UPDATE` to the grant on `option_volume_daily`.
- Added `GET /table-update-log?date=YYYY-MM-DD`: returns that day's `table_update_log` entries, oldest first.
- `/ws/evaluate` now averages each symbol's dxLink Greeks and quotes over 5 seconds, time-weighted, instead of using the first data received. REST prep runs ahead so all five sessions stream at once. `POST /option-chain` keeps its first-data behavior.
- Added `/ws/evaluate/live`: streams 10-second averaged option data per symbol and re-simulates until the client sends `stop`. It reports the active dxLink subscription count. Batch `result` messages now include `realized_vol` and `legs`.
- Added the `purge_option_volume_daily` MySQL event: daily at 01:00, deletes `option_volume_daily` rows older than 30 days and logs each run to `table_update_log`.
