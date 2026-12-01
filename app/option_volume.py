"""Background job: sum call and put volume per symbol across 20 to 50 DTE expirations, saved to MySQL as each symbol's daily high-water mark."""

import asyncio
import os
import time
import traceback
from datetime import date, datetime, timezone
from datetime import time as day_time
from pathlib import Path
from urllib.parse import quote

import httpx
from pymysql import MySQLError

from app.db import fetch_symbol_rows, log_table_update, save_option_volume
from app.option_job import eligible_strikes
from app.schedule import next_run
from app.tastytrade import (
    BASE_URL,
    MARKET_DATA_BATCH_SIZE,
    TIMEOUT_S,
    USER_AGENT,
    TastytradeError,
    _get_with_retry,
    _items,
    _num,
    _settings,
    _tokens,
)

OPTION_VOLUME_CONCURRENCY = 4
OPTION_VOLUME_RUN_AT = day_time(16, 0)
ISSUES_PATH = Path(__file__).resolve().parents[1] / "option-volume-issues.log"

_running = False
_started = 0


def _empty_state() -> dict:
    return {
        "status": "idle",
        "started_at": None,
        "finished_at": None,
        "total": 0,
        "processed": 0,
        "skipped": 0,
        "failed": 0,
        "errors": [],
    }


_state = _empty_state()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def claim(total: int) -> bool:
    global _running, _state, _started
    if _running:
        return False
    _running = True
    _started = 0
    _state = {**_empty_state(), "status": "running", "started_at": _now(), "total": total}
    return True


def release() -> None:
    global _running
    _running = False


def _option_symbols(body: dict) -> tuple[set[str], set[str]]:
    calls: set[str] = set()
    puts: set[str] = set()
    for strike in eligible_strikes(body):
        if strike.get("call"):
            calls.add(strike["call"])
        if strike.get("put"):
            puts.add(strike["put"])
    return calls, puts


async def _fetch_volumes(
    http: httpx.AsyncClient, headers: dict[str, str], symbols: list[str]
) -> dict[str, float]:
    volumes: dict[str, float] = {}
    for start in range(0, len(symbols), MARKET_DATA_BATCH_SIZE):
        batch = symbols[start : start + MARKET_DATA_BATCH_SIZE]
        resp = await _get_with_retry(
            http,
            f"{BASE_URL}/market-data/by-type",
            {"equity-option": ",".join(batch)},
            headers,
        )
        for item in _items(resp, "market-data"):
            volumes[item["symbol"]] = _num(item.get("volume")) or 0.0
    return volumes


def _log_issue(status: str, symbol: str, position: int, reason: str) -> None:
    total = _state["total"]
    print(f"[option-volume] {status.lower()} {symbol} | {position} of {total}: {reason}", flush=True)
    line = f"{_now()} | {status} | {symbol} | {position} of {total} | {reason}\n"
    try:
        with ISSUES_PATH.open("a", encoding="utf-8") as fh:
            fh.write(line)
    except OSError as exc:
        print(f"[option-volume] could not write {ISSUES_PATH.name}: {exc}", flush=True)


def _record_failure(symbol: str, position: int, reason: str) -> None:
    _state["failed"] += 1
    _state["errors"].append({"symbol": symbol, "reason": reason})
    _log_issue("FAILED", symbol, position, reason)


async def _process(
    http: httpx.AsyncClient,
    secret: str,
    refresh: str,
    symbol: str,
    trade_date: date,
    gate: asyncio.Semaphore,
) -> None:
    global _started
    async with gate:
        _started += 1
        position = _started
        print(f"[option-volume] processing {symbol} | {position} of {_state['total']}", flush=True)
        try:
            token = await _tokens.get(http, secret, refresh)
            headers = {"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}
            url = f"{BASE_URL}/option-chains/{quote(symbol, safe='')}/nested"
            resp = await _get_with_retry(http, url, {}, headers)
            if resp.status_code == 404:
                _state["skipped"] += 1
                _log_issue("SKIPPED", symbol, position, "no option chain")
                return
            if resp.status_code != 200:
                raise TastytradeError(f"HTTP {resp.status_code}")
            calls, puts = _option_symbols(resp.json())
            volumes = await _fetch_volumes(http, headers, sorted(calls | puts))
            call_volume = int(sum(volumes.get(s, 0.0) for s in calls))
            put_volume = int(sum(volumes.get(s, 0.0) for s in puts))
            await save_option_volume(symbol, trade_date, call_volume, put_volume)
            _state["processed"] += 1
        except (TastytradeError, httpx.HTTPError) as exc:
            _record_failure(symbol, position, str(exc))
        except (KeyError, TypeError, ValueError):
            _record_failure(symbol, position, "unexpected response")
        except MySQLError as exc:
            _record_failure(symbol, position, f"database: {exc}")


def _run_summary() -> str:
    summary = f"processed={_state['processed']} skipped={_state['skipped']} failed={_state['failed']}"
    if _state["errors"]:
        reasons = "; ".join(f"{e['symbol']}: {e['reason']}" for e in _state["errors"][:5])
        summary += f" | {reasons}"
    return summary


async def run_option_volume(symbols: list[str]) -> None:
    started = time.monotonic()
    print(f"[option-volume] started: {len(symbols)} symbols", flush=True)
    try:
        secret, refresh = _settings()
        trade_date = date.today()
        gate = asyncio.Semaphore(OPTION_VOLUME_CONCURRENCY)
        async with httpx.AsyncClient(timeout=TIMEOUT_S) as http:
            await asyncio.gather(
                *(_process(http, secret, refresh, s, trade_date, gate) for s in symbols)
            )

        _state["status"] = "done"
        _state["finished_at"] = _now()

        elapsed = time.monotonic() - started
        print(
            f"[option-volume] finished in {elapsed:.1f}s: processed={_state['processed']} "
            f"skipped={_state['skipped']} failed={_state['failed']}",
            flush=True,
        )
        await log_table_update("option_volume_daily", _state["failed"] == 0, _run_summary())
    except Exception as exc:
        _state["status"] = "failed"
        _state["finished_at"] = _now()
        print(f"[option-volume] failed: {exc}", flush=True)
        traceback.print_exc()
        await log_table_update("option_volume_daily", False, f"failed: {exc}")
    finally:
        release()


def enabled() -> bool:
    return os.environ.get("OPTION_VOLUME_SYNC_ENABLED", "true").strip().lower() != "false"


async def run_scheduled_option_volume() -> None:
    try:
        rows = await fetch_symbol_rows()
    except Exception as exc:
        print(f"[option-volume] scheduled run skipped, database read failed: {exc!r}", flush=True)
        return
    symbols = [row["symbol"] for row in rows]
    if not symbols:
        print("[option-volume] scheduled run skipped, symbols table is empty", flush=True)
        return
    if not claim(len(symbols)):
        print("[option-volume] scheduled run skipped, a run is already active", flush=True)
        return
    print(f"[option-volume] scheduled run: {len(symbols)} symbols", flush=True)
    await run_option_volume(symbols)


async def run_option_volume_scheduler() -> None:
    if not enabled():
        print("[option-volume] scheduler disabled by OPTION_VOLUME_SYNC_ENABLED", flush=True)
        return
    while True:
        target = next_run(datetime.now(), OPTION_VOLUME_RUN_AT)
        print(f"[option-volume] next scheduled run at {target:%Y-%m-%d %H:%M}", flush=True)
        await asyncio.sleep(max(0.0, (target - datetime.now()).total_seconds()))
        try:
            await run_scheduled_option_volume()
        except Exception as exc:
            print(f"[option-volume] scheduled run failed: {exc!r}", flush=True)
