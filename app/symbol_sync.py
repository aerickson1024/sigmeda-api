"""Weekday 8am sync of the Tastytrade symbol list into the symbols table."""

import asyncio
import os
from datetime import date, datetime, time, timedelta

import holidays

from app.db import count_symbols, sync_symbols
from app.tastytrade import TastytradeError, fetch_symbols

RUN_AT = time(8, 0)
_NYSE_HOLIDAYS = holidays.financial_holidays("NYSE")


def enabled() -> bool:
    return os.environ.get("SYMBOL_SYNC_ENABLED", "true").strip().lower() != "false"


def _is_trading_day(day: date) -> bool:
    return day.weekday() < 5 and day not in _NYSE_HOLIDAYS


def next_run(now: datetime) -> datetime:
    candidate = datetime.combine(now.date(), RUN_AT)
    if candidate <= now:
        candidate += timedelta(days=1)
    while not _is_trading_day(candidate.date()):
        candidate += timedelta(days=1)
    return candidate


async def run_symbol_sync() -> None:
    try:
        items = await fetch_symbols()
    except TastytradeError as exc:
        print(f"[symbols-sync] skipped, fetch failed: {exc}", flush=True)
        return
    if not items:
        print("[symbols-sync] skipped, Tastytrade returned no symbols", flush=True)
        return
    result = await sync_symbols(items, date.today())
    print(
        f"[symbols-sync] inserted={result['inserted']} updated={result['updated']} "
        f"removed={result['removed']}",
        flush=True,
    )


async def _attempt() -> None:
    try:
        await run_symbol_sync()
    except Exception as exc:
        print(f"[symbols-sync] failed: {exc!r}", flush=True)


async def _table_is_empty() -> bool:
    try:
        return await count_symbols() == 0
    except Exception as exc:
        print(f"[symbols-sync] could not read symbols table: {exc!r}", flush=True)
        return False


async def run_scheduler() -> None:
    if not enabled():
        print("[symbols-sync] disabled by SYMBOL_SYNC_ENABLED", flush=True)
        return
    if await _table_is_empty():
        await _attempt()
    while True:
        target = next_run(datetime.now())
        print(f"[symbols-sync] next run at {target:%Y-%m-%d %H:%M}", flush=True)
        await asyncio.sleep(max(0.0, (target - datetime.now()).total_seconds()))
        await _attempt()
