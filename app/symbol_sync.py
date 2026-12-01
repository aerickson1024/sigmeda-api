"""Weekday 8am sync of the Tastytrade symbol list into the symbols table."""

import asyncio
import os
from datetime import date, datetime, time

from app.db import count_symbols, log_table_update, sync_symbols
from app.schedule import next_run
from app.tastytrade import TastytradeError, fetch_symbols

RUN_AT = time(8, 0)


def enabled() -> bool:
    return os.environ.get("SYMBOL_SYNC_ENABLED", "true").strip().lower() != "false"


async def run_symbol_sync() -> None:
    try:
        items = await fetch_symbols()
    except TastytradeError as exc:
        print(f"[symbols-sync] skipped, fetch failed: {exc}", flush=True)
        await log_table_update("symbols", False, f"fetch failed: {exc}")
        return
    if not items:
        print("[symbols-sync] skipped, Tastytrade returned no symbols", flush=True)
        await log_table_update("symbols", False, "Tastytrade returned no symbols")
        return
    result = await sync_symbols(items, date.today())
    summary = f"inserted={result['inserted']} updated={result['updated']} removed={result['removed']}"
    print(f"[symbols-sync] {summary}", flush=True)
    await log_table_update("symbols", True, summary)


async def _attempt() -> None:
    try:
        await run_symbol_sync()
    except Exception as exc:
        print(f"[symbols-sync] failed: {exc!r}", flush=True)
        await log_table_update("symbols", False, f"failed: {exc!r}")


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
        target = next_run(datetime.now(), RUN_AT)
        print(f"[symbols-sync] next run at {target:%Y-%m-%d %H:%M}", flush=True)
        await asyncio.sleep(max(0.0, (target - datetime.now()).total_seconds()))
        await _attempt()
