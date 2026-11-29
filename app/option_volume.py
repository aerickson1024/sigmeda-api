"""Background job: sum call and put volume per symbol across 20 to 50 DTE expirations, served over GET and saved to the project root."""

import asyncio
import copy
import json
import os
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import httpx

from app.option_job import eligible_strikes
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

OUTPUT_PATH = Path(__file__).resolve().parents[1] / "option-volume.json"
OPTION_VOLUME_CONCURRENCY = 4

_running = False


def _empty_state() -> dict:
    return {
        "status": "idle",
        "started_at": None,
        "finished_at": None,
        "total": 0,
        "processed": 0,
        "skipped": 0,
        "failed": 0,
        "items": [],
        "errors": [],
    }


_state = _empty_state()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def claim(total: int) -> bool:
    global _running, _state
    if _running:
        return False
    _running = True
    _state = {**_empty_state(), "status": "running", "started_at": _now(), "total": total}
    return True


def release() -> None:
    global _running
    _running = False


def snapshot() -> dict:
    return copy.deepcopy(_state)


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


def _record_failure(symbol: str, reason: str) -> None:
    _state["failed"] += 1
    _state["errors"].append({"symbol": symbol, "reason": reason})


async def _process(
    http: httpx.AsyncClient, secret: str, refresh: str, symbol: str, gate: asyncio.Semaphore
) -> None:
    async with gate:
        try:
            token = await _tokens.get(http, secret, refresh)
            headers = {"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}
            url = f"{BASE_URL}/option-chains/{quote(symbol, safe='')}/nested"
            resp = await _get_with_retry(http, url, {}, headers)
            if resp.status_code == 404:
                _state["skipped"] += 1
                return
            if resp.status_code != 200:
                raise TastytradeError(f"HTTP {resp.status_code}")
            calls, puts = _option_symbols(resp.json())
            volumes = await _fetch_volumes(http, headers, sorted(calls | puts))
            _state["items"].append(
                {
                    "symbol": symbol,
                    "call_volume": sum(volumes.get(s, 0.0) for s in calls),
                    "put_volume": sum(volumes.get(s, 0.0) for s in puts),
                }
            )
            _state["processed"] += 1
        except (TastytradeError, httpx.HTTPError) as exc:
            _record_failure(symbol, str(exc))
        except (KeyError, TypeError, ValueError):
            _record_failure(symbol, "unexpected response")


def _write(state: dict) -> None:
    tmp = OUTPUT_PATH.with_name(OUTPUT_PATH.name + ".tmp")
    tmp.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, OUTPUT_PATH)


async def run_option_volume(symbols: list[str]) -> None:
    started = time.monotonic()
    print(f"[option-volume] started: {len(symbols)} symbols", flush=True)
    try:
        secret, refresh = _settings()
        gate = asyncio.Semaphore(OPTION_VOLUME_CONCURRENCY)
        async with httpx.AsyncClient(timeout=TIMEOUT_S) as http:
            await asyncio.gather(*(_process(http, secret, refresh, s, gate) for s in symbols))

        _state["items"].sort(key=lambda row: row["symbol"])
        _state["status"] = "done"
        _state["finished_at"] = _now()
        if _state["processed"]:
            _write(snapshot())
            outcome = f"wrote results to {OUTPUT_PATH}"
        else:
            outcome = "no symbol succeeded, file left unchanged"

        elapsed = time.monotonic() - started
        print(
            f"[option-volume] finished in {elapsed:.1f}s: processed={_state['processed']} "
            f"skipped={_state['skipped']} failed={_state['failed']}; {outcome}",
            flush=True,
        )
    except Exception as exc:
        _state["status"] = "failed"
        _state["finished_at"] = _now()
        print(f"[option-volume] failed: {exc}", flush=True)
        traceback.print_exc()
    finally:
        release()
