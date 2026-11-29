"""Background job: collect put streamer symbols from nested option chains into a file in the project root."""

import asyncio
import os
import time
import traceback
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import quote

import httpx

from app.tastytrade import (
    BASE_URL,
    TIMEOUT_S,
    USER_AGENT,
    TastytradeError,
    _get_with_retry,
    _settings,
    _tokens,
)

OUTPUT_PATH = Path(__file__).resolve().parents[1] / "option-put-streamer-symbols.txt"
OPTION_JOB_CONCURRENCY = 4
MIN_DTE_EXCLUSIVE = 20
MAX_DTE_EXCLUSIVE = 50

_running = False


def claim() -> bool:
    global _running
    if _running:
        return False
    _running = True
    return True


def release() -> None:
    global _running
    _running = False


def eligible_strikes(body: dict) -> Iterator[dict]:
    for chain in body["data"]["items"]:
        for expiration in chain.get("expirations", []):
            dte = expiration.get("days-to-expiration")
            if isinstance(dte, bool) or not isinstance(dte, int):
                continue
            if not MIN_DTE_EXCLUSIVE < dte < MAX_DTE_EXCLUSIVE:
                continue
            yield from expiration.get("strikes", [])


def _put_symbols(body: dict) -> set[str]:
    return {s["put-streamer-symbol"] for s in eligible_strikes(body) if s.get("put-streamer-symbol")}


async def _process(
    http: httpx.AsyncClient, secret: str, refresh: str, symbol: str, gate: asyncio.Semaphore
) -> tuple[str, str, set[str], str]:
    async with gate:
        try:
            token = await _tokens.get(http, secret, refresh)
            headers = {"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}
            url = f"{BASE_URL}/option-chains/{quote(symbol, safe='')}/nested"
            resp = await _get_with_retry(http, url, {}, headers)
            if resp.status_code == 404:
                return symbol, "skipped", set(), "no option chain"
            if resp.status_code != 200:
                return symbol, "failed", set(), f"HTTP {resp.status_code}"
            return symbol, "ok", _put_symbols(resp.json()), ""
        except (TastytradeError, httpx.HTTPError) as exc:
            return symbol, "failed", set(), str(exc)
        except (KeyError, TypeError, ValueError):
            return symbol, "failed", set(), "unexpected response"


def _write(lines: list[str]) -> None:
    tmp = OUTPUT_PATH.with_name(OUTPUT_PATH.name + ".tmp")
    text = "\n".join(lines) + "\n" if lines else ""
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, OUTPUT_PATH)


async def run_option_job(symbols: list[str]) -> None:
    started = time.monotonic()
    print(f"[option-job] started: {len(symbols)} symbols", flush=True)
    try:
        secret, refresh = _settings()
        gate = asyncio.Semaphore(OPTION_JOB_CONCURRENCY)
        async with httpx.AsyncClient(timeout=TIMEOUT_S) as http:
            results = await asyncio.gather(
                *(_process(http, secret, refresh, s, gate) for s in symbols)
            )

        ok = [r for r in results if r[1] == "ok"]
        skipped = sum(1 for r in results if r[1] == "skipped")
        failed = [f"{r[0]} ({r[3]})" for r in results if r[1] == "failed"]

        if ok:
            puts = sorted(set().union(*(r[2] for r in ok)))
            _write(puts)
            outcome = f"wrote {len(puts)} put streamer symbols to {OUTPUT_PATH}"
        else:
            outcome = "no symbol succeeded, file left unchanged"

        elapsed = time.monotonic() - started
        print(
            f"[option-job] finished in {elapsed:.1f}s: processed={len(ok)} "
            f"skipped={skipped} failed={len(failed)}; {outcome}",
            flush=True,
        )
        if failed:
            print(f"[option-job] failed symbols: {', '.join(failed)}", flush=True)
    except Exception as exc:
        print(f"[option-job] failed: {exc}", flush=True)
        traceback.print_exc()
    finally:
        release()
