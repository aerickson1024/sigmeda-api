"""Tastytrade client: OAuth token refresh, the active equity symbol list, and market data."""

import asyncio
import os
import random
import time
from pathlib import Path

import httpx
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

BASE_URL = "https://api.tastyworks.com"
USER_AGENT = "sigmeda-api/1.0"
DEFAULT_TOKEN_LIFETIME_S = 900
TOKEN_REFRESH_MARGIN_S = 60
TIMEOUT_S = 10.0
PAGE_SIZE = 200
MAX_ATTEMPTS = 4
RATE_LIMIT_WAITS_S = (1, 2, 3, 5, 8)
BACKOFF_BASE_S = 0.5
BACKOFF_CAP_S = 8.0
MARKET_DATA_BATCH_SIZE = 100
MARKET_DATA_CONCURRENCY = 4
MARKET_DATA_TTL_S = 60


class TastytradeError(Exception):
    """An upstream request failed."""


class TastytradeNotConfigured(TastytradeError):
    """Credentials are missing from the environment."""


async def _refresh_access_token(
    http: httpx.AsyncClient, secret: str, refresh: str
) -> tuple[str, float]:
    resp = await http.post(
        f"{BASE_URL}/oauth/token",
        headers={"User-Agent": USER_AGENT},
        json={"grant_type": "refresh_token", "refresh_token": refresh, "client_secret": secret},
    )
    if resp.status_code != 200:
        raise TastytradeError(f"token refresh failed with HTTP {resp.status_code}")
    body = resp.json()
    return body["access_token"], float(body.get("expires_in", DEFAULT_TOKEN_LIFETIME_S))


class _TokenCache:
    def __init__(self) -> None:
        self._token = ""
        self._expires_at = 0.0
        self._lock = asyncio.Lock()

    async def get(self, http: httpx.AsyncClient, secret: str, refresh: str) -> str:
        async with self._lock:
            if time.monotonic() >= self._expires_at:
                self._token, lifetime = await _refresh_access_token(http, secret, refresh)
                self._expires_at = time.monotonic() + lifetime - TOKEN_REFRESH_MARGIN_S
            return self._token


_tokens = _TokenCache()


def _settings() -> tuple[str, str]:
    secret = os.environ.get("TASTY_CLIENT_SECRET", "")
    refresh = os.environ.get("TASTY_REFRESH_TOKEN", "")
    if not secret or not refresh:
        raise TastytradeNotConfigured("set TASTY_CLIENT_SECRET and TASTY_REFRESH_TOKEN")
    return secret, refresh


def _backoff_delay(attempt: int, retry_after: str | None) -> float:
    if retry_after and retry_after.isdigit():
        return min(float(retry_after), BACKOFF_CAP_S)
    return random.uniform(0, min(BACKOFF_CAP_S, BACKOFF_BASE_S * 2 ** (attempt - 1)))


async def _get_with_retry(
    http: httpx.AsyncClient, url: str, params: dict, headers: dict[str, str]
) -> httpx.Response:
    failures = 0
    rate_limit_retries = 0
    while True:
        try:
            resp = await http.get(url, params=params, headers=headers)
        except httpx.TransportError as exc:
            failures += 1
            if failures == MAX_ATTEMPTS:
                raise TastytradeError(f"network error: {exc}") from exc
            await asyncio.sleep(_backoff_delay(failures, None))
            continue
        if resp.status_code == 429:
            if rate_limit_retries == len(RATE_LIMIT_WAITS_S):
                return resp
            await asyncio.sleep(RATE_LIMIT_WAITS_S[rate_limit_retries])
            rate_limit_retries += 1
            continue
        if resp.status_code < 500:
            return resp
        failures += 1
        if failures == MAX_ATTEMPTS:
            return resp
        await asyncio.sleep(_backoff_delay(failures, resp.headers.get("Retry-After")))


async def _fetch_active_equities(http: httpx.AsyncClient, headers: dict[str, str]) -> list[dict]:
    symbols: list[dict] = []
    page = 0
    while True:
        resp = await _get_with_retry(
            http,
            f"{BASE_URL}/instruments/equities/active",
            {"page-offset": page, "per-page": PAGE_SIZE},
            headers,
        )
        if resp.status_code != 200:
            raise TastytradeError(f"instruments request failed with HTTP {resp.status_code}")
        body = resp.json()
        items = body["data"]["items"]
        symbols.extend(
            {
                "symbol": item["symbol"],
                "short_description": item.get("short-description"),
            }
            for item in items
            if item.get("is-illiquid") is False
        )
        total_pages = (body.get("pagination") or {}).get("total-pages")
        last_page = len(items) < PAGE_SIZE if total_pages is None else page + 1 >= total_pages
        if not items or last_page:
            return symbols
        page += 1


async def _fetch_all_symbols(secret: str, refresh: str) -> list[dict]:
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT_S) as http:
            token = await _tokens.get(http, secret, refresh)
            headers = {"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}
            return await _fetch_active_equities(http, headers)
    except httpx.HTTPError as exc:
        raise TastytradeError(f"network error: {exc}") from exc


async def fetch_symbols() -> list[dict]:
    secret, refresh = _settings()
    return await _fetch_all_symbols(secret, refresh)


_market_cache: dict[str, tuple[float, dict]] = {}


def _num(value: object) -> float | None:
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def _items(resp: httpx.Response, name: str) -> list[dict]:
    if resp.status_code != 200:
        raise TastytradeError(f"{name} request failed with HTTP {resp.status_code}")
    return resp.json()["data"]["items"]


async def _fetch_market_batch(
    http: httpx.AsyncClient, headers: dict[str, str], symbols: list[str]
) -> list[dict]:
    joined = ",".join(symbols)
    quotes_resp, metrics_resp = await asyncio.gather(
        _get_with_retry(http, f"{BASE_URL}/market-data/by-type", {"equity": joined}, headers),
        _get_with_retry(http, f"{BASE_URL}/market-metrics", {"symbols": joined}, headers),
    )
    quotes = {q["symbol"]: q for q in _items(quotes_resp, "market-data")}
    metrics = {m["symbol"]: m for m in _items(metrics_resp, "market-metrics")}
    rows = []
    for symbol in symbols:
        quote = quotes.get(symbol, {})
        metric = metrics.get(symbol, {})
        rows.append(
            {
                "symbol": symbol,
                "price": _num(quote.get("last")),
                "open": _num(quote.get("open")),
                "volume": _num(quote.get("volume")),
                "implied_volatility_index": _num(metric.get("implied-volatility-index")),
                "iv_rank": _num(metric.get("implied-volatility-index-rank")),
                "liquidity_rank": _num(metric.get("liquidity-rank")),
            }
        )
    return rows


async def fetch_market_data(symbols: list[str]) -> list[dict]:
    secret, refresh = _settings()
    now = time.monotonic()
    results: dict[str, dict] = {}
    missing: list[str] = []
    for symbol in symbols:
        entry = _market_cache.get(symbol)
        if entry and now < entry[0]:
            results[symbol] = entry[1]
        else:
            missing.append(symbol)

    batches = [
        missing[i : i + MARKET_DATA_BATCH_SIZE]
        for i in range(0, len(missing), MARKET_DATA_BATCH_SIZE)
    ]
    if batches:
        try:
            async with httpx.AsyncClient(timeout=TIMEOUT_S) as http:
                token = await _tokens.get(http, secret, refresh)
                headers = {"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}
                gate = asyncio.Semaphore(MARKET_DATA_CONCURRENCY)

                async def run(batch: list[str]) -> None:
                    async with gate:
                        rows = await _fetch_market_batch(http, headers, batch)
                    expires_at = time.monotonic() + MARKET_DATA_TTL_S
                    for row in rows:
                        _market_cache[row["symbol"]] = (expires_at, row)
                        results[row["symbol"]] = row

                await asyncio.gather(*(run(batch) for batch in batches))
        except httpx.HTTPError as exc:
            raise TastytradeError(f"network error: {exc}") from exc
    return [results[symbol] for symbol in symbols]


_INSTRUMENT_TYPES = {
    "Equity": "stock",
    "Equity Option": "option",
    "Future": "future",
    "Future Option": "future option",
    "Cryptocurrency": "crypto",
}


def group_positions(items: list[dict]) -> list[dict]:
    grouped: dict[str, set[str]] = {}
    for item in items:
        if _num(item.get("quantity")) == 0:
            continue
        underlying = item.get("underlying-symbol") or item["symbol"]
        instrument = item.get("instrument-type", "")
        kind = _INSTRUMENT_TYPES.get(instrument, instrument.lower())
        grouped.setdefault(underlying, set()).add(kind)
    return [{"symbol": symbol, "types": sorted(types)} for symbol, types in sorted(grouped.items())]


async def _fetch_account_numbers(http: httpx.AsyncClient, headers: dict[str, str]) -> list[str]:
    resp = await _get_with_retry(http, f"{BASE_URL}/customers/me/accounts", {}, headers)
    return [item["account"]["account-number"] for item in _items(resp, "accounts")]


async def _fetch_account_positions(
    http: httpx.AsyncClient, headers: dict[str, str], account_number: str
) -> list[dict]:
    resp = await _get_with_retry(
        http, f"{BASE_URL}/accounts/{account_number}/positions", {}, headers
    )
    return _items(resp, "positions")


async def fetch_positions() -> list[dict]:
    secret, refresh = _settings()
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT_S) as http:
            token = await _tokens.get(http, secret, refresh)
            headers = {"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}
            accounts = await _fetch_account_numbers(http, headers)
            batches = await asyncio.gather(
                *(_fetch_account_positions(http, headers, account) for account in accounts)
            )
    except httpx.HTTPError as exc:
        raise TastytradeError(f"network error: {exc}") from exc
    return group_positions([item for batch in batches for item in batch])
