"""Option chain for one symbol: the expiration nearest a target DTE, the put strikes in a delta band, and the long legs for each spread."""

import asyncio
import json
import logging
import math
from collections.abc import Callable
from urllib.parse import quote

import httpx
import websockets
from websockets.exceptions import WebSocketException

from app.schemas import OptionChainRequest
from app.tastytrade import (
    BASE_URL,
    TIMEOUT_S,
    USER_AGENT,
    TastytradeError,
    _get_with_retry,
    _items,
    _num,
    _settings,
    _tokens,
    fetch_market_data,
)

STREAM_TIMEOUT_S = 15.0
SAMPLE_WINDOW_S = 5.0
LIVE_WINDOW_S = 10.0
LIVE_RECONNECT_MIN_S = 1.0
LIVE_RECONNECT_MAX_S = 30.0
DXLINK_SESSION_LIMIT = 5  # Tastytrade's cap on concurrent DXLink sessions per credentials
DXLINK_CLIENT_VERSION = "sigmeda-api/1.0"
STRIKE_ROUNDING = 4
EVENT_FIELDS = {
    "Greeks": ["eventSymbol", "delta", "volatility"],
    "Quote": ["eventSymbol", "bidPrice", "askPrice"],
}

logger = logging.getLogger(__name__)
_dxlink_sessions = asyncio.Semaphore(DXLINK_SESSION_LIMIT)


class _TimeAverage:
    """Time-weighted mean: each value counts for as long as it was the latest update."""

    def __init__(self) -> None:
        self._value = 0.0
        self._since = 0.0
        self._total = 0.0
        self._span = 0.0
        self._started = False

    def update(self, t: float, value: float) -> None:
        if self._started:
            self._total += self._value * (t - self._since)
            self._span += t - self._since
        self._started = True
        self._value, self._since = value, t

    def mean(self, end: float) -> float:
        total = self._total + self._value * (end - self._since)
        span = self._span + (end - self._since)
        return total / span if span > 0 else self._value

    def restart(self, t: float) -> "_TimeAverage":
        fresh = _TimeAverage()
        fresh.update(t, self._value)
        return fresh


class NoEligibleExpiration(Exception):
    """No expiration is later than the close DTE for this symbol."""


def select_expiration(expirations: list[dict], target_dte: int, min_dte_exclusive: int) -> dict | None:
    """Return the expiration nearest the target DTE, preferring the earlier one on a tie."""
    eligible = []
    for expiration in expirations:
        dte = expiration.get("days-to-expiration")
        if isinstance(dte, bool) or not isinstance(dte, int) or dte <= min_dte_exclusive:
            continue
        eligible.append(expiration)
    if not eligible:
        return None
    return min(
        eligible,
        key=lambda e: (abs(e["days-to-expiration"] - target_dte), e["days-to-expiration"]),
    )


def put_legs(expiration: dict) -> dict[float, str]:
    """Map each put strike to its streamer symbol."""
    legs: dict[float, str] = {}
    for strike in expiration.get("strikes", []):
        symbol = strike.get("put-streamer-symbol")
        price = _num(strike.get("strike-price"))
        if symbol and price is not None:
            legs[round(price, STRIKE_ROUNDING)] = symbol
    return legs


def select_strikes(
    legs: dict[float, str],
    quotes: dict[str, dict],
    min_delta: float,
    max_delta: float,
    width: float,
) -> list[dict]:
    """Return short puts with an absolute delta in the band, plus each short's long leg at strike minus width.

    quotes maps a streamer symbol to {"delta", "iv", "mid"}. A short put is kept only if its long leg is quoted.
    """
    selected: dict[float, dict] = {}
    for strike, symbol in legs.items():
        short = quotes.get(symbol)
        if short is None or short["iv"] <= 0 or not min_delta <= abs(short["delta"]) <= max_delta:
            continue
        long_strike = round(strike - width, STRIKE_ROUNDING)
        long_symbol = legs.get(long_strike)
        long = quotes.get(long_symbol) if long_symbol else None
        if long is None or long["iv"] <= 0:
            continue
        selected[strike] = {"strike": strike, **short}
        selected[long_strike] = {"strike": long_strike, **long}
    return [
        {"strike": row["strike"], "mid": row["mid"], "iv": row["iv"], "delta": row["delta"]}
        for _, row in sorted(selected.items())
    ]


async def _send(ws, message: dict) -> None:
    await ws.send(json.dumps(message))


def _decode_feed_data(data: list) -> list[tuple[str, dict]]:
    """Decode a FEED_DATA payload in FULL (dict list) or COMPACT ([type, flat values, ...]) form."""
    if data and isinstance(data[0], dict):
        # FULL events carry no eventType; the requested field names identify the type.
        events = []
        for e in data:
            if not isinstance(e, dict):
                continue
            event_type = "Greeks" if "delta" in e else "Quote" if "bidPrice" in e else None
            if event_type:
                events.append((event_type, e))
        return events
    events: list[tuple[str, dict]] = []
    for i in range(0, len(data) - 1, 2):
        event_type, values = data[i], data[i + 1]
        fields = EVENT_FIELDS.get(event_type)
        if fields is None or not isinstance(values, list):
            continue
        for j in range(0, len(values) - len(fields) + 1, len(fields)):
            events.append((event_type, dict(zip(fields, values[j : j + len(fields)]))))
    return events


def _record(averages: dict[str, dict[str, _TimeAverage]], event_type: str, event: dict, t: float) -> None:
    symbol = event.get("eventSymbol")
    if event_type == "Greeks":
        values = {"delta": _num(event.get("delta")), "iv": _num(event.get("volatility"))}
    else:
        bid, ask = _num(event.get("bidPrice")), _num(event.get("askPrice"))
        values = {"mid": (bid + ask) / 2 if bid is not None and ask is not None else None}
    legs = averages.setdefault(symbol, {})
    for name, value in values.items():
        if value is not None and not math.isnan(value):
            legs.setdefault(name, _TimeAverage()).update(t, value)


async def _stream_quotes(
    url: str, token: str, symbols: list[str], sample_seconds: float | None = None
) -> dict[str, dict]:
    """Collect Greeks and quotes over dxLink, or time-average them over sample_seconds when given."""
    wanted = set(symbols)
    greeks: dict[str, dict] = {}
    quotes: dict[str, dict] = {}
    seen: dict[str, int] = {}
    averages: dict[str, dict[str, _TimeAverage]] = {}
    loop = asyncio.get_running_loop()
    deadline = loop.time() + STREAM_TIMEOUT_S
    try:
        async with websockets.connect(url) as ws:
            await _send(ws, {"type": "SETUP", "channel": 0, "keepaliveTimeout": 60,
                             "acceptKeepaliveTimeout": 60, "version": DXLINK_CLIENT_VERSION})
            auth_sent = False
            channel_requested = False
            while loop.time() < deadline:
                try:
                    raw = await asyncio.wait_for(ws.recv(), deadline - loop.time())
                except TimeoutError:
                    break
                message = json.loads(raw)
                kind = message.get("type")
                seen[kind] = seen.get(kind, 0) + 1
                if kind == "AUTH_STATE":
                    state = message.get("state")
                    # dxLink reports UNAUTHORIZED before it accepts AUTH; only a repeat after AUTH fails.
                    if state == "UNAUTHORIZED" and not auth_sent:
                        await _send(ws, {"type": "AUTH", "channel": 0, "token": token})
                        auth_sent = True
                    elif state == "AUTHORIZED":
                        if not channel_requested:
                            await _send(ws, {"type": "CHANNEL_REQUEST", "channel": 1, "service": "FEED",
                                             "parameters": {"contract": "AUTO"}})
                            channel_requested = True
                    else:
                        raise TastytradeError("dxLink authorization failed")
                elif kind == "CHANNEL_OPENED" and message.get("channel") == 1:
                    await _send(ws, {"type": "FEED_SETUP", "channel": 1, "acceptAggregationPeriod": 0.5,
                                     "acceptDataFormat": "FULL",
                                     "acceptEventFields": {"Greeks": ["eventSymbol", "delta", "volatility"],
                                                           "Quote": ["eventSymbol", "bidPrice", "askPrice"]}})
                    await _send(ws, {"type": "FEED_SUBSCRIPTION", "channel": 1, "add": [
                        {"type": event_type, "symbol": symbol}
                        for symbol in symbols
                        for event_type in ("Greeks", "Quote")
                    ]})
                    if sample_seconds is not None:
                        deadline = loop.time() + sample_seconds
                elif kind == "KEEPALIVE":
                    await _send(ws, {"type": "KEEPALIVE", "channel": 0})
                elif kind == "ERROR":
                    raise TastytradeError(f"dxLink error: {message.get('error')}")
                elif kind == "FEED_DATA":
                    now = loop.time()
                    for event_type, event in _decode_feed_data(message.get("data", [])):
                        target = greeks if event_type == "Greeks" else quotes
                        target[event.get("eventSymbol")] = event
                        if sample_seconds is not None and now <= deadline:
                            _record(averages, event_type, event, now)
                    if sample_seconds is None and all(s in greeks and s in quotes for s in wanted):
                        break
    except (WebSocketException, OSError) as exc:
        raise TastytradeError(f"dxLink network error: {exc}") from exc

    logger.warning("dxLink: %d legs, %d greeks, %d quotes, messages %s", len(wanted), len(greeks), len(quotes), seen)
    if not greeks and not quotes:
        raise TastytradeError(f"dxLink returned no market data (messages {seen})")

    merged: dict[str, dict] = {}
    if sample_seconds is not None:
        for symbol in symbols:
            legs = averages.get(symbol, {})
            if all(name in legs for name in ("delta", "iv", "mid")):
                merged[symbol] = {name: legs[name].mean(deadline) for name in ("delta", "iv", "mid")}
        return merged
    for symbol in symbols:
        g, q = greeks.get(symbol), quotes.get(symbol)
        if not g or not q:
            continue
        delta = _num(g.get("delta"))
        iv = _num(g.get("volatility"))
        bid = _num(q.get("bidPrice"))
        ask = _num(q.get("askPrice"))
        if delta is None or iv is None or bid is None or ask is None:
            continue
        merged[symbol] = {"delta": delta, "iv": iv, "mid": (bid + ask) / 2}
    return merged


async def _realized_vol(http: httpx.AsyncClient, headers: dict[str, str], symbol: str) -> float:
    resp = await _get_with_retry(http, f"{BASE_URL}/market-metrics", {"symbols": symbol}, headers)
    items = _items(resp, "market-metrics")
    value = _num(items[0].get("historical-volatility-30-day")) if items else None
    if value is None or value <= 0:
        raise TastytradeError("no 30-day historical volatility for symbol")
    return value / 100  # Tastytrade reports this metric in percent, unlike the IV index.


async def prepare_option_chain(req: OptionChainRequest) -> dict:
    secret, refresh = _settings()
    symbol = req.symbol
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT_S) as http:
            token = await _tokens.get(http, secret, refresh)
            headers = {"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}

            chain_resp = await _get_with_retry(
                http, f"{BASE_URL}/option-chains/{quote(symbol, safe='')}/nested", {}, headers
            )
            if chain_resp.status_code == 404:
                raise NoEligibleExpiration("no option chain")
            expirations = [
                e for chain in _items(chain_resp, "option-chain") for e in chain.get("expirations", [])
            ]
            expiration = select_expiration(expirations, req.target_dte, req.close_dte)
            if expiration is None:
                raise NoEligibleExpiration("no expiration after the close DTE")

            legs = put_legs(expiration)
            realized_vol = await _realized_vol(http, headers, symbol)

            quote_resp = await _get_with_retry(http, f"{BASE_URL}/api-quote-tokens", {}, headers)
            if quote_resp.status_code != 200:
                raise TastytradeError(f"quote token request failed with HTTP {quote_resp.status_code}")
            token_data = quote_resp.json()["data"]
            streamer_url, stream_token = token_data["dxlink-url"], token_data["token"]
    except httpx.HTTPError as exc:
        raise TastytradeError(f"network error: {exc}") from exc

    spot_rows = await fetch_market_data([symbol])
    spot = spot_rows[0]["price"]
    if spot is None or spot <= 0:
        raise TastytradeError("no last price for symbol")
    return {
        "symbol": symbol,
        "expiration": expiration["expiration-date"],
        "dte": expiration["days-to-expiration"],
        "spot": spot,
        "realized_vol": realized_vol,
        "legs": legs,
        "streamer_url": streamer_url,
        "stream_token": stream_token,
    }


async def stream_option_chain(prepared: dict, req: OptionChainRequest, sample_seconds: float | None = None) -> dict:
    legs = prepared["legs"]
    quotes: dict[str, dict] = {}
    if legs:
        async with _dxlink_sessions:
            quotes = await _stream_quotes(
                prepared["streamer_url"], prepared["stream_token"], list(legs.values()), sample_seconds
            )
    strikes = select_strikes(legs, quotes, req.min_delta, req.max_delta, req.width)
    return {
        **{key: prepared[key] for key in ("symbol", "expiration", "dte", "spot", "realized_vol")},
        "strikes": strikes,
    }


async def fetch_option_chain(req: OptionChainRequest) -> dict:
    return await stream_option_chain(await prepare_option_chain(req), req)


async def fetch_streamer_credentials() -> tuple[str, str]:
    secret, refresh = _settings()
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT_S) as http:
            token = await _tokens.get(http, secret, refresh)
            headers = {"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}
            resp = await _get_with_retry(http, f"{BASE_URL}/api-quote-tokens", {}, headers)
    except httpx.HTTPError as exc:
        raise TastytradeError(f"network error: {exc}") from exc
    if resp.status_code != 200:
        raise TastytradeError(f"quote token request failed with HTTP {resp.status_code}")
    data = resp.json()["data"]
    return data["dxlink-url"], data["token"]


class _LiveWindow:
    """Fixed-length time-weighted windows; each value carries into the next window."""

    def __init__(self, start: float, length: float) -> None:
        self.length = length
        self.end = start + length
        self.averages: dict[str, dict[str, _TimeAverage]] = {}

    def close_due(self, now: float) -> list[dict[str, dict[str, float]]]:
        closed = []
        while now >= self.end:
            end = self.end
            closed.append({
                symbol: {name: avg.mean(end) for name, avg in legs.items()}
                for symbol, legs in self.averages.items()
            })
            self.averages = {
                symbol: {name: avg.restart(end) for name, avg in legs.items()}
                for symbol, legs in self.averages.items()
            }
            self.end += self.length
        return closed


async def _run_live_session(
    url: str,
    token: str,
    entries: list[dict],
    on_window: Callable[[dict], None],
    on_subscriptions: Callable[[int], None],
) -> None:
    loop = asyncio.get_running_loop()
    window: _LiveWindow | None = None
    try:
        async with websockets.connect(url) as ws:
            await _send(ws, {"type": "SETUP", "channel": 0, "keepaliveTimeout": 60,
                             "acceptKeepaliveTimeout": 60, "version": DXLINK_CLIENT_VERSION})
            auth_sent = False
            channel_requested = False
            while True:
                now = loop.time()
                if window is not None:
                    for snapshot in window.close_due(now):
                        on_window(snapshot)
                timeout = None if window is None else window.end - now
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout)
                except TimeoutError:
                    continue
                now = loop.time()
                if window is not None:
                    for snapshot in window.close_due(now):
                        on_window(snapshot)
                message = json.loads(raw)
                kind = message.get("type")
                if kind == "AUTH_STATE":
                    state = message.get("state")
                    if state == "UNAUTHORIZED" and not auth_sent:
                        await _send(ws, {"type": "AUTH", "channel": 0, "token": token})
                        auth_sent = True
                    elif state == "AUTHORIZED":
                        if not channel_requested:
                            await _send(ws, {"type": "CHANNEL_REQUEST", "channel": 1, "service": "FEED",
                                             "parameters": {"contract": "AUTO"}})
                            channel_requested = True
                    else:
                        raise TastytradeError("dxLink authorization failed")
                elif kind == "CHANNEL_OPENED" and message.get("channel") == 1:
                    await _send(ws, {"type": "FEED_SETUP", "channel": 1, "acceptAggregationPeriod": 0.5,
                                     "acceptDataFormat": "FULL",
                                     "acceptEventFields": {"Greeks": ["eventSymbol", "delta", "volatility"],
                                                           "Quote": ["eventSymbol", "bidPrice", "askPrice"]}})
                    await _send(ws, {"type": "FEED_SUBSCRIPTION", "channel": 1, "add": entries})
                    on_subscriptions(len(entries))
                    window = _LiveWindow(loop.time(), LIVE_WINDOW_S)
                elif kind == "KEEPALIVE":
                    await _send(ws, {"type": "KEEPALIVE", "channel": 0})
                elif kind == "ERROR":
                    raise TastytradeError(f"dxLink error: {message.get('error')}")
                elif kind == "FEED_DATA" and window is not None:
                    for event_type, event in _decode_feed_data(message.get("data", [])):
                        _record(window.averages, event_type, event, now)
    except (WebSocketException, OSError) as exc:
        raise TastytradeError(f"dxLink network error: {exc}") from exc


async def stream_live_group(
    entries: list[dict],
    on_window: Callable[[dict], None],
    on_subscriptions: Callable[[int], None],
    start_delay_s: float,
) -> None:
    """Hold one dxLink session and emit a window snapshot per cycle until cancelled."""
    loop = asyncio.get_running_loop()
    await asyncio.sleep(start_delay_s)
    delay = LIVE_RECONNECT_MIN_S
    while True:
        started = loop.time()
        try:
            async with _dxlink_sessions:
                url, token = await fetch_streamer_credentials()
                await _run_live_session(url, token, entries, on_window, on_subscriptions)
        except TastytradeError as exc:
            logger.warning("live dxLink session dropped: %s", exc)
        on_subscriptions(0)
        if loop.time() - started > LIVE_RECONNECT_MAX_S:
            delay = LIVE_RECONNECT_MIN_S
        await asyncio.sleep(delay)
        delay = min(delay * 2, LIVE_RECONNECT_MAX_S)
