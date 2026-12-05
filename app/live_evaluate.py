"""Live evaluate: stream 10 s averages per symbol group and simulate the latest snapshot per symbol until cancelled."""

import asyncio
from collections.abc import Awaitable, Callable

from app.evaluate_batch import _evaluate_request, _result
from app.evaluation import evaluate
from app.option_chain import DXLINK_SESSION_LIMIT, LIVE_WINDOW_S, stream_live_group
from app.schemas import LiveEvaluateRequest, LiveSymbol

Send = Callable[[dict], Awaitable[None]]

_running = False
LIVE_STAGGER_S = LIVE_WINDOW_S / DXLINK_SESSION_LIMIT


def claim() -> bool:
    global _running
    if _running:
        return False
    _running = True
    return True


def release() -> None:
    global _running
    _running = False


def _partition(symbols: list[LiveSymbol]) -> list[list[LiveSymbol]]:
    count = min(DXLINK_SESSION_LIMIT, len(symbols))
    return [symbols[i::count] for i in range(count)]


def _entries(group: list[LiveSymbol]) -> list[dict]:
    legs = [leg.streamer_symbol for live in group for leg in live.legs]
    underlyings = [live.symbol for live in group]
    return [{"type": "Greeks", "symbol": s} for s in legs] + [
        {"type": "Quote", "symbol": s} for s in legs + underlyings
    ]


def _live_chain(live: LiveSymbol, snapshot: dict[str, dict[str, float]]) -> dict | None:
    spot = snapshot.get(live.symbol, {}).get("mid")
    if spot is None or spot <= 0:
        return None
    strikes = []
    for leg in live.legs:
        values = snapshot.get(leg.streamer_symbol, {})
        if not {"delta", "iv", "mid"} <= values.keys() or values["iv"] <= 0:
            return None
        strikes.append({"strike": leg.strike, "mid": values["mid"], "iv": values["iv"], "delta": values["delta"]})
    return {
        "symbol": live.symbol,
        "expiration": live.expiration,
        "dte": live.dte,
        "spot": spot,
        "realized_vol": live.realized_vol,
        "strikes": strikes,
        "legs": [{"strike": leg.strike, "streamer_symbol": leg.streamer_symbol} for leg in live.legs],
    }


async def run_live_evaluate(req: LiveEvaluateRequest, send: Send) -> None:
    outbox: asyncio.Queue[dict] = asyncio.Queue()
    wake = asyncio.Event()
    pending: dict[str, dict] = {}
    counts = [0] * DXLINK_SESSION_LIMIT

    def emit(message: dict) -> None:
        outbox.put_nowait(message)

    def emit_subscriptions() -> None:
        emit({"type": "subscriptions", "active": sum(counts), "sessions": list(counts)})

    def window_handler(group: list[LiveSymbol]) -> Callable[[dict], None]:
        def on_window(snapshot: dict) -> None:
            for live in group:
                chain = _live_chain(live, snapshot)
                if chain is not None:
                    pending[live.symbol] = chain
            wake.set()
            emit_subscriptions()

        return on_window

    def count_handler(index: int) -> Callable[[int], None]:
        def on_subscriptions(count: int) -> None:
            counts[index] = count
            emit_subscriptions()

        return on_subscriptions

    async def sender() -> None:
        while True:
            await send(await outbox.get())

    async def simulator() -> None:
        while True:
            await wake.wait()
            wake.clear()
            while pending:
                symbol = next(iter(pending))
                chain = pending.pop(symbol)
                try:
                    body = _evaluate_request(req, symbol, chain)
                    result = await asyncio.to_thread(evaluate, body)
                except Exception as exc:
                    emit({"type": "error", "symbol": symbol, "detail": str(exc)})
                    continue
                emit({**_result(symbol, chain, result["spreads"]), "live": True})

    groups = _partition(req.symbols)
    tasks = [asyncio.create_task(sender()), asyncio.create_task(simulator())]
    tasks += [
        asyncio.create_task(stream_live_group(
            _entries(group), window_handler(group), count_handler(index), index * LIVE_STAGGER_S,
        ))
        for index, group in enumerate(groups)
    ]
    emit({"type": "live_started"})
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
