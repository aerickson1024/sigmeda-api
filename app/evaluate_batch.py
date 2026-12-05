"""Batch evaluate: five fetch workers keep DXLink sessions busy while one worker simulates each symbol as its chain is ready."""

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable

from app.evaluation import evaluate
from app.option_chain import (
    DXLINK_SESSION_LIMIT,
    SAMPLE_WINDOW_S,
    prepare_option_chain,
    stream_option_chain,
)
from app.schemas import EvaluateBatchRequest, EvaluateRequest, LiveEvaluateRequest, OptionChainRequest

Send = Callable[[dict], Awaitable[None]]


PREP_WORKERS = 3


async def run_evaluate_batch(req: EvaluateBatchRequest, send: Send) -> None:
    pending = deque(req.symbols)
    prepared: asyncio.Queue[tuple[OptionChainRequest, dict] | None] = asyncio.Queue(maxsize=DXLINK_SESSION_LIMIT)
    ready: asyncio.Queue[tuple[str, dict] | None] = asyncio.Queue()

    async def prep_worker() -> None:
        while pending:
            symbol = pending.popleft()
            await send({"type": "status", "symbol": symbol, "status": "loading"})
            request = OptionChainRequest(
                symbol=symbol,
                target_dte=req.target_dte,
                min_delta=req.min_delta,
                max_delta=req.max_delta,
                width=req.width,
                close_dte=req.close_dte,
            )
            try:
                item = await prepare_option_chain(request)
            except Exception as exc:
                await send({"type": "error", "symbol": symbol, "detail": str(exc)})
                continue
            await prepared.put((request, item))

    async def stream_worker() -> None:
        while (item := await prepared.get()) is not None:
            request, prep = item
            try:
                chain = await stream_option_chain(prep, request, SAMPLE_WINDOW_S)
            except Exception as exc:
                await send({"type": "error", "symbol": request.symbol, "detail": str(exc)})
                continue
            chain["legs"] = _legs(prep, chain)
            if not chain["strikes"]:
                await send(_result(request.symbol, chain, []))
                continue
            await ready.put((request.symbol, chain))

    async def simulate_worker() -> None:
        while (item := await ready.get()) is not None:
            symbol, chain = item
            await send({"type": "status", "symbol": symbol, "status": "simulating"})
            try:
                body = _evaluate_request(req, symbol, chain)
                result = await asyncio.to_thread(evaluate, body)
            except Exception as exc:
                await send({"type": "error", "symbol": symbol, "detail": str(exc)})
                continue
            await send(_result(symbol, chain, result["spreads"]))

    preppers = [asyncio.create_task(prep_worker()) for _ in range(PREP_WORKERS)]
    streamers = [asyncio.create_task(stream_worker()) for _ in range(DXLINK_SESSION_LIMIT)]
    simulator = asyncio.create_task(simulate_worker())
    tasks = (*preppers, *streamers, simulator)
    try:
        await asyncio.gather(*preppers)
        for _ in streamers:
            await prepared.put(None)
        await asyncio.gather(*streamers)
        await ready.put(None)
        await simulator
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    await send({"type": "complete"})


def _legs(prep: dict, chain: dict) -> list[dict]:
    return [
        {"strike": s["strike"], "streamer_symbol": prep["legs"][s["strike"]]}
        for s in chain["strikes"]
    ]


def _result(symbol: str, chain: dict, spreads: list) -> dict:
    return {
        "type": "result",
        "symbol": symbol,
        "expiration": chain["expiration"],
        "dte": chain["dte"],
        "realized_vol": chain["realized_vol"],
        "legs": chain.get("legs", []),
        "spreads": spreads,
    }


def _evaluate_request(req: EvaluateBatchRequest | LiveEvaluateRequest, symbol: str, chain: dict) -> EvaluateRequest:
    return EvaluateRequest(
        symbol=symbol,
        option_type="put_credit_vertical",
        width=req.width,
        dte=chain["dte"],
        close_dte=req.close_dte,
        strikes=chain["strikes"],
        spot=chain["spot"],
        risk_free_rate=req.risk_free_rate,
        dividend_yield=0.0,
        realized_vol=chain["realized_vol"],
        drift=req.drift,
        profit_target=req.profit_target,
        stop_loss=req.stop_loss,
        paths=req.paths,
    )
