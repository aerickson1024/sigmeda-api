"""Batch evaluate: five fetch workers keep DXLink sessions busy while one worker simulates each symbol as its chain is ready."""

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable

from app.evaluation import evaluate
from app.option_chain import DXLINK_SESSION_LIMIT, fetch_option_chain
from app.schemas import EvaluateBatchRequest, EvaluateRequest, OptionChainRequest

Send = Callable[[dict], Awaitable[None]]


async def run_evaluate_batch(req: EvaluateBatchRequest, send: Send) -> None:
    pending = deque(req.symbols)
    ready: asyncio.Queue[tuple[str, dict] | None] = asyncio.Queue()

    async def fetch_worker() -> None:
        while pending:
            symbol = pending.popleft()
            await send({"type": "status", "symbol": symbol, "status": "loading"})
            try:
                chain = await fetch_option_chain(
                    OptionChainRequest(
                        symbol=symbol,
                        target_dte=req.target_dte,
                        min_delta=req.min_delta,
                        max_delta=req.max_delta,
                        width=req.width,
                        close_dte=req.close_dte,
                    )
                )
            except Exception as exc:
                await send({"type": "error", "symbol": symbol, "detail": str(exc)})
                continue
            if not chain["strikes"]:
                await send(_result(symbol, chain, []))
                continue
            await ready.put((symbol, chain))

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

    workers = [asyncio.create_task(fetch_worker()) for _ in range(DXLINK_SESSION_LIMIT)]
    simulator = asyncio.create_task(simulate_worker())
    try:
        await asyncio.gather(*workers)
        await ready.put(None)
        await simulator
    finally:
        for task in (*workers, simulator):
            task.cancel()
    await send({"type": "complete"})


def _result(symbol: str, chain: dict, spreads: list) -> dict:
    return {
        "type": "result",
        "symbol": symbol,
        "expiration": chain["expiration"],
        "dte": chain["dte"],
        "spreads": spreads,
    }


def _evaluate_request(req: EvaluateBatchRequest, symbol: str, chain: dict) -> EvaluateRequest:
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
