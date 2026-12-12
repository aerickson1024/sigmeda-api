import asyncio
import json
from contextlib import asynccontextmanager, suppress
from datetime import date

from fastapi import BackgroundTasks, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from pymysql import MySQLError

from app.analysis import analyze
from app.db import (
    DatabaseNotConfigured,
    close_pool,
    fetch_average_volumes,
    fetch_short_names,
    fetch_symbol_rows,
    fetch_table_update_log,
)
from app.db import _settings as _db_settings
from app.evaluate_batch import run_evaluate_batch
from app.evaluation import evaluate
from app.live_evaluate import claim as claim_live
from app.live_evaluate import release as release_live
from app.live_evaluate import run_live_evaluate
from app.mock_positions import generate_positions
from app.option_chain import DXLINK_SESSION_LIMIT, NoEligibleExpiration, fetch_option_chain
from app.option_job import claim, run_option_job
from app.option_volume import claim as claim_volume
from app.option_volume import run_option_volume, run_option_volume_scheduler
from app.schemas import (
    AnalyzeRequest,
    EvaluateBatchRequest,
    EvaluateRequest,
    LiveEvaluateRequest,
    MarketDataRequest,
    OptionChainRequest,
    OptionJobRequest,
)
from app.symbol_sync import run_scheduler
from app.tastytrade import (
    TastytradeError,
    TastytradeNotConfigured,
    _settings,
    fetch_market_data,
    fetch_positions,
)


@asynccontextmanager
async def lifespan(_: FastAPI):
    tasks = [
        asyncio.create_task(run_scheduler()),
        asyncio.create_task(run_option_volume_scheduler()),
    ]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError):
                await task
        await close_pool()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.websocket("/ws/health")
async def health_ws(ws: WebSocket) -> None:
    await ws.accept()
    try:
        while True:
            await ws.send_json({"status": "ok"})
            with suppress(TimeoutError):
                message = await asyncio.wait_for(ws.receive(), timeout=5)
                if message["type"] == "websocket.disconnect":
                    return
    except WebSocketDisconnect:
        pass


@app.get("/symbols")
async def symbols() -> dict:
    try:
        return {"items": await fetch_symbol_rows()}
    except DatabaseNotConfigured as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except MySQLError as exc:
        raise HTTPException(status_code=503, detail=f"database unavailable: {exc}") from exc


@app.get("/positions")
async def positions() -> dict:
    try:
        holdings = await fetch_positions()
        names = await fetch_short_names([holding["symbol"] for holding in holdings])
    except (TastytradeNotConfigured, DatabaseNotConfigured) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except TastytradeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except MySQLError as exc:
        raise HTTPException(status_code=503, detail=f"database unavailable: {exc}") from exc
    return {"items": [{**h, "short_name": names.get(h["symbol"])} for h in holdings]}


@app.get("/positions/mock")
def positions_mock() -> dict:
    return {"items": generate_positions()}


@app.post("/market-data")
async def market_data(req: MarketDataRequest) -> dict:
    try:
        return {"items": await fetch_market_data(req.symbols)}
    except TastytradeNotConfigured as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except TastytradeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.post("/streamer-symbols", status_code=202)
async def streamer_symbols(req: OptionJobRequest, background: BackgroundTasks) -> dict:
    try:
        _settings()
    except TastytradeNotConfigured as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    if not claim():
        raise HTTPException(status_code=409, detail="an option job is already running")
    background.add_task(run_option_job, req.symbols)
    return {"status": "started", "symbols": len(req.symbols)}


@app.post("/option-volume", status_code=202)
async def option_volume_job(req: MarketDataRequest, background: BackgroundTasks) -> dict:
    try:
        _settings()
        _db_settings()
    except (TastytradeNotConfigured, DatabaseNotConfigured) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    if not claim_volume(len(req.symbols)):
        raise HTTPException(status_code=409, detail="an option volume job is already running")
    background.add_task(run_option_volume, req.symbols)
    return {"status": "started", "symbols": len(req.symbols)}


@app.get("/option-volume")
async def option_volume_averages() -> list[dict]:
    try:
        return await fetch_average_volumes()
    except DatabaseNotConfigured as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except MySQLError as exc:
        raise HTTPException(status_code=503, detail=f"database unavailable: {exc}") from exc


@app.get("/table-update-log")
async def table_update_log(day: date = Query(alias="date")) -> dict:
    try:
        return {"items": await fetch_table_update_log(day)}
    except DatabaseNotConfigured as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except MySQLError as exc:
        raise HTTPException(status_code=503, detail=f"database unavailable: {exc}") from exc


@app.post("/option-chain")  # Deprecated: use /ws/evaluate.
async def option_chain(req: OptionChainRequest) -> dict:
    try:
        return await fetch_option_chain(req)
    except TastytradeNotConfigured as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except NoEligibleExpiration as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except TastytradeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.post("/evaluate")  # Deprecated: use /ws/evaluate.
def evaluate_spreads(req: EvaluateRequest) -> dict:
    return evaluate(req)


async def _until_disconnect(ws: WebSocket) -> None:
    message = await ws.receive()
    while message["type"] != "websocket.disconnect":
        message = await ws.receive()


@app.websocket("/ws/evaluate")
async def evaluate_batch_ws(ws: WebSocket) -> None:
    await ws.accept()
    try:
        req = EvaluateBatchRequest.model_validate(await ws.receive_json())
    except ValueError as exc:
        await ws.send_json({"type": "error", "detail": str(exc)})
        await ws.close()
        return
    batch = asyncio.create_task(run_evaluate_batch(req, ws.send_json))
    watcher = asyncio.create_task(_until_disconnect(ws))
    try:
        await asyncio.wait({batch, watcher}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        batch.cancel()
        watcher.cancel()
        await asyncio.gather(batch, watcher, return_exceptions=True)
        with suppress(RuntimeError, WebSocketDisconnect):
            await ws.close()


async def _next_control(ws: WebSocket) -> dict | None:
    while True:
        message = await ws.receive()
        if message["type"] == "websocket.disconnect":
            return None
        if message.get("text") is None:
            continue
        try:
            payload = json.loads(message["text"])
        except ValueError:
            continue
        if isinstance(payload, dict) and payload.get("type") == "stop":
            return payload


@app.websocket("/ws/evaluate/live")
async def evaluate_live_ws(ws: WebSocket) -> None:
    await ws.accept()
    try:
        req = LiveEvaluateRequest.model_validate(await ws.receive_json())
        _settings()
    except (ValueError, TastytradeNotConfigured) as exc:
        await ws.send_json({"type": "error", "detail": str(exc)})
        await ws.close()
        return
    if not claim_live():
        await ws.send_json({"type": "error", "detail": "a live run is already active"})
        await ws.close()
        return
    run = asyncio.create_task(run_live_evaluate(req, ws.send_json))
    control = asyncio.create_task(_next_control(ws))
    try:
        await asyncio.wait({run, control}, return_when=asyncio.FIRST_COMPLETED)
        stopped = control.done() and control.exception() is None and control.result() is not None
        if stopped:
            run.cancel()
            await asyncio.gather(run, return_exceptions=True)
            with suppress(RuntimeError, WebSocketDisconnect):
                await ws.send_json({"type": "subscriptions", "active": 0,
                                    "sessions": [0] * DXLINK_SESSION_LIMIT})
                await ws.send_json({"type": "stopped"})
    finally:
        run.cancel()
        control.cancel()
        await asyncio.gather(run, control, return_exceptions=True)
        release_live()
        with suppress(RuntimeError, WebSocketDisconnect):
            await ws.close()


@app.post("/analyze")
def analyze_spread(req: AnalyzeRequest) -> dict:
    return analyze(req)
