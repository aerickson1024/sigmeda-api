import asyncio
from contextlib import asynccontextmanager, suppress

from fastapi import BackgroundTasks, FastAPI, HTTPException, Response, WebSocket, WebSocketDisconnect
from pymysql import MySQLError

from app.analysis import analyze
from app.db import DatabaseNotConfigured, close_pool, fetch_average_volumes, fetch_symbol_rows
from app.db import _settings as _db_settings
from app.evaluation import evaluate
from app.option_job import claim, run_option_job
from app.option_volume import claim as claim_volume
from app.option_volume import pending_symbols, run_option_volume, run_option_volume_scheduler
from app.schemas import AnalyzeRequest, EvaluateRequest, MarketDataRequest, OptionJobRequest
from app.symbol_sync import run_scheduler
from app.tastytrade import (
    TastytradeError,
    TastytradeNotConfigured,
    _settings,
    fetch_market_data,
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
async def option_volume_job(
    req: MarketDataRequest, background: BackgroundTasks, response: Response
) -> dict:
    try:
        _settings()
        _db_settings()
        pending, recorded = await pending_symbols(req.symbols)
    except (TastytradeNotConfigured, DatabaseNotConfigured) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except MySQLError as exc:
        raise HTTPException(status_code=503, detail=f"database unavailable: {exc}") from exc
    if not pending:
        response.status_code = 200
        return {"status": "nothing to do", "symbols": 0, "already_recorded": recorded}
    if not claim_volume(len(pending)):
        raise HTTPException(status_code=409, detail="an option volume job is already running")
    background.add_task(run_option_volume, pending)
    return {"status": "started", "symbols": len(pending), "already_recorded": recorded}


@app.get("/option-volume")
async def option_volume_averages() -> list[dict]:
    try:
        return await fetch_average_volumes()
    except DatabaseNotConfigured as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except MySQLError as exc:
        raise HTTPException(status_code=503, detail=f"database unavailable: {exc}") from exc


@app.post("/evaluate")
def evaluate_spreads(req: EvaluateRequest) -> dict:
    return evaluate(req)


@app.post("/analyze")
def analyze_spread(req: AnalyzeRequest) -> dict:
    return analyze(req)
