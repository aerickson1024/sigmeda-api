import asyncio
from contextlib import asynccontextmanager, suppress

from fastapi import BackgroundTasks, FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from pymysql import MySQLError

from app.analysis import analyze
from app.db import DatabaseNotConfigured, close_pool, fetch_average_volumes, fetch_symbol_rows
from app.db import _settings as _db_settings
from app.evaluation import evaluate
from app.option_job import claim, run_option_job
from app.option_volume import claim as claim_volume
from app.option_volume import run_option_volume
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
    scheduler = asyncio.create_task(run_scheduler())
    try:
        yield
    finally:
        scheduler.cancel()
        with suppress(asyncio.CancelledError):
            await scheduler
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
            await asyncio.sleep(5)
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


@app.post("/evaluate")
def evaluate_spreads(req: EvaluateRequest) -> dict:
    return evaluate(req)


@app.post("/analyze")
def analyze_spread(req: AnalyzeRequest) -> dict:
    return analyze(req)
