import asyncio

from app import evaluate_batch
from app.schemas import EvaluateBatchRequest
from app.tastytrade import TastytradeError


def request(symbols: list[str]) -> EvaluateBatchRequest:
    return EvaluateBatchRequest(
        symbols=symbols,
        min_delta=0.20,
        max_delta=0.35,
        width=10,
        close_dte=21,
        risk_free_rate=0.05,
        drift=0.08,
        profit_target=0.5,
        paths=1000,
    )


def chain(symbol: str, strikes: list[dict] | None = None) -> dict:
    if strikes is None:
        strikes = [{"strike": 95.0, "mid": 1.5, "iv": 0.25, "delta": -0.3}]
    return {
        "symbol": symbol,
        "expiration": "2026-12-18",
        "dte": 45,
        "spot": 100.0,
        "realized_vol": 0.2,
        "strikes": strikes,
    }


class Recorder:
    def __init__(self) -> None:
        self.messages: list[dict] = []

    async def send(self, message: dict) -> None:
        self.messages.append(message)


def stub_chain(monkeypatch, stream) -> None:
    async def prepare(req):
        return {"legs": {95.0: f"{req.symbol}-95"}}

    monkeypatch.setattr(evaluate_batch, "prepare_option_chain", prepare)
    monkeypatch.setattr(evaluate_batch, "stream_option_chain", stream)


def stub_evaluate(monkeypatch, calls: list[str]) -> None:
    def fake(body):
        calls.append(body.symbol)
        return {"spreads": []}

    monkeypatch.setattr(evaluate_batch, "evaluate", fake)


def test_never_more_than_five_chain_fetches_in_flight(monkeypatch):
    state = {"in_flight": 0, "peak": 0}

    async def stream(prep, req, sample_seconds):
        state["in_flight"] += 1
        state["peak"] = max(state["peak"], state["in_flight"])
        try:
            await asyncio.sleep(0.01)
            return chain(req.symbol)
        finally:
            state["in_flight"] -= 1

    stub_chain(monkeypatch, stream)
    stub_evaluate(monkeypatch, [])
    recorder = Recorder()
    symbols = [f"S{i:02d}" for i in range(12)]

    asyncio.run(evaluate_batch.run_evaluate_batch(request(symbols), recorder.send))

    results = [m for m in recorder.messages if m["type"] == "result"]
    assert state["peak"] == 5
    assert sorted(m["symbol"] for m in results) == sorted(symbols)
    assert recorder.messages[-1] == {"type": "complete"}


def test_failing_symbol_does_not_stop_the_others(monkeypatch):
    async def stream(prep, req, sample_seconds):
        if req.symbol == "BBB":
            raise TastytradeError("boom")
        return chain(req.symbol)

    stub_chain(monkeypatch, stream)
    stub_evaluate(monkeypatch, [])
    recorder = Recorder()

    asyncio.run(evaluate_batch.run_evaluate_batch(request(["AAA", "BBB", "CCC"]), recorder.send))

    errors = [m for m in recorder.messages if m["type"] == "error"]
    results = sorted(m["symbol"] for m in recorder.messages if m["type"] == "result")
    assert errors == [{"type": "error", "symbol": "BBB", "detail": "boom"}]
    assert results == ["AAA", "CCC"]
    assert recorder.messages[-1] == {"type": "complete"}


def test_empty_chain_skips_simulation(monkeypatch):
    async def stream(prep, req, sample_seconds):
        return chain(req.symbol, strikes=[])

    calls: list[str] = []
    stub_chain(monkeypatch, stream)
    stub_evaluate(monkeypatch, calls)
    recorder = Recorder()

    asyncio.run(evaluate_batch.run_evaluate_batch(request(["AAA"]), recorder.send))

    assert calls == []
    result = next(m for m in recorder.messages if m["type"] == "result")
    assert result["spreads"] == []


def test_cancel_stops_pending_work_and_releases_sessions(monkeypatch):
    state = {"in_flight": 0}

    async def stream(prep, req, sample_seconds):
        state["in_flight"] += 1
        try:
            await asyncio.sleep(10)
            return chain(req.symbol)
        finally:
            state["in_flight"] -= 1

    stub_chain(monkeypatch, stream)
    stub_evaluate(monkeypatch, [])
    recorder = Recorder()

    async def main():
        task = asyncio.create_task(evaluate_batch.run_evaluate_batch(request(["A", "B", "C", "D", "E", "F"]), recorder.send))
        await asyncio.sleep(0.05)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(main())

    assert state["in_flight"] == 0
    assert {"type": "complete"} not in recorder.messages
