import asyncio

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from app import live_evaluate, main
from app.live_evaluate import _entries, _live_chain, _partition, claim as claim_live, release as release_live
from app.schemas import LiveEvaluateRequest

client = TestClient(main.app)

GOOD_LEG = {"delta": -0.3, "iv": 0.25, "mid": 1.5}
SNAPSHOT = {"AAA": {"mid": 100.0}, ".AAA95": GOOD_LEG}

LIVE_PAYLOAD = {
    "symbols": [{
        "symbol": "AAA",
        "expiration": "2026-12-18",
        "dte": 45,
        "realized_vol": 0.2,
        "legs": [{"strike": 95.0, "streamer_symbol": ".AAA95"}],
    }],
    "width": 5,
    "close_dte": 21,
    "risk_free_rate": 0.05,
    "drift": 0.08,
    "profit_target": 0.5,
    "paths": 1000,
}


def live_request(symbols=("AAA",)) -> LiveEvaluateRequest:
    payload = {**LIVE_PAYLOAD, "symbols": [
        {**LIVE_PAYLOAD["symbols"][0], "symbol": name, "legs": [
            {"strike": 95.0, "streamer_symbol": f".{name}95"},
        ]}
        for name in symbols
    ]}
    return LiveEvaluateRequest.model_validate(payload)


@pytest.fixture(autouse=True)
def reset_guard():
    release_live()
    yield
    release_live()


def test_partition_spreads_symbols_across_sessions():
    symbols = live_request([f"S{i}" for i in range(7)]).symbols
    groups = _partition(symbols)
    assert len(groups) == 5
    assert sorted(s.symbol for g in groups for s in g) == sorted(s.symbol for s in symbols)
    assert len(_partition(symbols[:2])) == 2


def test_entries_cover_greeks_and_quotes():
    entries = _entries(live_request(["AAA", "BBB"]).symbols)
    greeks = [e["symbol"] for e in entries if e["type"] == "Greeks"]
    quotes = [e["symbol"] for e in entries if e["type"] == "Quote"]
    assert greeks == [".AAA95", ".BBB95"]
    assert sorted(quotes) == sorted([".AAA95", ".BBB95", "AAA", "BBB"])


def test_live_chain_requires_complete_legs():
    live = live_request().symbols[0]
    assert _live_chain(live, {"AAA": {"mid": 100.0}}) is None
    assert _live_chain(live, {"AAA": {"mid": 100.0}, ".AAA95": {**GOOD_LEG, "iv": 0.0}}) is None
    chain = _live_chain(live, SNAPSHOT)
    assert chain["spot"] == 100.0
    assert chain["strikes"] == [{"strike": 95.0, "mid": 1.5, "iv": 0.25, "delta": -0.3}]


def test_claim_allows_one_run_at_a_time():
    assert claim_live() is True
    assert claim_live() is False
    release_live()
    assert claim_live() is True


def test_live_run_emits_subscriptions_and_result(monkeypatch):
    async def fake_stream(entries, on_window, on_subscriptions, start_delay_s):
        on_subscriptions(len(entries))
        on_window(SNAPSHOT)
        await asyncio.Event().wait()

    monkeypatch.setattr(live_evaluate, "stream_live_group", fake_stream)
    monkeypatch.setattr(live_evaluate, "evaluate", lambda body: {"spreads": []})

    async def main_run():
        messages: list[dict] = []

        async def send(message):
            messages.append(message)

        task = asyncio.create_task(live_evaluate.run_live_evaluate(live_request(), send))
        async def wait_for_result():
            while not any(m["type"] == "result" for m in messages):
                await asyncio.sleep(0.01)
        await asyncio.wait_for(wait_for_result(), 2)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return messages

    messages = asyncio.run(main_run())
    assert messages[0] == {"type": "live_started"}
    assert {"type": "subscriptions", "active": 3, "sessions": [3, 0, 0, 0, 0]} in messages
    result = next(m for m in messages if m["type"] == "result")
    assert result["symbol"] == "AAA"
    assert result["live"] is True


def test_latest_window_wins_before_simulation(monkeypatch):
    spots: list[float] = []

    async def fake_stream(entries, on_window, on_subscriptions, start_delay_s):
        on_window({"AAA": {"mid": 100.0}, ".AAA95": GOOD_LEG})
        on_window({"AAA": {"mid": 105.0}, ".AAA95": GOOD_LEG})
        await asyncio.Event().wait()

    def fake_evaluate(body):
        spots.append(body.spot)
        return {"spreads": []}

    monkeypatch.setattr(live_evaluate, "stream_live_group", fake_stream)
    monkeypatch.setattr(live_evaluate, "evaluate", fake_evaluate)

    async def main_run():
        messages: list[dict] = []

        async def send(message):
            messages.append(message)

        task = asyncio.create_task(live_evaluate.run_live_evaluate(live_request(), send))
        async def wait_for_result():
            while not any(m["type"] == "result" for m in messages):
                await asyncio.sleep(0.01)
        await asyncio.wait_for(wait_for_result(), 2)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(main_run())
    assert spots == [105.0]


def test_cancel_stops_streamers(monkeypatch):
    state = {"cancelled": False}

    async def fake_stream(entries, on_window, on_subscriptions, start_delay_s):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            state["cancelled"] = True
            raise

    monkeypatch.setattr(live_evaluate, "stream_live_group", fake_stream)

    async def main_run():
        task = asyncio.create_task(live_evaluate.run_live_evaluate(live_request(), lambda m: asyncio.sleep(0)))
        await asyncio.sleep(0.05)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(main_run())
    assert state["cancelled"] is True


def test_invalid_request_returns_error_and_closes():
    with client.websocket_connect("/ws/evaluate/live") as ws:
        ws.send_json({"symbols": []})
        assert ws.receive_json()["type"] == "error"
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_second_live_run_is_rejected(monkeypatch):
    monkeypatch.setattr(main, "_settings", lambda: ("secret", "refresh"))
    assert claim_live() is True
    with client.websocket_connect("/ws/evaluate/live") as ws:
        ws.send_json(LIVE_PAYLOAD)
        assert ws.receive_json() == {"type": "error", "detail": "a live run is already active"}


def test_stop_message_reports_zero_subscriptions_and_closes(monkeypatch):
    monkeypatch.setattr(main, "_settings", lambda: ("secret", "refresh"))

    async def fake_run(req, send):
        await send({"type": "live_started"})
        await asyncio.Event().wait()

    monkeypatch.setattr(main, "run_live_evaluate", fake_run)
    with client.websocket_connect("/ws/evaluate/live") as ws:
        ws.send_json(LIVE_PAYLOAD)
        assert ws.receive_json() == {"type": "live_started"}
        ws.send_json({"type": "stop"})
        assert ws.receive_json() == {"type": "subscriptions", "active": 0, "sessions": [0, 0, 0, 0, 0]}
        assert ws.receive_json() == {"type": "stopped"}
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()
    assert claim_live() is True
