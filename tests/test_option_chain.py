from app.option_chain import _decode_feed_data, put_legs, select_expiration, select_strikes


def expiration(dte: int, date: str = "2026-12-18", strikes: list[dict] | None = None) -> dict:
    return {"expiration-date": date, "days-to-expiration": dte, "strikes": strikes or []}


def test_select_expiration_picks_nearest_to_target():
    expirations = [expiration(21), expiration(40), expiration(52)]
    assert select_expiration(expirations, 45, 21)["days-to-expiration"] == 40


def test_select_expiration_prefers_earlier_on_tie():
    expirations = [expiration(41), expiration(49)]
    assert select_expiration(expirations, 45, 21)["days-to-expiration"] == 41


def test_select_expiration_skips_dte_at_or_below_close():
    assert select_expiration([expiration(21), expiration(10)], 45, 21) is None


def test_select_expiration_ignores_booleans_and_missing_dte():
    expirations = [{"days-to-expiration": True}, {}, expiration(30)]
    assert select_expiration(expirations, 45, 21)["days-to-expiration"] == 30


def test_put_legs_maps_strike_to_streamer_symbol():
    exp = expiration(
        45,
        strikes=[
            {"strike-price": "95.0", "put-streamer-symbol": ".SPY_P95"},
            {"strike-price": "85.0", "put-streamer-symbol": None},
        ],
    )
    assert put_legs(exp) == {95.0: ".SPY_P95"}


def test_select_strikes_keeps_band_and_long_legs():
    legs = {95.0: "P95", 85.0: "P85", 90.0: "P90", 80.0: "P80"}
    quotes = {
        "P95": {"delta": -0.30, "iv": 0.25, "mid": 1.5},
        "P85": {"delta": -0.05, "iv": 0.30, "mid": 0.2},
        "P90": {"delta": -0.10, "iv": 0.28, "mid": 0.8},
        "P80": {"delta": -0.02, "iv": 0.32, "mid": 0.1},
    }
    strikes = select_strikes(legs, quotes, 0.20, 0.35, 10)
    assert [s["strike"] for s in strikes] == [85.0, 95.0]


def test_select_strikes_drops_short_without_long_leg():
    legs = {95.0: "P95"}
    quotes = {"P95": {"delta": -0.30, "iv": 0.25, "mid": 1.5}}
    assert select_strikes(legs, quotes, 0.20, 0.35, 10) == []


def test_select_strikes_uses_absolute_delta_band_edges():
    legs = {95.0: "P95", 85.0: "P85"}
    quotes = {
        "P95": {"delta": -0.20, "iv": 0.25, "mid": 1.5},
        "P85": {"delta": -0.35, "iv": 0.30, "mid": 0.2},
    }
    assert [s["strike"] for s in select_strikes(legs, quotes, 0.20, 0.35, 10)] == [85.0, 95.0]


def test_decode_feed_data_full_format_without_event_type():
    data = [
        {"eventSymbol": ".P", "delta": -0.3, "volatility": 0.2},
        {"eventSymbol": ".P", "bidPrice": 1.0, "askPrice": 1.2},
    ]
    assert _decode_feed_data(data) == [("Greeks", data[0]), ("Quote", data[1])]


def test_decode_feed_data_compact_format():
    data = ["Quote", [".P", 1.0, 1.2, ".Q", 0.5, 0.6], "Greeks", [".P", -0.3, 0.2]]
    events = _decode_feed_data(data)
    assert events[0] == ("Quote", {"eventSymbol": ".P", "bidPrice": 1.0, "askPrice": 1.2})
    assert events[1] == ("Quote", {"eventSymbol": ".Q", "bidPrice": 0.5, "askPrice": 0.6})
    assert events[2] == ("Greeks", {"eventSymbol": ".P", "delta": -0.3, "volatility": 0.2})
