from app.tastytrade import group_positions


def test_group_positions_groups_legs_by_underlying():
    items = [
        {"symbol": "SPY  261218P00095000", "underlying-symbol": "SPY", "instrument-type": "Equity Option", "quantity": "1"},
        {"symbol": "SPY  261218P00085000", "underlying-symbol": "SPY", "instrument-type": "Equity Option", "quantity": "1"},
        {"symbol": "SPY", "underlying-symbol": "SPY", "instrument-type": "Equity", "quantity": "10"},
    ]
    assert group_positions(items) == [{"symbol": "SPY", "types": ["option", "stock"]}]


def test_group_positions_skips_zero_quantity():
    items = [{"symbol": "AAPL", "underlying-symbol": "AAPL", "instrument-type": "Equity", "quantity": "0"}]
    assert group_positions(items) == []


def test_group_positions_falls_back_to_symbol_when_no_underlying():
    items = [{"symbol": "BTC/USD", "instrument-type": "Cryptocurrency", "quantity": "0.5"}]
    assert group_positions(items) == [{"symbol": "BTC/USD", "types": ["crypto"]}]


def test_group_positions_lowercases_unknown_instrument_types():
    items = [{"symbol": "XYZ", "instrument-type": "Bond", "quantity": "3"}]
    assert group_positions(items) == [{"symbol": "XYZ", "types": ["bond"]}]


def test_group_positions_sorts_by_symbol():
    items = [
        {"symbol": "MSFT", "instrument-type": "Equity", "quantity": "1"},
        {"symbol": "AAPL", "instrument-type": "Equity", "quantity": "1"},
    ]
    assert [row["symbol"] for row in group_positions(items)] == ["AAPL", "MSFT"]
