import random

from app.mock_positions import EQUITY_TYPES, generate_positions

ALLOWED_TYPES = {"stock", "option", "future", "future option", "crypto"}


def test_generate_positions_returns_at_least_25_items():
    assert len(generate_positions(random.Random(1))) >= 25


def test_generate_positions_symbols_are_unique_and_sorted():
    symbols = [item["symbol"] for item in generate_positions(random.Random(2))]
    assert len(set(symbols)) == len(symbols)
    assert symbols == sorted(symbols)


def test_generate_positions_items_have_exact_keys_and_valid_types():
    for item in generate_positions(random.Random(3)):
        assert set(item) == {"symbol", "short_name", "types"}
        assert item["types"]
        assert item["types"] == sorted(item["types"])
        assert set(item["types"]) <= ALLOWED_TYPES


def test_generate_positions_varies_types_across_equities():
    items = generate_positions(random.Random(4))
    equity_type_sets = {
        tuple(item["types"]) for item in items if set(item["types"]) <= set(EQUITY_TYPES)
    }
    assert len(equity_type_sets) > 1


def test_generate_positions_is_random_between_calls():
    first = generate_positions(random.Random(5))
    second = generate_positions(random.Random(6))
    assert first != second
