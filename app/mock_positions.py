"""Random position data shaped like the /positions response, for UI development."""

import random

EQUITY_TYPES = ("stock", "option")
FUTURE_TYPES = ("future", "future option")
CRYPTO_TYPES = ("crypto",)

_POOL: list[tuple[str, str | None, tuple[str, ...]]] = [
    ("AAPL", "Apple Inc.", EQUITY_TYPES),
    ("MSFT", "Microsoft Corporation", EQUITY_TYPES),
    ("NVDA", "NVIDIA Corporation", EQUITY_TYPES),
    ("AMZN", "Amazon.com Inc.", EQUITY_TYPES),
    ("GOOGL", "Alphabet Inc. Class A", EQUITY_TYPES),
    ("META", "Meta Platforms Inc.", EQUITY_TYPES),
    ("TSLA", "Tesla Inc.", EQUITY_TYPES),
    ("AMD", "Advanced Micro Devices Inc.", EQUITY_TYPES),
    ("NFLX", "Netflix Inc.", EQUITY_TYPES),
    ("INTC", "Intel Corporation", EQUITY_TYPES),
    ("DIS", "Walt Disney Company", EQUITY_TYPES),
    ("BA", "Boeing Company", EQUITY_TYPES),
    ("JPM", "JPMorgan Chase & Co.", EQUITY_TYPES),
    ("BAC", "Bank of America Corp", EQUITY_TYPES),
    ("WMT", "Walmart Inc.", EQUITY_TYPES),
    ("KO", "Coca-Cola Company", EQUITY_TYPES),
    ("PEP", "PepsiCo Inc.", EQUITY_TYPES),
    ("MCD", "McDonald's Corporation", EQUITY_TYPES),
    ("NKE", "NIKE Inc.", EQUITY_TYPES),
    ("PYPL", "PayPal Holdings Inc.", EQUITY_TYPES),
    ("SQ", "Block Inc.", EQUITY_TYPES),
    ("COIN", "Coinbase Global Inc.", EQUITY_TYPES),
    ("PLTR", "Palantir Technologies Inc.", EQUITY_TYPES),
    ("SOFI", "SoFi Technologies Inc.", EQUITY_TYPES),
    ("F", "Ford Motor Company", EQUITY_TYPES),
    ("GM", "General Motors Company", EQUITY_TYPES),
    ("UBER", "Uber Technologies Inc.", EQUITY_TYPES),
    ("SHOP", "Shopify Inc.", EQUITY_TYPES),
    ("ROKU", "Roku Inc.", EQUITY_TYPES),
    ("SNAP", "Snap Inc.", EQUITY_TYPES),
    ("HOOD", "Robinhood Markets Inc.", EQUITY_TYPES),
    ("SPY", "SPDR S&P 500 ETF Trust", EQUITY_TYPES),
    ("QQQ", "Invesco QQQ Trust", EQUITY_TYPES),
    ("IWM", "iShares Russell 2000 ETF", EQUITY_TYPES),
    ("DIA", "SPDR Dow Jones Industrial Average ETF", EQUITY_TYPES),
    ("GLD", "SPDR Gold Shares", EQUITY_TYPES),
    ("TLT", "iShares 20+ Year Treasury Bond ETF", EQUITY_TYPES),
    ("XLF", "Financial Select Sector SPDR Fund", EQUITY_TYPES),
    ("XLE", "Energy Select Sector SPDR Fund", EQUITY_TYPES),
    ("ARKK", "ARK Innovation ETF", EQUITY_TYPES),
    ("SLV", "iShares Silver Trust", EQUITY_TYPES),
    ("EEM", "iShares MSCI Emerging Markets ETF", EQUITY_TYPES),
    ("BTC/USD", None, CRYPTO_TYPES),
    ("ETH/USD", None, CRYPTO_TYPES),
    ("SOL/USD", None, CRYPTO_TYPES),
    ("/ES", None, FUTURE_TYPES),
    ("/CL", None, FUTURE_TYPES),
    ("/GC", None, FUTURE_TYPES),
    ("/NQ", None, FUTURE_TYPES),
]


def generate_positions(rng: random.Random | None = None) -> list[dict]:
    rng = rng or random.Random()
    chosen = rng.sample(_POOL, rng.randint(25, 40))
    items = [
        {
            "symbol": symbol,
            "short_name": short_name,
            "types": sorted(rng.sample(choices, rng.randint(1, len(choices)))),
        }
        for symbol, short_name, choices in chosen
    ]
    return sorted(items, key=lambda item: item["symbol"])
