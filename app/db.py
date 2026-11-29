"""MySQL connection pool and the option volume writer."""

import os
from datetime import date
from pathlib import Path

import aiomysql
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

_pool: aiomysql.Pool | None = None

INSERT_OPTION_VOLUME = """
INSERT INTO option_volume_daily (symbol, trade_date, call_volume, put_volume)
VALUES (%s, %s, %s, %s)
ON DUPLICATE KEY UPDATE symbol = symbol
"""

SELECT_AVERAGE_VOLUMES = """
SELECT symbol, AVG(call_volume) AS average_call_volume, AVG(put_volume) AS average_put_volume
FROM option_volume_daily
GROUP BY symbol
ORDER BY symbol
"""


class DatabaseNotConfigured(Exception):
    """Database settings are missing from the environment."""


def _settings() -> dict:
    keys = ("DB_HOST", "DB_PORT", "DB_USER", "DB_PASSWORD", "DB_NAME")
    values = {key: os.environ.get(key, "") for key in keys}
    missing = [key for key, value in values.items() if not value and key != "DB_PASSWORD"]
    if missing:
        raise DatabaseNotConfigured(f"set {', '.join(missing)}")
    return {
        "host": values["DB_HOST"],
        "port": int(values["DB_PORT"] or 3306),
        "user": values["DB_USER"],
        "password": values["DB_PASSWORD"],
        "db": values["DB_NAME"],
        "autocommit": True,
    }


async def _get_pool() -> aiomysql.Pool:
    global _pool
    if _pool is None:
        _pool = await aiomysql.create_pool(**_settings(), minsize=1, maxsize=4)
    return _pool


async def save_option_volume(symbol: str, trade_date: date, call_volume: int, put_volume: int) -> None:
    pool = await _get_pool()
    async with pool.acquire() as conn, conn.cursor() as cur:
        await cur.execute(INSERT_OPTION_VOLUME, (symbol, trade_date, call_volume, put_volume))


async def fetch_average_volumes() -> list[dict]:
    pool = await _get_pool()
    async with pool.acquire() as conn, conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(SELECT_AVERAGE_VOLUMES)
        rows = await cur.fetchall()
    return [
        {
            "symbol": row["symbol"],
            "average_call_volume": round(float(row["average_call_volume"]), 2),
            "average_put_volume": round(float(row["average_put_volume"]), 2),
        }
        for row in rows
    ]


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        _pool.close()
        await _pool.wait_closed()
        _pool = None
