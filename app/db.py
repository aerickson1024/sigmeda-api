"""MySQL connection pool, the option volume writer and the symbols table."""

import os
from datetime import date, datetime, time, timedelta
from pathlib import Path

import aiomysql
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

_pool: aiomysql.Pool | None = None

INSERT_OPTION_VOLUME = """
INSERT INTO option_volume_daily (symbol, trade_date, call_volume, put_volume)
VALUES (%s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
  call_volume = GREATEST(call_volume, VALUES(call_volume)),
  put_volume = GREATEST(put_volume, VALUES(put_volume))
"""

SELECT_AVERAGE_VOLUMES = """
SELECT symbol, AVG(call_volume) AS average_call_volume, AVG(put_volume) AS average_put_volume
FROM option_volume_daily
WHERE trade_date < %s
GROUP BY symbol
ORDER BY symbol
"""

SYMBOLS_UPSERT = """
INSERT INTO symbols (symbol, short_description, updated_date)
VALUES (%s, %s, %s)
ON DUPLICATE KEY UPDATE
  short_description = VALUES(short_description),
  updated_date = VALUES(updated_date)
"""

SYMBOLS_DELETE_STALE = "DELETE FROM symbols WHERE updated_date < %s"
SELECT_SYMBOL_NAMES = "SELECT symbol FROM symbols"
SELECT_SYMBOLS = "SELECT symbol, short_description FROM symbols ORDER BY symbol"
SYMBOLS_CHUNK_SIZE = 1000

INSERT_TABLE_UPDATE_LOG = """
INSERT INTO table_update_log (logged_at, table_name, success, message)
VALUES (%s, %s, %s, %s)
"""

SELECT_TABLE_UPDATE_LOG_FOR_DAY = """
SELECT id, logged_at, table_name, success, message
FROM table_update_log
WHERE logged_at >= %s AND logged_at < %s
ORDER BY logged_at, id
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
        await cur.execute(SELECT_AVERAGE_VOLUMES, (date.today(),))
        rows = await cur.fetchall()
    return [
        {
            "symbol": row["symbol"],
            "average_call_volume": round(float(row["average_call_volume"]), 2),
            "average_put_volume": round(float(row["average_put_volume"]), 2),
        }
        for row in rows
    ]


async def count_symbols() -> int:
    pool = await _get_pool()
    async with pool.acquire() as conn, conn.cursor() as cur:
        await cur.execute("SELECT COUNT(*) FROM symbols")
        (count,) = await cur.fetchone()
    return int(count)


async def fetch_symbol_rows() -> list[dict]:
    pool = await _get_pool()
    async with pool.acquire() as conn, conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(SELECT_SYMBOLS)
        return await cur.fetchall()


async def fetch_short_names(symbols: list[str]) -> dict[str, str | None]:
    if not symbols:
        return {}
    placeholders = ",".join(["%s"] * len(symbols))
    pool = await _get_pool()
    async with pool.acquire() as conn, conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(
            f"SELECT symbol, short_description FROM symbols WHERE symbol IN ({placeholders})",
            symbols,
        )
        rows = await cur.fetchall()
    return {row["symbol"]: row["short_description"] for row in rows}


async def sync_symbols(items: list[dict], today: date) -> dict[str, int]:
    """Upsert every item stamped with today, then delete rows not stamped today, in one transaction."""
    by_symbol = {
        item["symbol"]: (item["symbol"], item.get("short_description"), today) for item in items
    }
    rows = list(by_symbol.values())
    pool = await _get_pool()
    async with pool.acquire() as conn, conn.cursor() as cur:
        await cur.execute("START TRANSACTION")
        try:
            await cur.execute(SELECT_SYMBOL_NAMES)
            existing = {row[0] for row in await cur.fetchall()}
            for start in range(0, len(rows), SYMBOLS_CHUNK_SIZE):
                await cur.executemany(SYMBOLS_UPSERT, rows[start : start + SYMBOLS_CHUNK_SIZE])
            await cur.execute(SYMBOLS_DELETE_STALE, (today,))
            removed = cur.rowcount
            await cur.execute("COMMIT")
        except BaseException:
            await cur.execute("ROLLBACK")
            raise
    incoming = set(by_symbol)
    return {
        "inserted": len(incoming - existing),
        "updated": len(incoming & existing),
        "removed": removed,
    }


async def log_table_update(table_name: str, success: bool, message: str | None = None) -> None:
    try:
        pool = await _get_pool()
        async with pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute(
                INSERT_TABLE_UPDATE_LOG,
                (datetime.now(), table_name, success, message[:1024] if message else None),
            )
    except Exception as exc:
        print(f"[table-log] could not write {table_name} entry: {exc!r}", flush=True)


async def fetch_table_update_log(day: date) -> list[dict]:
    start = datetime.combine(day, time.min)
    pool = await _get_pool()
    async with pool.acquire() as conn, conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(SELECT_TABLE_UPDATE_LOG_FOR_DAY, (start, start + timedelta(days=1)))
        rows = await cur.fetchall()
    return [{**row, "success": bool(row["success"])} for row in rows]


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        _pool.close()
        await _pool.wait_closed()
        _pool = None
