from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
import structlog

from pipeline.settings import get_settings

log = structlog.get_logger(__name__)

_pool: asyncpg.Pool | None = None


async def init_pool() -> asyncpg.Pool:
    global _pool
    if _pool is not None:
        return _pool

    settings = get_settings()
    _pool = await asyncpg.create_pool(
        dsn=settings.asyncpg_dsn,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        command_timeout=30,
        # pgbouncer transaction mode: disable per-conn statement cache
        statement_cache_size=0,
        server_settings={"jit": "off"},
    )
    log.info(
        "db_pool_initialized",
        min=settings.db_pool_min_size,
        max=settings.db_pool_max_size,
        host=settings.db_host,
        port=settings.db_port,
    )
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None
        log.info("db_pool_closed")


def get_pool() -> asyncpg.Pool:
    if _pool is None:
        raise RuntimeError("DB pool not initialized; call init_pool() first")
    return _pool


@asynccontextmanager
async def acquire() -> AsyncIterator[asyncpg.Connection]:
    async with get_pool().acquire() as conn:
        yield conn


@asynccontextmanager
async def transaction() -> AsyncIterator[asyncpg.Connection]:
    async with acquire() as conn:
        async with conn.transaction():
            yield conn
