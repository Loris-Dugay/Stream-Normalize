import logging
import os
from contextlib import contextmanager
from typing import Any, Dict, Optional

from dotenv import load_dotenv
from psycopg2.pool import SimpleConnectionPool

load_dotenv()

logger = logging.getLogger(__name__)

_pool: Optional[SimpleConnectionPool] = None


def get_db_config() -> Dict[str, Any]:
    """
    Return the configuration of the db.
    First : env variable > default value
    """
    return {
        "host": os.getenv("DB_HOST", "localhost"),
        "database": os.getenv("DB_NAME", "trading_db"),
        "user": os.getenv("DB_USER", "trading_user"),
        "password": os.getenv("DB_PASSWORD", ""),
    }


def connect(
    config: Dict | None = None, minconn: int = 1, maxconn: int = 5
) -> SimpleConnectionPool:
    """
    Initialize (or return) a connection pool for the provided configuration.
    """
    if config is None:
        config = get_db_config()
    return init_pool(config, minconn=minconn, maxconn=maxconn)


def init_pool(config, minconn: int = 1, maxconn: int = 5) -> SimpleConnectionPool:
    global _pool

    if _pool is None:
        _pool = SimpleConnectionPool(minconn, maxconn, **config)
        logger.info("Initialized Postgresql connection pool.")
    return _pool


@contextmanager
def get_connection():
    if _pool is None:
        raise RuntimeError("Connection pool has not been initialized.")

    conn = _pool.getconn()
    try:
        yield conn
    finally:
        _pool.putconn(conn)


@contextmanager
def get_cursor(commit: bool = False):
    with get_connection() as conn:
        with conn.cursor() as cur:
            yield cur
            if commit:
                conn.commit()


def close_pool() -> None:
    global _pool

    if _pool:
        _pool.closeall()
        _pool = None
        logger.info("Closed Postgresql connection pool.")
