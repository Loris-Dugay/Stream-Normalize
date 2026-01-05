import logging
from contextlib import contextmanager
from typing import Optional

import psycopg2
from psycopg2.pool import SimpleConnectionPool

logger = logging.getLogger(__name__)

_pool: Optional[SimpleConnectionPool] = None


def connect(config, minconn: int = 1, maxconn: int = 5) -> SimpleConnectionPool:
    """
    Initialize (or return) a connection pool for the provided configuration.
    """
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


# def connect(config):
#     try:
#         with psycopg2.connect(**config) as conn:
#             print("Connected to the Postgresql server.")
#             return conn
#     except (psycopg2.DatabaseError, Exception) as error:
#         print(error)
