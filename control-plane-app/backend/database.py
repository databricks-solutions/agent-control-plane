"""Database connection and query utilities for Lakebase PostgreSQL."""
import logging
import threading
import time
import psycopg2
from psycopg2 import pool
from psycopg2.extras import RealDictCursor
from typing import Optional, List, Dict, Any
from contextlib import contextmanager
from backend.config import settings, get_lakebase_password, get_lakebase_user

logger = logging.getLogger(__name__)

_SLOW_QUERY_THRESHOLD = 1.0  # seconds


class DatabasePool:
    """Connection pool for PostgreSQL.

    When running inside a Databricks App the Lakebase OAuth token is short-lived
    (~1 h) and is only checked when a connection opens. The pool is therefore swapped
    for one with a fresh token before the old token expires, and again if opening a
    connection fails anyway. A swapped-out pool is *retired*, never closed under its
    users: its idle connections close at once, connections still in use close when
    they are returned. (It used to closeall(), which closed connections other requests
    were in the middle of using → "cursor already closed" 500s.)
    """

    _pool: Optional[pool.ThreadedConnectionPool] = None
    _created_at: float = 0.0
    _lock = threading.Lock()
    POOL_MAX_AGE_S = 45 * 60   # comfortably inside the token's ~1 h lifetime

    @classmethod
    def _create_pool(cls) -> pool.ThreadedConnectionPool:
        """Create a new connection pool using a (possibly refreshed) password."""
        user = get_lakebase_user()
        logger.info("Creating Lakebase connection pool: host=%s, db=%s, user=%s",
                     settings.lakebase_dns, settings.lakebase_database, user)
        return pool.ThreadedConnectionPool(
            minconn=1,
            maxconn=10,
            host=settings.lakebase_dns,
            port=settings.lakebase_port,
            database=settings.lakebase_database,
            user=user,
            password=get_lakebase_password(),
            sslmode="require",
            connect_timeout=15,
            options="-c statement_timeout=30000",
        )

    @staticmethod
    def _retire(old: Optional[pool.ThreadedConnectionPool]) -> None:
        """Close a swapped-out pool's idle connections; in-use ones close on return."""
        if old is None:
            return
        try:
            for c in list(getattr(old, "_pool", [])):   # psycopg2's idle list
                try:
                    c.close()
                except Exception:
                    pass
            old._pool = []
        except Exception:
            pass

    @classmethod
    def _replace(cls, stale: Optional[pool.ThreadedConnectionPool] = None) -> pool.ThreadedConnectionPool:
        """New pool, unless another thread already replaced ``stale`` meanwhile."""
        with cls._lock:
            if cls._pool is not None and cls._pool is not stale:
                return cls._pool
            old = cls._pool
            cls._pool = cls._create_pool()
            cls._created_at = time.time()
        cls._retire(old)
        return cls._pool

    @classmethod
    def get_pool(cls) -> pool.ThreadedConnectionPool:
        """Get the pool, creating it, or renewing it before its token expires."""
        p = cls._pool
        if p is None:
            return cls._replace(None)
        if time.time() - cls._created_at > cls.POOL_MAX_AGE_S:
            try:
                return cls._replace(p)
            except Exception as exc:  # keep serving from the current pool meanwhile
                logger.warning("Lakebase pool renewal failed, keeping the current one: %s", exc)
        return p

    @classmethod
    @contextmanager
    def get_connection(cls):
        """Get a connection from the pool, auto-refreshing on auth failure."""
        p = cls.get_pool()
        try:
            conn = p.getconn()
        except psycopg2.OperationalError as exc:
            # Token likely expired – swap in a pool with a fresh token
            logger.warning("Lakebase connection failed (refreshing pool): %s", exc)
            p = cls._replace(p)
            conn = p.getconn()
        broken = False
        try:
            yield conn
        except psycopg2.OperationalError as exc:
            # This connection is unusable; renew the pool only for an auth error.
            broken = True
            logger.warning("Lakebase mid-query error: %s", exc)
            if "authoriz" in str(exc).lower() or "password" in str(exc).lower():
                cls._replace(p)
            raise
        finally:
            try:
                # A connection from a retired pool (or a broken one) is closed, not reused.
                p.putconn(conn, close=broken or p is not cls._pool or bool(conn.closed))
            except Exception:
                pass

    @classmethod
    def close_pool(cls):
        """Close all connections in the pool (shutdown / tests)."""
        with cls._lock:
            old, cls._pool = cls._pool, None
        if old:
            try:
                old.closeall()
            except Exception:
                pass


def execute_query(query: str, params: Optional[tuple] = None) -> List[Dict[str, Any]]:
    """
    Execute a SELECT query and return results as list of dictionaries.

    Args:
        query: SQL query string
        params: Query parameters tuple

    Returns:
        List of dictionaries with query results
    """
    t0 = time.monotonic()
    with DatabasePool.get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(query, params)
            rows = [dict(row) for row in cur.fetchall()]
    elapsed = time.monotonic() - t0
    if elapsed > _SLOW_QUERY_THRESHOLD:
        logger.warning("Slow query (%.2fs, %d rows): %s", elapsed, len(rows), query[:200])
    return rows


def execute_one(query: str, params: Optional[tuple] = None) -> Optional[Dict[str, Any]]:
    """
    Execute a SELECT query and return a single result.
    
    Args:
        query: SQL query string
        params: Query parameters tuple
        
    Returns:
        Dictionary with query result or None
    """
    results = execute_query(query, params)
    return results[0] if results else None


def execute_update(query: str, params: Optional[tuple] = None) -> int:
    """
    Execute an INSERT/UPDATE/DELETE query.

    Args:
        query: SQL query string
        params: Query parameters tuple

    Returns:
        Number of rows affected
    """
    t0 = time.monotonic()
    with DatabasePool.get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            conn.commit()
            rowcount = cur.rowcount
    elapsed = time.monotonic() - t0
    if elapsed > _SLOW_QUERY_THRESHOLD:
        logger.warning("Slow update (%.2fs, %d rows): %s", elapsed, rowcount, query[:200])
    return rowcount


def execute_many(query: str, params_list: List[tuple]) -> int:
    """
    Execute a query multiple times with different parameters.
    
    Args:
        query: SQL query string
        params_list: List of parameter tuples
        
    Returns:
        Number of rows affected
    """
    with DatabasePool.get_connection() as conn:
        with conn.cursor() as cur:
            cur.executemany(query, params_list)
            conn.commit()
            return cur.rowcount
