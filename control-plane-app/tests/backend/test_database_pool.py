"""DatabasePool — token renewal never closes connections other requests are using."""
import time
from unittest.mock import MagicMock, patch

import psycopg2
import pytest

from backend.database import DatabasePool


class FakePool:
    """Minimal psycopg2 ThreadedConnectionPool stand-in."""
    made = []

    def __init__(self, fail_first=False):
        self._pool, self._used, self.fail_first = [], set(), fail_first
        self.returned = []
        FakePool.made.append(self)

    def getconn(self):
        if self.fail_first:
            self.fail_first = False
            raise psycopg2.OperationalError("OAuth: User is not authorized")
        c = self._pool.pop() if self._pool else MagicMock(closed=0)
        self._used.add(c)
        return c

    def putconn(self, c, close=False):
        self._used.discard(c)
        self.returned.append((c, close))
        if close:
            c.close()
        else:
            self._pool.append(c)

    def closeall(self):
        for c in list(self._pool) + list(self._used):
            c.close()


@pytest.fixture(autouse=True)
def _fresh_pool():
    FakePool.made = []
    DatabasePool._pool, DatabasePool._created_at = None, 0.0
    yield
    DatabasePool._pool, DatabasePool._created_at = None, 0.0


def test_auth_failure_elsewhere_does_not_close_a_connection_in_use():
    first = FakePool()
    with patch.object(DatabasePool, "_create_pool", side_effect=[first, FakePool()]):
        with DatabasePool.get_connection() as busy:           # request A is mid-query …
            first.fail_first = True                            # … when the token expires
            with DatabasePool.get_connection() as other:       # request B renews the pool
                assert other is not busy
            busy.close.assert_not_called()                     # A's connection survives
        # A returns its connection to the retired pool: closed then, not reused
        assert first.returned[-1] == (busy, True)
    assert len(FakePool.made) == 2 and DatabasePool._pool is FakePool.made[1]


def test_pool_is_renewed_before_the_token_expires():
    with patch.object(DatabasePool, "_create_pool", side_effect=[FakePool(), FakePool()]):
        with DatabasePool.get_connection():
            pass
        old = DatabasePool._pool
        idle = old._pool[0]
        DatabasePool._created_at = time.time() - DatabasePool.POOL_MAX_AGE_S - 1
        with DatabasePool.get_connection():
            pass
    assert DatabasePool._pool is not old
    idle.close.assert_called_once()                            # retired pool's idle conns closed


def test_renewal_failure_keeps_serving_from_the_current_pool():
    with patch.object(DatabasePool, "_create_pool", side_effect=[FakePool(), Exception("token API down")]):
        with DatabasePool.get_connection():
            pass
        cur = DatabasePool._pool
        DatabasePool._created_at = time.time() - DatabasePool.POOL_MAX_AGE_S - 1
        with DatabasePool.get_connection():
            pass
    assert DatabasePool._pool is cur


def test_a_broken_connection_is_closed_not_returned_for_reuse():
    with patch.object(DatabasePool, "_create_pool", side_effect=[FakePool()]):
        with pytest.raises(psycopg2.OperationalError):
            with DatabasePool.get_connection() as c:
                raise psycopg2.OperationalError("server closed the connection unexpectedly")
    p = DatabasePool._pool
    assert p.returned[-1] == (c, True) and p is FakePool.made[0]   # pool kept: not an auth error
