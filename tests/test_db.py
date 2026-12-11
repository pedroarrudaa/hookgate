import threading
from collections.abc import Callable

import pytest

from hookgate import db
from tests.conftest import DB_URL

pytestmark = pytest.mark.db


def test_each_thread_gets_its_own_connection(connect: Callable[[], db.Conn]) -> None:
    connect()  # skips the test when no database is configured
    pool = db.ThreadConnections(DB_URL)
    try:
        main = pool.get()
        assert pool.get() is main
        other: list[db.Conn] = []
        t = threading.Thread(target=lambda: other.append(pool.get()))
        t.start()
        t.join()
        assert other[0] is not main
    finally:
        pool.close_all()


def test_a_discarded_or_broken_connection_is_replaced(connect: Callable[[], db.Conn]) -> None:
    connect()
    pool = db.ThreadConnections(DB_URL)
    try:
        first = pool.get()
        pool.discard()
        assert first.closed
        second = pool.get()
        assert second is not first
        second.close()  # e.g. the server dropped it
        third = pool.get()
        assert third is not second
        assert third.execute("SELECT 1 AS one").fetchone() == {"one": 1}
    finally:
        pool.close_all()
