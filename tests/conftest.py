import os
from collections.abc import Callable, Iterator

import pytest
from psycopg.conninfo import conninfo_to_dict

from hookgate import db

DB_URL = os.environ.get("HOOKGATE_TEST_DATABASE_URL", "")


def _require_test_database() -> str:
    if not DB_URL:
        pytest.skip("set HOOKGATE_TEST_DATABASE_URL to run the database tests")
    # The fixture drops the whole public schema; refuse anything not obviously a test DB.
    name = conninfo_to_dict(DB_URL).get("dbname", "")
    if not str(name).endswith("_test"):
        pytest.fail(f"refusing to reset database {name!r}: its name must end in _test")
    return DB_URL


@pytest.fixture
def database_url() -> str:
    """The test database's URL, for tests that start processes or create databases of their own."""
    return _require_test_database()


@pytest.fixture
def connect() -> Iterator[Callable[[], db.Conn]]:
    """Factory for extra connections (one per simulated worker); all closed at teardown."""
    url = _require_test_database()
    opened: list[db.Conn] = []

    def _open() -> db.Conn:
        c = db.connect(url)
        opened.append(c)
        return c

    yield _open
    for c in opened:
        c.close()


@pytest.fixture
def conn(connect: Callable[[], db.Conn]) -> db.Conn:
    c = connect()
    c.execute("DROP SCHEMA public CASCADE")
    c.execute("CREATE SCHEMA public")
    db.migrate(c)
    return c


def force_lease_expiry(conn: db.Conn, delivery_id: int) -> None:
    conn.execute(
        "UPDATE deliveries SET lease_expires_at = now() - interval '1 second' WHERE id = %s",
        (delivery_id,),
    )


def make_due(conn: db.Conn, delivery_id: int) -> None:
    conn.execute(
        "UPDATE deliveries SET next_attempt_at = now() - interval '1 second' WHERE id = %s",
        (delivery_id,),
    )
