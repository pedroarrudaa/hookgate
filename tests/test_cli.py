import pytest

from hookgate import db, signing, store
from hookgate.cli import main, new_secret
from tests.conftest import DB_URL


def test_new_secrets_are_valid_and_distinct() -> None:
    a, b = new_secret(), new_secret()
    assert a != b
    assert len(signing.decode_secret(a)) == 32


def test_no_database_is_a_usage_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HOOKGATE_DATABASE_URL", raising=False)
    with pytest.raises(SystemExit) as exc:
        main(["migrate"])
    assert exc.value.code == 2


@pytest.mark.db
def test_set_up_a_source_and_a_destination(
    conn: db.Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["--database-url", DB_URL, "migrate"]) == 0
    assert "up to date" in capsys.readouterr().out

    assert main(["--database-url", DB_URL, "add-source", "billing"]) == 0
    out = capsys.readouterr().out
    printed = out.split("secret (give it to the sender): ")[1].strip()
    assert store.source_secrets(conn, "billing") == [printed]

    url = "https://receiver.example.test/hook"
    assert main(["--database-url", DB_URL, "add-destination", "billing", url]) == 0
    assert f"billing -> {url}" in capsys.readouterr().out
    row = conn.execute("SELECT url, max_attempts FROM destinations").fetchone()
    assert row == {"url": url, "max_attempts": 12}


@pytest.mark.db
def test_a_malformed_secret_is_refused(conn: db.Conn, capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["--database-url", DB_URL, "add-source", "billing", "--secret", "whsec_short"])
    assert code == 1
    assert "secret" in capsys.readouterr().err
    assert store.source_secrets(conn, "billing") is None
