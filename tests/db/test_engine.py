from __future__ import annotations

from finance_analysis_agent.db.engine import get_engine


def test_get_engine_reuses_same_instance_for_same_url() -> None:
    url = "sqlite:///tmp/test-cache.db"

    engine_a = get_engine(url)
    engine_b = get_engine(url)

    assert engine_a is engine_b


def test_get_engine_returns_distinct_instances_for_different_urls() -> None:
    first = get_engine("sqlite:///tmp/test-cache-a.db")
    second = get_engine("sqlite:///tmp/test-cache-b.db")

    assert first is not second


def test_sqlite_foreign_keys_on_every_connection(tmp_path) -> None:
    engine = get_engine(f"sqlite:///{tmp_path / 'db.sqlite'}")
    with engine.connect() as first, engine.connect() as second:
        for connection in (first, second):
            assert connection.exec_driver_sql("PRAGMA foreign_keys").scalar_one() == 1


def test_explicit_migration_target_overrides_environment(tmp_path, monkeypatch) -> None:
    from alembic import command
    from tests.helpers import alembic_config

    ambient = tmp_path / "ambient.db"
    target = tmp_path / "target.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{ambient}")
    command.upgrade(alembic_config(f"sqlite:///{target}"), "head")
    assert target.is_file()
    assert not ambient.exists()
