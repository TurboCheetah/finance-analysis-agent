from __future__ import annotations

from functools import cache
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from alembic import command
from alembic.config import Config

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def alembic_config(database_url: str) -> Config:
    config = Config(str(PROJECT_ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))
    config.set_main_option("sqlalchemy.url", database_url)
    return config


@cache
def _migrated_database() -> bytes:
    """Migrate once per test process. Only the pristine, closed SQLite file is shared."""
    with TemporaryDirectory() as directory:
        template = Path(directory) / "template.db"
        url = f"sqlite:///{template}"
        # Alembic gives DATABASE_URL precedence over the configured test path.
        with patch.dict(os.environ, DATABASE_URL=url):
            command.upgrade(alembic_config(url), "head")
        return template.read_bytes()


def create_database(tmp_path: Path, *, filename: str) -> str:
    database_file = tmp_path / filename
    data = _migrated_database()
    with database_file.open("xb") as database:
        database.write(data)
    return f"sqlite:///{database_file}"
