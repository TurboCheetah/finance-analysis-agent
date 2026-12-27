from logging.config import fileConfig
import os
from contextlib import nullcontext

from sqlalchemy import engine_from_config
from sqlalchemy import pool

from alembic import context
from finance_analysis_agent.db.base import Base
from finance_analysis_agent.db.engine import DEFAULT_DATABASE_URL
import finance_analysis_agent.db.models  # noqa: F401

config = context.config
url = config.get_main_option("sqlalchemy.url") or os.getenv("DATABASE_URL") or DEFAULT_DATABASE_URL

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode.

    This configures the context with just a URL
    and not an Engine, though an Engine is acceptable
    here as well.  By skipping the Engine creation
    we don't even need a DBAPI to be available.

    Calls to context.execute() here emit the given string to the
    script output.

    """
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode.

    In this scenario we need to create an Engine
    and associate a connection with the context.

    """
    connection = config.attributes.get("connection")
    if connection is None:
        settings = config.get_section(config.config_ini_section, {})
        settings["sqlalchemy.url"] = url
        engine = engine_from_config(settings, prefix="sqlalchemy.", poolclass=pool.NullPool)
        context_manager = engine.connect()
    else:
        context_manager = nullcontext(connection)

    with context_manager as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            compare_type=True,
        )
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
