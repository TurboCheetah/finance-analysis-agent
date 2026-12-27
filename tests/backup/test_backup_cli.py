from __future__ import annotations

import json
from pathlib import Path

from alembic import command
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from typer.testing import CliRunner

from finance_analysis_agent.cli import app
from finance_analysis_agent.db.models import Account, Transaction
from tests.backup.helpers import create_seeded_database
from tests.helpers import alembic_config


def test_backup_export_bundle_cli_writes_bundle_and_artifact(tmp_path: Path) -> None:
    database_url = create_seeded_database(tmp_path, filename="backup_cli_export.db")

    bundle_dir = tmp_path / "bundle"
    output_path = tmp_path / "backup-export-result.json"
    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "backup",
            "export-bundle",
            "--database-url",
            database_url,
            "--output-dir",
            str(bundle_dir),
            "--actor",
            "cli-tester",
            "--reason",
            "cli export",
            "--output",
            str(output_path),
        ],
    )

    assert result.exit_code == 0
    assert "# Backup Export Summary" in result.stdout
    assert (bundle_dir / "manifest.json").exists()
    assert (bundle_dir / "diagnostics.json").exists()
    assert (bundle_dir / "csv" / "transactions.csv").exists()
    assert output_path.exists()

    payload = json.loads(output_path.read_text(encoding="utf-8"))
    assert payload["manifest_path"].endswith("manifest.json")
    assert payload["table_row_counts"]["accounts"] == 1


def test_backup_restore_bundle_cli_restores_rows(tmp_path: Path) -> None:
    source_database_url = create_seeded_database(tmp_path, filename="backup_cli_source.db")

    bundle_dir = tmp_path / "bundle"
    export_output = tmp_path / "backup-export-result.json"
    restore_output = tmp_path / "backup-restore-result.json"
    target_database_url = f"sqlite:///{tmp_path / 'backup_cli_restored.db'}"

    runner = CliRunner()
    export_result = runner.invoke(
        app,
        [
            "backup",
            "export-bundle",
            "--database-url",
            source_database_url,
            "--output-dir",
            str(bundle_dir),
            "--output",
            str(export_output),
        ],
    )
    assert export_result.exit_code == 0

    restore_result = runner.invoke(
        app,
        [
            "backup",
            "restore-bundle",
            "--database-url",
            target_database_url,
            "--bundle-dir",
            str(bundle_dir),
            "--output",
            str(restore_output),
        ],
    )
    assert restore_result.exit_code == 0
    assert "# Backup Restore Summary" in restore_result.stdout
    assert restore_output.exists()

    engine = create_engine(target_database_url)
    with engine.connect() as connection:
        revision = connection.exec_driver_sql("SELECT version_num FROM alembic_version").scalar_one()
        assert revision == json.loads(restore_output.read_text())["db_schema_revision"]
    command.upgrade(alembic_config(target_database_url), "head")
    session_factory = sessionmaker(bind=engine, autoflush=False)
    session: Session = session_factory()
    try:
        account_ids = session.execute(select(Account.id).order_by(Account.id.asc())).scalars().all()
        transaction_ids = session.execute(select(Transaction.id).order_by(Transaction.id.asc())).scalars().all()
    finally:
        session.close()
        engine.dispose()

    assert account_ids == ["acct-main"]
    assert transaction_ids == ["txn-1", "txn-2"]


def test_export_result_cannot_overwrite_bundle(tmp_path):
    source_url = create_seeded_database(tmp_path, filename="source.db")
    bundle = tmp_path / "bundle"
    result = CliRunner().invoke(app, [
        "backup", "export-bundle", "--database-url", source_url, "--output-dir", str(bundle),
        "--output", str(bundle / "manifest.json"),
    ])
    assert result.exit_code == 1
    assert "outside" in result.output
    assert not bundle.exists()


def test_restore_summary_failures_distinguish_commit_state(tmp_path, monkeypatch):
    source_url = create_seeded_database(tmp_path, filename="source.db")
    target_url = create_seeded_database(tmp_path, filename="target.db")
    bundle = tmp_path / "bundle"
    runner = CliRunner()
    result = runner.invoke(app, [
        "backup", "export-bundle", "--database-url", source_url, "--output-dir", str(bundle),
        "--output", str(tmp_path / "summary.json"),
    ])
    assert result.exit_code == 0
    with create_engine(target_url).begin() as connection:
        connection.exec_driver_sql("UPDATE accounts SET name='Original'")
    result = runner.invoke(app, [
        "backup", "restore-bundle", "--database-url", target_url, "--bundle-dir", str(bundle),
        "--allow-non-empty", "--output", str(tmp_path),
    ])
    assert result.exit_code == 1
    with create_engine(target_url).connect() as connection:
        assert connection.exec_driver_sql("SELECT name FROM accounts").scalar_one() == "Original"

    def fail_replace(self, destination):
        raise OSError("cannot publish")

    monkeypatch.setattr(Path, "replace", fail_replace)
    result = runner.invoke(app, [
        "backup", "restore-bundle", "--database-url", target_url, "--bundle-dir", str(bundle),
        "--allow-non-empty", "--output", str(tmp_path / "result.json"),
    ])
    assert result.exit_code == 1
    assert "Restore completed but could not publish summary" in result.output
    with create_engine(target_url).connect() as connection:
        assert connection.exec_driver_sql("SELECT name FROM accounts").scalar_one() == "Main Checking"


def test_export_summary_cannot_replace_sqlite_uri_database(tmp_path):
    create_seeded_database(tmp_path, filename="source.db")
    database = tmp_path / "source.db"
    before = database.read_bytes()
    result = CliRunner().invoke(app, [
        "backup", "export-bundle", "--database-url", f"sqlite:///file:{database}?uri=true",
        "--output-dir", str(tmp_path / "bundle"), "--output", str(database),
    ])
    assert result.exit_code == 1
    assert "must not replace the database" in result.output
    assert database.read_bytes() == before
