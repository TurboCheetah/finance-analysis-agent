from __future__ import annotations

from datetime import date
import json
from pathlib import Path

from sqlalchemy import func, select
from sqlalchemy.orm import Session
from typer.testing import CliRunner

from finance_analysis_agent.cli import app
from finance_analysis_agent.db.models import MetricObservation
from tests.seeds import _seed_account, _seed_transaction


def _seed_cashflow_data(session: Session) -> None:
    _seed_account(session, account_id="acct-cli", name="CLI Checking")
    _seed_transaction(
        session, transaction_id="txn-cli-income", account_id="acct-cli",
        posted_date=date(2026, 2, 10), amount="1000.00",
    )
    session.commit()


def test_reporting_generate_cli_writes_markdown_and_json_artifact(db_session: Session, tmp_path: Path) -> None:
    database_url = str(db_session.get_bind().engine.url)
    _seed_cashflow_data(db_session)

    output_path = tmp_path / "reporting-output.json"
    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "reporting",
            "generate",
            "--database-url",
            database_url,
            "--period-month",
            "2026-02",
            "--report-type",
            "cash_flow",
            "--actor",
            "cli-tester",
            "--reason",
            "cli test",
            "--output",
            str(output_path),
        ],
    )

    assert result.exit_code == 0
    assert "# Reporting Run Summary" in result.stdout
    assert output_path.exists()

    payload = json.loads(output_path.read_text(encoding="utf-8"))
    assert payload["report_types"] == ["cash_flow"]
    assert len(payload["reports"]) == 1
    assert payload["reports"][0]["report_type"] == "cash_flow"


def test_reporting_generate_cli_requires_budget_id_for_budget_vs_actual(db_session: Session) -> None:
    database_url = str(db_session.get_bind().engine.url)

    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "reporting",
            "generate",
            "--database-url",
            database_url,
            "--period-month",
            "2026-02",
            "--report-type",
            "budget_vs_actual",
        ],
    )

    assert result.exit_code == 1
    assert "budget_id is required when budget_vs_actual report is requested" in result.stderr


def test_reporting_generate_cli_supports_quality_trust_dashboard(db_session: Session, tmp_path: Path) -> None:
    database_url = str(db_session.get_bind().engine.url)
    _seed_cashflow_data(db_session)

    output_path = tmp_path / "quality-dashboard.json"
    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "reporting",
            "generate",
            "--database-url",
            database_url,
            "--period-month",
            "2026-02",
            "--report-type",
            "quality_trust_dashboard",
            "--actor",
            "cli-tester",
            "--reason",
            "quality cli test",
            "--output",
            str(output_path),
        ],
    )

    assert result.exit_code == 0
    payload = json.loads(output_path.read_text(encoding="utf-8"))
    assert payload["report_types"] == ["quality_trust_dashboard"]
    metric_run_id = payload["reports"][0]["payload_json"]["metric_run_id"]
    assert metric_run_id
    assert payload["reports"][0]["payload_json"]["metric_snapshot_id"]
    assert "quality_trust_dashboard" in result.stdout

    with Session(db_session.get_bind(), autoflush=False) as session:
        observation_count = session.scalar(
            select(func.count())
            .select_from(MetricObservation)
            .where(MetricObservation.run_id == metric_run_id)
        )
        assert observation_count is not None
        assert observation_count > 0
