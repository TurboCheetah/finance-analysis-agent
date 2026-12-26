from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from finance_analysis_agent.db.models import (
    Account,
    ImportBatch,
    RawTransaction,
    ReviewItem,
    RunMetadata,
    Transaction,
)
from finance_analysis_agent.ingest.types import ConflictMode
from finance_analysis_agent.pdf_contract.adapter import DeterministicFakePdfSubagentAdapter
from finance_analysis_agent.pdf_contract.orchestrator import run_pdf_subagent_handoff
from finance_analysis_agent.pdf_contract.types import (
    PdfDiagnostics,
    PdfExtractedRow,
    PdfExtractionTier,
    PdfOrchestratorResult,
    PdfSubagentRequest,
    PdfSubagentResponse,
)
from finance_analysis_agent.pdf_extract.adapter import LayeredPdfSubagentAdapter


def _seed_account(session: Session, account_id: str = "acct-pdf") -> None:
    session.add(
        Account(
            id=account_id,
            name="Checking",
            type="checking",
            currency="USD",
            opened_at=None,
            closed_at=None,
            institution=None,
            metadata_json=None,
        )
    )
    session.commit()


def _request(statement_path: Path) -> PdfSubagentRequest:
    return PdfSubagentRequest(
        contract_version="1.0.0",
        statement_path=str(statement_path),
        account_id="acct-pdf",
        schema_version="1.0.0",
        actor="pdf-orchestrator-test",
        confidence_threshold=0.8,
        conflict_mode=ConflictMode.NORMAL,
        source_ref="fixtures/statement.pdf",
    )


def _response(rows: list[PdfExtractedRow], contract_version: str = "1.3.0") -> PdfSubagentResponse:
    return PdfSubagentResponse(
        contract_version=contract_version,
        subagent_version_hash="subagent-abc123",
        extraction_tiers_used=[PdfExtractionTier.TEXT_HEURISTIC],
        rows=rows,
        diagnostics=PdfDiagnostics(
            run_summary={"pages": 1},
            page_notes=[{"page_no": 1, "note": "ok"}],
        ),
    )


def test_valid_handoff_persists_run_metadata_and_ingests_rows(db_session: Session, tmp_path: Path) -> None:
    _seed_account(db_session)
    statement = tmp_path / "statement.pdf"
    statement.write_bytes(b"fake-pdf-content")

    adapter = DeterministicFakePdfSubagentAdapter(
        response=_response(
            [
                PdfExtractedRow(
                    account_id="acct-pdf",
                    posted_date=date(2026, 5, 1),
                    amount=Decimal("-4.25"),
                    currency="USD",
                    pending_status="posted",
                    confidence=0.95,
                    parse_status="parsed",
                    page_no=1,
                    row_no=1,
                    source_transaction_id="pdf-1",
                )
            ]
        )
    )

    result = run_pdf_subagent_handoff(_request(statement), adapter, db_session)
    db_session.commit()

    assert result.ok is True
    assert result.status == "success"
    assert result.batch_id is not None
    assert result.inserted_rows == 1
    assert result.skipped_rows == 0

    run_metadata = db_session.get(RunMetadata, result.run_metadata_id)
    assert run_metadata is not None
    assert run_metadata.status == "success"
    assert run_metadata.completed_at is not None
    assert run_metadata.diagnostics_json is not None
    assert run_metadata.diagnostics_json["contract_version_expected"] == "1.0.0"
    assert run_metadata.diagnostics_json["contract_version_received"] == "1.3.0"
    assert run_metadata.diagnostics_json["subagent_version_hash"] == "subagent-abc123"
    assert run_metadata.diagnostics_json["effective_threshold"]["row_confidence_threshold"] == 0.8
    assert run_metadata.diagnostics_json["threshold_source"] == "request.confidence_threshold"
    assert run_metadata.diagnostics_json["review_summary"]["total_items_created"] == 0

    assert db_session.scalar(select(func.count()).select_from(ImportBatch)) == 1
    assert db_session.scalar(select(func.count()).select_from(Transaction)) == 1
    assert db_session.scalar(select(func.count()).select_from(ReviewItem)) == 0


def test_invalid_request_fails_without_ingest(db_session: Session) -> None:
    request = PdfSubagentRequest(
        contract_version="1.0.0",
        statement_path="relative/path.pdf",
        account_id="acct-pdf",
        schema_version="1.0.0",
        actor="tester",
        confidence_threshold=0.8,
    )
    adapter = DeterministicFakePdfSubagentAdapter(error=RuntimeError("should not run"))

    result = run_pdf_subagent_handoff(request, adapter, db_session)
    db_session.commit()

    assert result.ok is False
    assert result.status == "failed"
    assert result.batch_id is None
    assert any(error.code == "request_invalid" for error in result.errors)
    assert db_session.scalar(select(func.count()).select_from(ImportBatch)) == 0

    run_metadata = db_session.get(RunMetadata, result.run_metadata_id)
    assert run_metadata is not None
    assert run_metadata.status == "failed"


def test_invalid_response_fails_without_ingest(db_session: Session, tmp_path: Path) -> None:
    _seed_account(db_session)
    statement = tmp_path / "statement.pdf"
    statement.write_bytes(b"fake-pdf-content")

    adapter = DeterministicFakePdfSubagentAdapter(
        response=PdfSubagentResponse(
            contract_version="1.0.0",
            subagent_version_hash="subagent-abc123",
            extraction_tiers_used=["bad-tier"],
            rows=[],
            diagnostics=PdfDiagnostics(),
        )
    )

    result = run_pdf_subagent_handoff(_request(statement), adapter, db_session)
    db_session.commit()

    assert result.ok is False
    assert result.status == "failed"
    assert any(error.code == "response_invalid" for error in result.errors)
    assert db_session.scalar(select(func.count()).select_from(ImportBatch)) == 0


def test_partial_rows_ingest_valid_rows_and_mark_warnings(db_session: Session, tmp_path: Path) -> None:
    _seed_account(db_session)
    statement = tmp_path / "statement.pdf"
    statement.write_bytes(b"fake-pdf-content")

    adapter = DeterministicFakePdfSubagentAdapter(
        response=_response(
            [
                PdfExtractedRow(
                    account_id="acct-pdf",
                    posted_date="2026-05-01",
                    amount="-10.00",
                    currency="USD",
                    pending_status="posted",
                    confidence=0.99,
                    parse_status="parsed",
                    row_no=1,
                    page_no=1,
                    source_transaction_id="row-1",
                ),
                PdfExtractedRow(
                    account_id="acct-pdf",
                    posted_date="2026-05-02",
                    amount="-11.00",
                    currency="USD",
                    pending_status="posted",
                    confidence=0.4,
                    parse_status="parsed",
                    row_no=2,
                    page_no=1,
                    source_transaction_id="row-2",
                ),
                PdfExtractedRow(
                    account_id="acct-pdf",
                    posted_date="2026-05-03",
                    amount="-12.00",
                    currency="USD",
                    pending_status="posted",
                    confidence=0.9,
                    parse_status="parse_error",
                    error_code="bad_date",
                    row_no=3,
                    page_no=1,
                    source_transaction_id="row-3",
                ),
            ]
        )
    )

    result = run_pdf_subagent_handoff(_request(statement), adapter, db_session)
    db_session.commit()

    assert result.ok is True
    assert result.status == "success_with_warnings"
    assert result.inserted_rows == 1
    assert result.skipped_rows == 2
    assert len(result.warnings) >= 2

    run_metadata = db_session.get(RunMetadata, result.run_metadata_id)
    assert run_metadata is not None
    assert run_metadata.status == "success_with_warnings"
    assert run_metadata.diagnostics_json is not None
    assert run_metadata.diagnostics_json["effective_threshold"]["row_confidence_threshold"] == 0.8
    assert run_metadata.diagnostics_json["effective_threshold"]["page_confidence_threshold"] == 0.75
    assert run_metadata.diagnostics_json["threshold_source"] == "request.confidence_threshold"
    assert run_metadata.diagnostics_json["row_summary"]["total_rows"] == 3
    assert run_metadata.diagnostics_json["row_summary"]["valid_rows"] == 1
    assert run_metadata.diagnostics_json["row_summary"]["skipped_rows"] == 2
    assert run_metadata.diagnostics_json["review_summary"]["total_items_created"] == 3
    assert run_metadata.diagnostics_json["review_summary"]["by_reason"]["low_confidence_row"] == 1
    assert run_metadata.diagnostics_json["review_summary"]["by_reason"]["parse_error_row"] == 1
    assert run_metadata.diagnostics_json["review_summary"]["by_reason"]["low_confidence_page"] == 1

    review_items = db_session.scalars(select(ReviewItem).order_by(ReviewItem.reason_code)).all()
    assert len(review_items) == 3
    assert {item.reason_code for item in review_items} == {
        "low_confidence_page",
        "low_confidence_row",
        "parse_error_row",
    }
    assert all(item.ref_table == "run_metadata" for item in review_items)
    assert all(item.ref_id == result.run_metadata_id for item in review_items)
    assert all(item.status == "to_review" for item in review_items)
    assert all(item.source == "pdf_extract" for item in review_items)


def test_rows_with_missing_confidence_are_skipped_by_threshold(
    db_session: Session, tmp_path: Path
) -> None:
    _seed_account(db_session)
    statement = tmp_path / "statement.pdf"
    statement.write_bytes(b"fake-pdf-content")

    adapter = DeterministicFakePdfSubagentAdapter(
        response=_response(
            [
                PdfExtractedRow(
                    account_id="acct-pdf",
                    posted_date=date(2026, 5, 4),
                    amount=Decimal("-9.99"),
                    currency="USD",
                    pending_status="posted",
                    confidence=None,
                    parse_status="parsed",
                    row_no=1,
                    page_no=1,
                    source_transaction_id="missing-conf-1",
                ),
            ]
        )
    )

    result = run_pdf_subagent_handoff(_request(statement), adapter, db_session)
    db_session.commit()

    assert result.ok is True
    assert result.status == "success_with_warnings"
    assert result.inserted_rows == 0
    assert result.skipped_rows == 1
    assert any("confidence threshold" in warning.message for warning in result.warnings)

    review_items = db_session.scalars(select(ReviewItem)).all()
    assert len(review_items) == 2
    assert {item.reason_code for item in review_items} == {"low_confidence_row", "low_confidence_page"}


def test_adapter_exception_returns_structured_failure(db_session: Session, tmp_path: Path) -> None:
    _seed_account(db_session)
    statement = tmp_path / "statement.pdf"
    statement.write_bytes(b"fake-pdf-content")

    adapter = DeterministicFakePdfSubagentAdapter(error=RuntimeError("adapter crashed"))

    result = run_pdf_subagent_handoff(_request(statement), adapter, db_session)
    db_session.commit()

    assert result.ok is False
    assert result.status == "failed"
    assert any(error.code == "adapter_failure" for error in result.errors)

    run_metadata = db_session.get(RunMetadata, result.run_metadata_id)
    assert run_metadata is not None
    assert run_metadata.status == "failed"


def test_start_run_accepts_string_modes_without_crashing(db_session: Session, tmp_path: Path) -> None:
    _seed_account(db_session)
    statement = tmp_path / "statement.pdf"
    statement.write_bytes(b"fake-pdf-content")

    # Intentionally provide string values to ensure run metadata setup is resilient.
    request = PdfSubagentRequest(
        contract_version="1.0.0",
        statement_path=str(statement),
        account_id="acct-pdf",
        schema_version="1.0.0",
        actor="pdf-orchestrator-test",
        confidence_threshold=0.8,
        conflict_mode="normal",  # type: ignore[arg-type]
        ocr_mode="auto",  # type: ignore[arg-type]
        source_ref="fixtures/statement.pdf",
    )

    result = run_pdf_subagent_handoff(
        request,
        DeterministicFakePdfSubagentAdapter(error=RuntimeError("boom")),
        db_session,
    )
    db_session.commit()

    assert result.ok is False
    assert any(error.code == "adapter_failure" for error in result.errors)
    run_metadata = db_session.get(RunMetadata, result.run_metadata_id)
    assert run_metadata is not None


def test_ingest_flush_failure_rolls_back_only_ingest(db_session: Session, tmp_path: Path) -> None:
    _seed_account(db_session)
    statement = tmp_path / "statement.pdf"
    statement.write_bytes(b"fake-pdf-content")
    db_session.execute(text(
        "CREATE TEMP TRIGGER reject_insert BEFORE INSERT ON transactions "
        "BEGIN SELECT RAISE(ABORT, 'simulated constraint failure'); END"
    ))
    adapter = LayeredPdfSubagentAdapter(
        text_page_supplier=lambda _: (["2026-05-01 Cafe -4.25\n2026-02-30 Bad date -5.00"], [])
    )

    result = run_pdf_subagent_handoff(_request(statement), adapter, db_session)
    db_session.commit()

    assert not result.ok and result.batch_id is None
    assert result.errors[0].code == "ingest_failure"
    assert "simulated constraint failure" in result.errors[0].details["exception"]
    run = db_session.get(RunMetadata, result.run_metadata_id)
    assert run.status == "failed" and run.completed_at is not None
    assert run.diagnostics_json["errors"][0]["code"] == "ingest_failure"
    assert db_session.scalar(select(ReviewItem.ref_id)) == result.run_metadata_id
    for model in (ImportBatch, RawTransaction, Transaction):
        assert db_session.scalar(select(func.count()).select_from(model)) == 0


def test_failed_empty_extraction_allows_normal_retry(db_session: Session, tmp_path: Path) -> None:
    _seed_account(db_session)
    statement = tmp_path / "statement.pdf"
    statement.write_bytes(b"not a readable PDF")
    request = _request(statement)

    failed = run_pdf_subagent_handoff(request, LayeredPdfSubagentAdapter(), db_session)
    db_session.commit()

    assert not failed.ok and failed.status == "failed" and failed.batch_id is None
    assert failed.warnings and failed.errors[0].code == "extraction_failure"
    assert db_session.get(RunMetadata, failed.run_metadata_id).diagnostics_json["warnings"]
    assert db_session.scalar(select(func.count()).select_from(ImportBatch)) == 0

    adapter = LayeredPdfSubagentAdapter(
        text_page_supplier=lambda _: (["2026-05-01 Cafe -4.25"], ["recovered text"])
    )
    retry = run_pdf_subagent_handoff(request, adapter, db_session)
    db_session.commit()
    assert retry.ok and retry.inserted_rows == 1 and retry.skipped_rows == 0
    assert retry.status == "success_with_warnings"
    assert db_session.get(RunMetadata, retry.run_metadata_id).status == retry.status


def test_pdf_replay_tracks_absolute_pages_across_overlaps(db_session: Session, tmp_path: Path) -> None:
    _seed_account(db_session)
    statement = tmp_path / "statement.pdf"
    statement.write_bytes(b"same document for all ranges")
    request = _request(statement)
    pages = ["2026-05-01 Cafe -4.25"] * 4

    def supply_pages(req: PdfSubagentRequest) -> tuple[list[str], list[str]]:
        start, end = req.page_range or (1, len(pages))
        return pages[start - 1:end], []

    adapter = LayeredPdfSubagentAdapter(text_page_supplier=supply_pages)

    def ingest(page_range: tuple[int, int] | None) -> PdfOrchestratorResult:
        request.page_range = page_range
        result = run_pdf_subagent_handoff(request, adapter, db_session)
        db_session.commit()
        assert result.ok
        return result

    first = ingest((1, 1))
    second = ingest((2, 2))
    assert first.inserted_rows == second.inserted_rows == 1
    assert first.batch_id != second.batch_id
    assert ingest((1, 1)).batch_id == first.batch_id
    assert ingest((2, 3)).inserted_rows == 1
    assert ingest((1, 3)).inserted_rows == 0
    assert ingest(None).inserted_rows == 1
    assert ingest((3, 4)).inserted_rows == 0
    assert ingest(None).inserted_rows == 0

    assert db_session.scalar(select(func.count()).select_from(ImportBatch)) == 4
    assert db_session.scalar(select(func.count(func.distinct(ImportBatch.source_fingerprint)))) == 1
    assert sorted(db_session.scalars(select(RawTransaction.page_no))) == [1, 2, 3, 4]
    assert db_session.scalar(select(func.count()).select_from(Transaction)) == 4

    request.conflict_mode = ConflictMode.FORCE
    request.override_reason = "verify page-local transaction identity"
    forced = ingest((2, 4))
    assert forced.inserted_rows == 0 and forced.skipped_rows == 3


def test_ranged_adapter_can_omit_page_only_for_a_single_page(db_session: Session, tmp_path: Path) -> None:
    _seed_account(db_session)
    statement = tmp_path / "statement.pdf"
    statement.write_bytes(b"fake-pdf-content")
    request = _request(statement)
    row = PdfExtractedRow("2026-05-01", "-4.25", "USD", "posted", confidence=0.99)
    adapter = DeterministicFakePdfSubagentAdapter(response=_response([row]))

    request.page_range = (2, 3)
    ambiguous = run_pdf_subagent_handoff(request, adapter, db_session)
    assert not ambiguous.ok and ambiguous.errors[0].code == "response_invalid"
    assert db_session.scalar(select(func.count()).select_from(ImportBatch)) == 0

    for page in (2, 3):
        request.page_range = (page, page)
        result = run_pdf_subagent_handoff(request, adapter, db_session)
        assert result.inserted_rows == 1
    assert sorted(db_session.scalars(select(RawTransaction.page_no))) == [2, 3]
