from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import csv
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from finance_analysis_agent.backup import ExportBundleRequest, RestoreBundleRequest, export_bundle, restore_bundle
from finance_analysis_agent.db.base import Base
from finance_analysis_agent.db.models import Account
from tests.backup.helpers import create_database, seed_backup_fixture


def _serialize_value(value: object) -> object:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def _table_snapshot(session: Session, table_name: str) -> list[dict[str, object]]:
    table = Base.metadata.tables[table_name]
    rows = session.execute(select(table)).mappings().all()
    normalized: list[dict[str, object]] = []
    for row in rows:
        normalized.append(
            {
                column.name: _serialize_value(row[column.name])
                for column in table.columns
            }
        )
    normalized.sort(key=lambda item: json.dumps(item, sort_keys=True))
    return normalized


@contextmanager
def _open_session(database_url: str) -> Iterator[Session]:
    engine = create_engine(database_url)
    try:
        with Session(engine, autoflush=False) as session:
            yield session
    finally:
        engine.dispose()


def _export_seeded_bundle(session: Session, tmp_path: Path, reason: str) -> Path:
    seed_backup_fixture(session)
    session.commit()
    bundle_dir = tmp_path / "bundle"
    export_bundle(ExportBundleRequest(actor="tester", reason=reason, output_dir=bundle_dir), session)
    return bundle_dir


def _assert_restore_rejected(bundle_dir: Path, database: Path, *, reason: str, match: str) -> None:
    with (
        _open_session(f"sqlite:///{database}") as session,
        pytest.raises(ValueError, match=match),
    ):
        restore_bundle(RestoreBundleRequest(actor="tester", reason=reason, bundle_dir=bundle_dir), session)


def _refresh_manifest(bundle_dir: Path, artifact_path: Path) -> None:
    manifest_path = bundle_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    name = artifact_path.relative_to(bundle_dir).as_posix()
    artifact = next(item for item in manifest["artifacts"] if item["path"] == name)
    artifact["sha256"] = hashlib.sha256(artifact_path.read_bytes()).hexdigest()
    artifact["size_bytes"] = artifact_path.stat().st_size
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def test_export_bundle_writes_expected_artifacts_and_canonical_csv(db_session: Session, tmp_path: Path) -> None:
    seed_backup_fixture(db_session)
    db_session.commit()

    bundle_a = tmp_path / "bundle-a"
    result_a = export_bundle(
        ExportBundleRequest(
            actor="tester",
            reason="service export",
            output_dir=bundle_a,
        ),
        db_session,
    )
    bundle_b = tmp_path / "bundle-b"
    result_b = export_bundle(
        ExportBundleRequest(
            actor="tester",
            reason="service export repeat",
            output_dir=bundle_b,
        ),
        db_session,
    )

    assert (bundle_a / "manifest.json").exists()
    assert (bundle_a / "diagnostics.json").exists()
    assert (bundle_a / "csv" / "transactions.csv").exists()
    assert (bundle_a / "json" / "accounts.jsonl").exists()
    assert (bundle_a / "json" / "run_metadata.jsonl").exists()

    manifest = json.loads((bundle_a / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["checksum_algorithm"] == "sha256"
    artifact_paths = {item["path"] for item in manifest["artifacts"]}
    assert "csv/transactions.csv" in artifact_paths
    assert "json/accounts.jsonl" in artifact_paths
    assert "diagnostics.json" in artifact_paths

    with (bundle_a / "csv" / "transactions.csv").open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames is not None
        assert reader.fieldnames[0] == "transaction_id"
        assert reader.fieldnames[-1] == "updated_at"
        rows = list(reader)
    assert len(rows) == 2
    assert rows[0]["category"] == "Groceries"
    assert rows[0]["parent_category"] == "Food"
    assert rows[0]["tags"] == "Essential"

    stable_paths = sorted([path for path in result_a.file_checksums if path.startswith("json/") or path.startswith("csv/")])
    assert stable_paths
    assert {path: result_a.file_checksums[path] for path in stable_paths} == {
        path: result_b.file_checksums[path] for path in stable_paths
    }


def test_export_bundle_requires_boolean_overwrite(db_session: Session, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="overwrite must be a boolean"):
        export_bundle(
            ExportBundleRequest(
                actor="tester",
                reason="invalid overwrite",
                output_dir=tmp_path / "bundle",
                overwrite="false",  # type: ignore[arg-type]
            ),
            db_session,
        )


def test_restore_bundle_detects_tampered_checksum(db_session: Session, tmp_path: Path) -> None:
    bundle_dir = _export_seeded_bundle(db_session, tmp_path, "tamper test")
    with (bundle_dir / "json" / "accounts.jsonl").open("a", encoding="utf-8") as handle:
        handle.write("\n")

    _assert_restore_rejected(
        bundle_dir, tmp_path / "restore_tamper.db",
        reason="restore tampered", match="Checksum mismatch",
    )


def test_restore_bundle_requires_required_files(db_session: Session, tmp_path: Path) -> None:
    bundle_dir = _export_seeded_bundle(db_session, tmp_path, "missing file test")
    (bundle_dir / "csv" / "transactions.csv").unlink()

    _assert_restore_rejected(
        bundle_dir, tmp_path / "restore_missing.db",
        reason="restore missing", match="Missing bundle artifact file",
    )


def test_restore_bundle_rejects_unsupported_schema_versions(db_session: Session, tmp_path: Path) -> None:
    bundle_dir = _export_seeded_bundle(db_session, tmp_path, "schema version test")

    manifest_path = bundle_dir / "manifest.json"
    manifest_payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest_payload["bundle_schema_version"] = "9.9.9"
    manifest_path.write_text(json.dumps(manifest_payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    _assert_restore_rejected(
        bundle_dir, tmp_path / "restore_schema.db",
        reason="restore schema mismatch", match="Unsupported bundle schema version",
    )


def test_restore_bundle_rejects_unsupported_diagnostics_schema_version(
    db_session: Session,
    tmp_path: Path,
) -> None:
    bundle_dir = _export_seeded_bundle(db_session, tmp_path, "diagnostics schema version test")

    diagnostics_path = bundle_dir / "diagnostics.json"
    diagnostics_payload = json.loads(diagnostics_path.read_text(encoding="utf-8"))
    diagnostics_payload["bundle_schema_version"] = "9.9.9"
    diagnostics_path.write_text(
        json.dumps(diagnostics_payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    _refresh_manifest(bundle_dir, diagnostics_path)

    _assert_restore_rejected(
        bundle_dir, tmp_path / "restore_diagnostics_schema.db",
        reason="restore diagnostics schema mismatch", match="Unsupported diagnostics schema version",
    )


def test_restore_bundle_rejects_path_traversal_artifact_entries(db_session: Session, tmp_path: Path) -> None:
    bundle_dir = _export_seeded_bundle(db_session, tmp_path, "path traversal test")

    outside_file = tmp_path / "outside.txt"
    outside_file.write_text("outside", encoding="utf-8")

    manifest_path = bundle_dir / "manifest.json"
    manifest_payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest_payload["artifacts"].append(
        {
            "path": "../outside.txt",
            "sha256": hashlib.sha256(outside_file.read_bytes()).hexdigest(),
            "size_bytes": outside_file.stat().st_size,
        }
    )
    manifest_path.write_text(json.dumps(manifest_payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    _assert_restore_rejected(
        bundle_dir, tmp_path / "restore_traversal.db",
        reason="restore traversal", match="Invalid bundle artifact path",
    )


def test_restore_bundle_parses_boolean_strings_safely(db_session: Session, tmp_path: Path) -> None:
    bundle_dir = _export_seeded_bundle(db_session, tmp_path, "boolean parse test")

    transactions_path = bundle_dir / "json" / "transactions.jsonl"
    original_lines = transactions_path.read_text(encoding="utf-8").splitlines()
    mutated_lines: list[str] = []
    for raw_line in original_lines:
        payload = json.loads(raw_line)
        if payload["id"] == "txn-1":
            payload["excluded"] = "false"
        mutated_lines.append(json.dumps(payload, sort_keys=True, separators=(",", ":")))
    transactions_path.write_text("\n".join(mutated_lines) + "\n", encoding="utf-8")

    _refresh_manifest(bundle_dir, transactions_path)

    restore_url = f"sqlite:///{tmp_path / 'restore_boolean_parse.db'}"
    with _open_session(restore_url) as restore_session:
        result = restore_bundle(
            RestoreBundleRequest(
                actor="tester",
                reason="restore boolean parse",
                bundle_dir=bundle_dir,
            ),
            restore_session,
        )
        assert result.restored_table_counts["transactions"] == 2
        excluded = restore_session.execute(
            select(Base.metadata.tables["transactions"].c.excluded).where(
                Base.metadata.tables["transactions"].c.id == "txn-1"
            )
        ).scalar_one()
        assert excluded is False


def test_restore_bundle_requires_boolean_allow_non_empty(db_session: Session, tmp_path: Path) -> None:
    bundle_dir = _export_seeded_bundle(db_session, tmp_path, "allow_non_empty type test")

    restore_url = f"sqlite:///{tmp_path / 'restore_allow_non_empty_type.db'}"
    with (
        _open_session(restore_url) as restore_session,
        pytest.raises(ValueError, match="allow_non_empty must be a boolean"),
    ):
        restore_bundle(
            RestoreBundleRequest(
                actor="tester",
                reason="invalid allow_non_empty",
                bundle_dir=bundle_dir,
                allow_non_empty="false",  # type: ignore[arg-type]
            ),
            restore_session,
        )


def test_restore_bundle_rejects_invalid_expected_count_values(db_session: Session, tmp_path: Path) -> None:
    bundle_dir = _export_seeded_bundle(db_session, tmp_path, "invalid expected count test")

    diagnostics_path = bundle_dir / "diagnostics.json"
    diagnostics_payload = json.loads(diagnostics_path.read_text(encoding="utf-8"))
    diagnostics_payload["table_row_counts"]["accounts"] = True
    diagnostics_path.write_text(
        json.dumps(diagnostics_payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    _refresh_manifest(bundle_dir, diagnostics_path)

    _assert_restore_rejected(
        bundle_dir, tmp_path / "restore_invalid_expected_count.db",
        reason="invalid expected count restore", match="Invalid expected count for table accounts",
    )


def test_restore_bundle_rejects_manifest_directory(tmp_path: Path) -> None:
    bundle_dir = tmp_path / "bundle"
    bundle_dir.mkdir(parents=True, exist_ok=True)
    (bundle_dir / "manifest.json").mkdir(parents=True, exist_ok=True)

    _assert_restore_rejected(
        bundle_dir, tmp_path / "restore_manifest_dir.db",
        reason="manifest directory", match="Missing required file",
    )


def test_restore_bundle_rejects_unreadable_manifest_json(tmp_path: Path) -> None:
    bundle_dir = tmp_path / "bundle"
    bundle_dir.mkdir(parents=True, exist_ok=True)
    (bundle_dir / "manifest.json").write_bytes(b"\x80\x81")

    _assert_restore_rejected(
        bundle_dir, tmp_path / "restore_manifest_unreadable.db",
        reason="manifest unreadable", match="Unreadable JSON file",
    )


def test_restore_bundle_enforces_fresh_target_by_default(db_session: Session, tmp_path: Path) -> None:
    bundle_dir = _export_seeded_bundle(db_session, tmp_path, "fresh-target test")

    populated_url = create_database(tmp_path, filename="restore_populated.db")
    with _open_session(populated_url) as populated_session:
        populated_session.add(Account(id="acct-existing", name="Existing", type="checking", currency="USD"))
        populated_session.commit()

        with pytest.raises(ValueError, match="not empty"):
            restore_bundle(
                RestoreBundleRequest(
                    actor="tester",
                    reason="should fail",
                    bundle_dir=bundle_dir,
                ),
                populated_session,
            )

        result = restore_bundle(
            RestoreBundleRequest(
                actor="tester",
                reason="override",
                bundle_dir=bundle_dir,
                allow_non_empty=True,
            ),
            populated_session,
        )
        populated_session.commit()

        assert result.restored_table_counts["accounts"] == 1
        restored_accounts = populated_session.execute(
            select(Account.id).order_by(Account.id.asc())
        ).scalars().all()
        assert restored_accounts == ["acct-main"]


def test_restore_bundle_round_trip_equivalence(db_session: Session, tmp_path: Path) -> None:
    seed_backup_fixture(db_session)
    db_session.commit()

    bundle_dir = tmp_path / "bundle"
    export_result = export_bundle(
        ExportBundleRequest(actor="tester", reason="round trip", output_dir=bundle_dir),
        db_session,
    )

    restore_url = f"sqlite:///{tmp_path / 'restore_roundtrip.db'}"
    with _open_session(restore_url) as restore_session:
        restore_result = restore_bundle(
            RestoreBundleRequest(
                actor="tester",
                reason="round trip",
                bundle_dir=bundle_dir,
            ),
            restore_session,
        )
        restore_session.commit()

        assert restore_result.db_schema_revision == export_result.db_schema_revision
        assert restore_result.restored_table_counts == export_result.table_row_counts

        for table_name in sorted(Base.metadata.tables.keys()):
            assert _table_snapshot(db_session, table_name) == _table_snapshot(restore_session, table_name)


def test_overwrite_only_replaces_complete_owned_bundle(db_session, tmp_path, monkeypatch):
    target = tmp_path / "bundle"
    request = ExportBundleRequest("tester", "overwrite", target, overwrite=True)
    export_bundle(request, db_session)
    manifest = target / "manifest.json"
    previous = manifest.read_bytes()
    unrelated = target / "json" / "personal.txt"
    unrelated.write_text("keep")
    with pytest.raises(ValueError):
        export_bundle(request, db_session)
    assert unrelated.read_text() == "keep"
    unrelated.unlink()

    link = tmp_path / "link"
    link.symlink_to(target)
    with pytest.raises(ValueError):
        export_bundle(ExportBundleRequest("tester", "overwrite", link, overwrite=True), db_session)

    def fail(*args):
        raise OSError("export interrupted")

    with monkeypatch.context() as mp:
        mp.setattr(db_session, "execute", fail)
        with pytest.raises(OSError, match="export interrupted"):
            export_bundle(request, db_session)
    assert manifest.read_bytes() == previous
    seed_backup_fixture(db_session)
    db_session.commit()
    result = export_bundle(request, db_session)
    assert result.manifest_path == manifest
    assert result.diagnostics_path == target / "diagnostics.json"
    assert result.output_dir == target
    assert json.loads(result.diagnostics_path.read_text())["table_row_counts"]["accounts"] == 1


def test_restore_checks_orphan_rows_on_caller_provided_sqlite_session(db_session, tmp_path):
    from finance_analysis_agent.db.models import Category

    db_session.add(Category(id="c", name="Orphan", parent_id="missing", created_at=datetime.now()))
    db_session.commit()
    bundle_dir = tmp_path / "bundle"
    export_bundle(ExportBundleRequest("tester", "orphan", bundle_dir), db_session)
    with Session(create_engine("sqlite://")) as target:
        with pytest.raises(ValueError, match="foreign key|self-referential"):
            restore_bundle(RestoreBundleRequest("tester", "orphan", bundle_dir), target)
