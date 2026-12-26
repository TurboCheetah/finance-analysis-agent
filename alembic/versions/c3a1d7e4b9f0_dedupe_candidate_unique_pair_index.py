"""add unique txn-pair index for dedupe candidates

This migration is SQLite-specific. It relies on SQLite JSON/rowid behavior and
on SQLite UPDATE semantics where all right-hand-side expressions are evaluated
from the original row values before assignments are applied.

Revision ID: c3a1d7e4b9f0
Revises: 6f4d9e3b2a10
Create Date: 2026-02-25 14:30:00.000000

"""

from typing import Sequence, Union

from alembic import op


# revision identifiers, used by Alembic.
revision: str = "c3a1d7e4b9f0"
down_revision: Union[str, Sequence[str], None] = "6f4d9e3b2a10"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    # Canonicalize historical rows so each logical pair uses a stable id order.
    # For swapped rows, also realign reason_json side-specific fields so txn_a/txn_b
    # snapshots and payee labels still match the persisted txn_a_id/txn_b_id.
    # Note: `SET txn_a_id = txn_b_id, txn_b_id = txn_a_id` intentionally relies on
    # SQLite evaluating RHS expressions from original row values.
    op.execute(
        """
        UPDATE dedupe_candidates
        SET txn_a_id = txn_b_id,
            txn_b_id = txn_a_id,
            reason_json = CASE
                WHEN reason_json IS NULL THEN NULL
                WHEN json_valid(reason_json) = 0 THEN reason_json
                WHEN json_type(reason_json, '$.score_breakdown.details.left_payee') IS NOT NULL
                    OR json_type(reason_json, '$.score_breakdown.details.right_payee') IS NOT NULL
                THEN json_set(
                    json_set(
                        reason_json,
                        '$.txn_a_snapshot',
                        json_extract(reason_json, '$.txn_b_snapshot'),
                        '$.txn_b_snapshot',
                        json_extract(reason_json, '$.txn_a_snapshot')
                    ),
                    '$.score_breakdown.details.left_payee',
                    json_extract(reason_json, '$.score_breakdown.details.right_payee'),
                    '$.score_breakdown.details.right_payee',
                    json_extract(reason_json, '$.score_breakdown.details.left_payee')
                )
                ELSE json_set(
                    reason_json,
                    '$.txn_a_snapshot',
                    json_extract(reason_json, '$.txn_b_snapshot'),
                    '$.txn_b_snapshot',
                    json_extract(reason_json, '$.txn_a_snapshot')
                )
            END
        WHERE txn_a_id > txn_b_id
        """
    )

    # Keep a single row per txn-pair before creating the unique index.
    # Prefer decided rows, then most recent decided_at, then stable rowid order.
    op.execute(
        """
        CREATE TEMP TABLE dedupe_replacements AS
        WITH ranked AS (
            SELECT
                id,
                FIRST_VALUE(id) OVER (
                    PARTITION BY txn_a_id, txn_b_id
                    ORDER BY
                        CASE WHEN decision IS NOT NULL THEN 0 ELSE 1 END ASC,
                        CASE WHEN decided_at IS NULL THEN 1 ELSE 0 END ASC,
                        decided_at DESC,
                        rowid ASC
                ) AS keep_id
            FROM dedupe_candidates
        )
        SELECT id, keep_id FROM ranked WHERE id <> keep_id
        """
    )
    op.execute(
        """
        UPDATE review_items SET ref_id = (
            SELECT keep_id FROM dedupe_replacements WHERE id = review_items.ref_id
        )
        WHERE ref_table = 'dedupe_candidates' AND ref_id IN (SELECT id FROM dedupe_replacements)
        """
    )
    for path in ("$.dedupe_candidate_id", "$.candidate_id",
                 "$.suggestion.dedupe_candidate_id", "$.suggestion.candidate_id"):
        op.execute(
            f"""
            UPDATE review_items
            SET payload_json = json_set(payload_json, '{path}', (
                SELECT keep_id FROM dedupe_replacements
                WHERE id = json_extract(review_items.payload_json, '{path}')
            ))
            WHERE json_valid(payload_json)
              AND json_extract(payload_json, '{path}') IN (SELECT id FROM dedupe_replacements)
            """
        )
    op.execute("DELETE FROM dedupe_candidates WHERE id IN (SELECT id FROM dedupe_replacements)")
    op.execute("DROP TABLE dedupe_replacements")
    op.create_index(
        "ux_dedupe_candidates_txn_pair",
        "dedupe_candidates",
        ["txn_a_id", "txn_b_id"],
        unique=True,
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("ux_dedupe_candidates_txn_pair", table_name="dedupe_candidates")
