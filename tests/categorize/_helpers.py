from __future__ import annotations

from datetime import date
from decimal import Decimal

from sqlalchemy.orm import Session

from finance_analysis_agent.db.models import Transaction
from finance_analysis_agent.utils.time import utcnow


def _seed_transaction(
    session: Session,
    *,
    transaction_id: str,
    posted_date: date,
    original_statement: str,
    merchant_id: str | None,
    category_id: str | None,
    pending_status: str = "posted",
    amount: Decimal = Decimal("10.00"),
) -> None:
    created_at = utcnow()
    session.add(
        Transaction(
            id=transaction_id,
            account_id="acct-1",
            posted_date=posted_date,
            effective_date=posted_date,
            amount=amount,
            currency="USD",
            original_amount=amount,
            original_currency="USD",
            pending_status=pending_status,
            original_statement=original_statement,
            merchant_id=merchant_id,
            category_id=category_id,
            excluded=False,
            notes=None,
            source_kind="manual",
            source_transaction_id=f"src-{transaction_id}",
            import_batch_id=None,
            transfer_group_id=None,
            created_at=created_at,
            updated_at=created_at,
        )
    )
