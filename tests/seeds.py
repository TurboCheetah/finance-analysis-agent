from __future__ import annotations

from datetime import date
from decimal import Decimal

from sqlalchemy.orm import Session

from finance_analysis_agent.db.models import (
    Account,
    BudgetCategory,
    Category,
    Merchant,
    Transaction,
)
from finance_analysis_agent.utils.time import utcnow


def _seed_account(session: Session, *, account_id: str = "acct-1", name: str = "Checking") -> None:
    session.add(Account(id=account_id, name=name, type="checking", currency="USD"))


def _seed_category(session: Session, category_id: str, name: str) -> None:
    session.add(
        Category(
            id=category_id,
            parent_id=None,
            name=name,
            system_flag=False,
            active=True,
            created_at=utcnow(),
        )
    )


def _seed_merchant(session: Session, merchant_id: str, canonical_name: str) -> None:
    session.add(
        Merchant(
            id=merchant_id,
            canonical_name=canonical_name,
            confidence=1.0,
            created_at=utcnow(),
        )
    )


def _seed_budget_category(
    session: Session,
    *,
    budget_category_id: str,
    budget_id: str,
    category_id: str,
) -> None:
    session.add(
        BudgetCategory(
            id=budget_category_id,
            budget_id=budget_id,
            category_id=category_id,
            policy_json=None,
            rollover_policy=None,
        )
    )


def _seed_transaction(
    session: Session,
    *,
    transaction_id: str,
    posted_date: date,
    amount: str,
    account_id: str = "acct-1",
    category_id: str | None = None,
    merchant_id: str | None = None,
) -> None:
    now = utcnow()
    decimal_amount = Decimal(amount)
    session.add(
        Transaction(
            id=transaction_id,
            account_id=account_id,
            posted_date=posted_date,
            effective_date=posted_date,
            amount=decimal_amount,
            currency="USD",
            original_amount=decimal_amount,
            original_currency="USD",
            pending_status="posted",
            original_statement="seed",
            merchant_id=merchant_id,
            category_id=category_id,
            excluded=False,
            notes=None,
            source_kind="manual",
            source_transaction_id=f"src-{transaction_id}",
            import_batch_id=None,
            transfer_group_id=None,
            created_at=now,
            updated_at=now,
        )
    )
