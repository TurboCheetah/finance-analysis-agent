from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from finance_analysis_agent.db.models import Goal, GoalAllocation, GoalEvent
from finance_analysis_agent.goals import GoalAllocationInput, GoalLedgerComputeRequest, goal_ledger_compute
from tests.seeds import _seed_account, _seed_transaction


def _seed_goal(
    session: Session,
    *,
    goal_id: str,
    target_amount: str = "1000.00",
    target_date: date | None = None,
    monthly_contribution: str | None = None,
    spending_reduces_progress: bool = False,
    status: str = "active",
) -> None:
    session.add(
        Goal(
            id=goal_id,
            name=f"Goal {goal_id}",
            target_amount=Decimal(target_amount),
            target_date=target_date,
            monthly_contribution=(Decimal(monthly_contribution) if monthly_contribution is not None else None),
            spending_reduces_progress=spending_reduces_progress,
            status=status,
            metadata_json=None,
        )
    )


def _seed_goal_event(
    session: Session,
    *,
    event_id: str,
    goal_id: str,
    event_date: date,
    amount: str,
    related_transaction_id: str | None = None,
) -> None:
    session.add(
        GoalEvent(
            id=event_id,
            goal_id=goal_id,
            event_date=event_date,
            event_type="rule.linked_transaction",
            amount=Decimal(amount),
            related_transaction_id=related_transaction_id,
            metadata_json=None,
        )
    )


@pytest.mark.parametrize(
    "reduces_progress, spending, progress, remaining",
    [
        pytest.param(False, "0.00", "200.00", "800.00", id="ignore-spending"),
        pytest.param(True, "120.00", "80.00", "920.00", id="deduct-spending"),
    ],
)
def test_goal_ledger_spending_toggle(
    db_session: Session, reduces_progress: bool, spending: str, progress: str, remaining: str,
) -> None:
    _seed_account(db_session)
    _seed_goal(db_session, goal_id="goal-save", spending_reduces_progress=reduces_progress)
    _seed_transaction(
        db_session,
        transaction_id="txn-1",
        posted_date=date(2026, 2, 10),
        amount="-120.00",
    )
    _seed_goal_event(
        db_session,
        event_id="ge-1",
        goal_id="goal-save",
        event_date=date(2026, 2, 10),
        amount="-120.00",
        related_transaction_id="txn-1",
    )
    db_session.flush()

    result = goal_ledger_compute(
        GoalLedgerComputeRequest(
            period_month="2026-02",
            available_funds="500.00",
            actor="goal-planner",
            reason="monthly funding",
            allocations=[
                GoalAllocationInput(
                    goal_id="goal-save",
                    account_id="acct-1",
                    amount="200.00",
                )
            ],
        ),
        db_session,
    )

    assert result.allocated_this_period_total == Decimal("200.00")
    assert len(result.goals) == 1
    snapshot = result.goals[0]
    assert snapshot.goal_id == "goal-save"
    assert snapshot.spending_total == Decimal(spending)
    assert snapshot.progress_amount == Decimal(progress)
    assert snapshot.remaining_amount == Decimal(remaining)


def test_goal_ledger_rejects_over_allocation(db_session: Session) -> None:
    _seed_account(db_session)
    _seed_goal(db_session, goal_id="goal-a")
    _seed_goal(db_session, goal_id="goal-b")
    db_session.flush()

    with pytest.raises(ValueError, match="Goal allocations exceed available funds"):
        goal_ledger_compute(
            GoalLedgerComputeRequest(
                period_month="2026-02",
                available_funds="500.00",
                actor="goal-planner",
                reason="monthly funding",
                allocations=[
                    GoalAllocationInput(
                        goal_id="goal-a",
                        account_id="acct-1",
                        amount="300.00",
                    ),
                    GoalAllocationInput(
                        goal_id="goal-b",
                        account_id="acct-1",
                        amount="300.00",
                    ),
                ],
            ),
            db_session,
        )


def test_goal_ledger_upserts_period_allocations_idempotently(db_session: Session) -> None:
    _seed_account(db_session)
    _seed_goal(db_session, goal_id="goal-save")
    db_session.flush()

    first = goal_ledger_compute(
        GoalLedgerComputeRequest(
            period_month="2026-02",
            available_funds="500.00",
            actor="goal-planner",
            reason="initial funding",
            allocations=[
                GoalAllocationInput(
                    goal_id="goal-save",
                    account_id="acct-1",
                    amount="150.00",
                )
            ],
        ),
        db_session,
    )
    second = goal_ledger_compute(
        GoalLedgerComputeRequest(
            period_month="2026-02",
            available_funds="500.00",
            actor="goal-planner",
            reason="adjust funding",
            allocations=[
                GoalAllocationInput(
                    goal_id="goal-save",
                    account_id="acct-1",
                    amount="175.00",
                )
            ],
        ),
        db_session,
    )

    allocation = db_session.scalars(
        select(GoalAllocation).where(
            GoalAllocation.goal_id == "goal-save",
            GoalAllocation.account_id == "acct-1",
            GoalAllocation.period_month == "2026-02",
            GoalAllocation.allocation_type == "manual",
        )
    ).one()

    assert first.allocated_this_period_total == Decimal("150.00")
    assert second.allocated_this_period_total == Decimal("175.00")
    assert Decimal(allocation.amount) == Decimal("175.00")


@pytest.mark.parametrize(
    "target_date",
    [pytest.param(date(2026, 6, 30), id="earlier-month"), pytest.param(date(2026, 7, 15), id="same-month")],
)
def test_goal_ledger_projection_uses_monthly_contribution_precedence(db_session: Session, target_date: date) -> None:
    _seed_account(db_session)
    _seed_goal(
        db_session,
        goal_id="goal-save",
        target_amount="500.00",
        target_date=target_date,
        monthly_contribution="50.00",
    )
    db_session.flush()

    result = goal_ledger_compute(
        GoalLedgerComputeRequest(
            period_month="2026-02",
            available_funds="500.00",
            actor="goal-planner",
            reason="monthly funding",
            allocations=[
                GoalAllocationInput(
                    goal_id="goal-save",
                    account_id="acct-1",
                    amount="200.00",
                )
            ],
        ),
        db_session,
    )

    snapshot = result.goals[0]
    assert snapshot.months_to_completion == 6
    assert snapshot.projected_completion_date == date(2026, 7, 31)
    assert snapshot.status == "at_risk"
    assert any(cause.code == "goal_projection_after_target" for cause in result.causes)


def test_goal_ledger_marks_unfunded_when_no_projection_pace(db_session: Session) -> None:
    _seed_account(db_session)
    _seed_goal(db_session, goal_id="goal-save")
    db_session.flush()

    result = goal_ledger_compute(
        GoalLedgerComputeRequest(
            period_month="2026-02",
            available_funds="500.00",
            actor="goal-planner",
            reason="snapshot only",
            allocations=[],
        ),
        db_session,
    )

    snapshot = result.goals[0]
    assert snapshot.status == "unfunded"
    assert snapshot.projected_completion_date is None
    assert snapshot.months_to_completion is None


def test_goal_ledger_projection_caps_at_date_max_when_horizon_overflows(db_session: Session) -> None:
    _seed_account(db_session)
    _seed_goal(
        db_session,
        goal_id="goal-long-horizon",
        target_amount="1000000.00",
        monthly_contribution="1.00",
    )
    db_session.flush()

    result = goal_ledger_compute(
        GoalLedgerComputeRequest(
            period_month="2026-02",
            available_funds="0.00",
            actor="goal-planner",
            reason="long horizon projection",
            allocations=[],
        ),
        db_session,
    )

    snapshot = result.goals[0]
    assert snapshot.months_to_completion == 1000000
    assert snapshot.projected_completion_date == date.max


def test_goal_ledger_caps_and_reports_the_resulting_month(db_session: Session) -> None:
    _seed_account(db_session)
    _seed_goal(db_session, goal_id="a")
    _seed_goal(db_session, goal_id="b")
    db_session.flush()

    request = GoalLedgerComputeRequest(
        period_month="2026-02", available_funds="100", actor="planner", reason="fund goals",
        allocations=[GoalAllocationInput("a", "acct-1", "80")],
    )
    goal_ledger_compute(request, db_session)
    request.allocations = [GoalAllocationInput("b", "acct-1", "80")]
    with pytest.raises(ValueError, match="allocated=160.00"):
        goal_ledger_compute(request, db_session)
    assert db_session.execute(select(GoalAllocation.goal_id, GoalAllocation.amount)).all() == [
        ("a", Decimal("80.00"))
    ]

    request.allocations = [GoalAllocationInput("b", "acct-1", "20")]
    assert goal_ledger_compute(request, db_session).allocated_this_period_total == Decimal("100.00")
    request.allocations = [GoalAllocationInput("a", "acct-1", "65")]
    assert goal_ledger_compute(request, db_session).allocated_this_period_total == Decimal("85.00")
    request.allocations = [GoalAllocationInput("a", "acct-1", "81")]
    with pytest.raises(ValueError, match="allocated=101.00"):
        goal_ledger_compute(request, db_session)
    request.allocations = []
    assert goal_ledger_compute(request, db_session).allocated_this_period_total == Decimal("85.00")
    db_session.get(Goal, "a").status = "completed"
    db_session.get(Goal, "b").status = "completed"
    db_session.flush()
    assert goal_ledger_compute(request, db_session).allocated_this_period_total == Decimal("85.00")
    request.period_month = "2026-03"
    assert goal_ledger_compute(request, db_session).allocated_this_period_total == Decimal("0.00")


def test_goal_ledger_allocation_respects_caller_rollback(db_session: Session) -> None:
    _seed_account(db_session)
    _seed_goal(db_session, goal_id="a")
    db_session.commit()
    goal_ledger_compute(
        GoalLedgerComputeRequest(
            period_month="2026-02", available_funds="100", actor="planner", reason="fund goals",
            allocations=[GoalAllocationInput("a", "acct-1", "80")],
        ),
        db_session,
    )
    db_session.rollback()
    assert db_session.scalar(select(GoalAllocation)) is None
