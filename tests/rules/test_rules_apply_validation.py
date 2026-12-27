from __future__ import annotations

import pytest

from finance_analysis_agent.rules import RuleRunMode, RuleScope, RulesApplyRequest, apply_rules
from tests.rules.helpers import add_rule, seed_rules_baseline


@pytest.mark.parametrize(
    "rule_id, matcher, action, error",
    [
        pytest.param(
            "rule-bad-matcher", {"merchant": {"regex": "coffee"}}, {"set_category": "cat-coffee"},
            "exactly one of 'exact' or 'contains'", id="malformed-matcher",
        ),
        pytest.param(
            "rule-bad-refs", {"account": {"in": ["acct-1"]}},
            {"set_category": "cat-missing", "link_goal": "goal-missing"},
            "Unknown category id", id="unknown-category",
        ),
        pytest.param(
            "rule-bad-goal", {"account": {"in": ["acct-1"]}}, {"link_goal": "goal-missing"},
            "Unknown goal id", id="unknown-goal",
        ),
    ],
)
def test_validation_rejects_invalid_rules(db_session, rule_id, matcher, action, error) -> None:
    seed_rules_baseline(db_session)
    add_rule(db_session, rule_id=rule_id, priority=1, matcher_json=matcher, action_json=action)
    with pytest.raises(ValueError, match=error):
        apply_rules(
            RulesApplyRequest(
                scope=RuleScope(),
                dry_run=True,
                run_mode=RuleRunMode.MANUAL,
                actor="tester",
                reason="preview",
            ),
            db_session,
        )


@pytest.mark.parametrize(
    "actor, reason, mode, error",
    [
        (" ", "x", RuleRunMode.MANUAL, "actor is required"),
        ("tester", " ", RuleRunMode.MANUAL, "reason is required"),
        ("tester", "retro", RuleRunMode.RETROACTIVE, "requires date_from and date_to"),
    ],
    ids=["missing-actor", "missing-reason", "missing-retroactive-dates"],
)
def test_validation_rejects_incomplete_requests(db_session, actor, reason, mode, error) -> None:
    seed_rules_baseline(db_session)
    add_rule(
        db_session,
        rule_id="rule-valid",
        priority=1,
        matcher_json={"account": {"in": ["acct-1"]}},
        action_json={"set_category": "cat-coffee"},
    )

    with pytest.raises(ValueError, match=error):
        apply_rules(
            RulesApplyRequest(scope=RuleScope(), dry_run=True, run_mode=mode, actor=actor, reason=reason),
            db_session,
        )
