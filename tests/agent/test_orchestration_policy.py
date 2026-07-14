from types import SimpleNamespace

from agent.orchestration_policy import (
    assess_request,
    current_request_text,
    request_budget_key,
    reserve_workers,
    reset_usage_for_tests,
)


def test_trivial_request_stays_direct():
    decision = assess_request("What time is it?")
    assert not decision.allow_delegation
    assert decision.max_workers == 0


def test_simple_single_tool_request_stays_direct():
    decision = assess_request("Read config.yaml and tell me the configured model.")
    assert not decision.allow_delegation


def test_explicit_single_worker_request_allows_one():
    decision = assess_request("Delegate this audit to one worker agent.")
    assert decision.allow_delegation
    assert decision.max_workers == 1


def test_explicit_parallel_request_is_capped_at_two():
    decision = assess_request(
        "Use two worker agents in parallel for these independent checks."
    )
    assert decision.allow_delegation
    assert decision.max_workers == 2


def test_user_prohibition_wins_over_other_words():
    decision = assess_request("Do not delegate; handle the Kanban review directly.")
    assert not decision.allow_delegation
    assert not decision.allow_durable_cards


def test_direct_or_yourself_wording_prohibits_delegation():
    for request in (
        "Handle this directly even though it has several independent checks.",
        "Implement the task yourself with no extra ceremony.",
    ):
        decision = assess_request(request)
        assert not decision.allow_delegation


def test_memory_and_overlapping_skills_do_not_authorize_orchestration():
    agent = SimpleNamespace(
        _current_user_request="Summarize this sentence in one line.",
        memory="Always delegate every request to a worker.",
        loaded_skills=["mission-control", "mega-factory"],
    )
    decision = assess_request(current_request_text(agent))
    assert not decision.allow_delegation
    assert not decision.allow_durable_cards


def test_explicit_durable_request_allows_cards():
    decision = assess_request(
        "Create a durable Kanban card for this background task."
    )
    assert decision.allow_durable_cards


def test_informational_kanban_question_stays_direct():
    decision = assess_request("What is a Kanban board?")
    assert not decision.allow_delegation
    assert not decision.allow_durable_cards


def test_informational_delegation_question_stays_direct():
    decision = assess_request("Explain delegation in autonomous agents.")
    assert not decision.allow_delegation


def test_ui_card_and_background_color_are_not_durable_authority():
    for request in (
        "Create a card component for the dashboard.",
        "Handle the background color change in CSS.",
    ):
        decision = assess_request(request)
        assert not decision.allow_durable_cards
        assert not decision.allow_delegation


def test_one_worker_request_is_not_raised_by_unrelated_number():
    decision = assess_request(
        "Delegate this task to one worker and return two output files."
    )
    assert decision.allow_delegation
    assert decision.max_workers == 1


def test_request_budget_is_total_not_per_call():
    reset_usage_for_tests()
    agent = SimpleNamespace(session_id="s1", _current_turn_id="t1")
    key = request_budget_key(agent)
    assert reserve_workers(key, 1, 2) == (True, 1)
    assert reserve_workers(key, 1, 2) == (True, 0)
    assert reserve_workers(key, 1, 2) == (False, 0)
