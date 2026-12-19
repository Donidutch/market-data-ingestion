from __future__ import annotations

import pytest

from ingestion.commit.state_machine import EventState, InvalidTransition, transition


def test_valid_transitions() -> None:
    assert transition(EventState.RECEIVED, EventState.DEDUPED) == EventState.DEDUPED
    assert transition(EventState.DEDUPED, EventState.VALIDATED) == EventState.VALIDATED
    assert transition(EventState.VALIDATED, EventState.ARCHIVED) == EventState.ARCHIVED
    assert transition(EventState.ARCHIVED, EventState.DISPATCHED) == EventState.DISPATCHED
    assert transition(EventState.DISPATCHED, EventState.COMMITTED) == EventState.COMMITTED


def test_invalid_transition_raises() -> None:
    with pytest.raises(InvalidTransition):
        transition(EventState.RECEIVED, EventState.ARCHIVED)


def test_skip_to_dlq_from_any() -> None:
    for state in EventState:
        if state != EventState.DLQ:
            assert transition(state, EventState.DLQ) == EventState.DLQ


def test_committed_is_terminal() -> None:
    with pytest.raises(InvalidTransition):
        transition(EventState.COMMITTED, EventState.RECEIVED)
