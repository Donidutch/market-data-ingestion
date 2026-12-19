from __future__ import annotations

import enum


class EventState(enum.Enum):
    RECEIVED = "received"
    DEDUPED = "deduped"
    VALIDATED = "validated"
    ARCHIVED = "archived"
    DISPATCHED = "dispatched"
    COMMITTED = "committed"
    DLQ = "dlq"


class InvalidTransition(Exception):
    def __init__(self, from_state: EventState, to_state: EventState) -> None:
        super().__init__(f"Invalid transition: {from_state.value} -> {to_state.value}")
        self.from_state = from_state
        self.to_state = to_state


_TRANSITIONS: dict[EventState, set[EventState]] = {
    EventState.RECEIVED: {EventState.DEDUPED, EventState.DLQ},
    EventState.DEDUPED: {EventState.VALIDATED, EventState.DLQ},
    EventState.VALIDATED: {EventState.ARCHIVED, EventState.DLQ},
    EventState.ARCHIVED: {EventState.DISPATCHED, EventState.DLQ},
    EventState.DISPATCHED: {EventState.COMMITTED, EventState.DLQ},
    EventState.COMMITTED: {EventState.DLQ},
    EventState.DLQ: set(),
}


def transition(from_state: EventState, to_state: EventState) -> EventState:
    allowed = _TRANSITIONS.get(from_state, set())
    if to_state not in allowed:
        raise InvalidTransition(from_state, to_state)
    return to_state
