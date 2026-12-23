"""Failures observable by a controller."""

from enum import StrEnum

from .models import GroupChange, MediaOperation, NodeId, SpeakerResult


class UmaError(Exception):
    """Base error for hardware operations."""


class UnknownNode(UmaError):
    def __init__(self, node_id: NodeId) -> None:
        self.node_id = node_id
        super().__init__(f"unknown Uma node {node_id:016x}")


class NodeUnavailable(UmaError):
    def __init__(self, node_id: NodeId) -> None:
        self.node_id = node_id
        super().__init__(f"Uma node {node_id:016x} has no available control route")


class AckStatus(StrEnum):
    OK = "ok"
    FORWARDED = "forwarded"
    STALE = "stale"
    NOT_SUBSCRIBED = "not_subscribed"
    BAD_REQUEST = "bad_request"
    NOT_LEADER = "not_leader"
    NO_SOURCE = "no_source"
    NOT_SUPPORTED = "not_supported"
    UNKNOWN_SOURCE = "unknown_source"
    FAILED = "failed"
    BUSY = "busy"
    STALE_REVISION = "stale_revision"
    INCOMPLETE = "incomplete"
    PENDING = "pending"


class CommandRejected(UmaError):
    """A definitive command refusal with the wire status and optional device error."""

    def __init__(
        self,
        node_id: NodeId,
        status: AckStatus,
        *,
        detail: str | None = None,
        device_error: int | None = None,
        operation: MediaOperation | None = None,
        speaker_result: SpeakerResult | None = None,
    ) -> None:
        self.node_id = node_id
        self.status = status
        self.detail = detail
        self.device_error = device_error
        self.operation = operation
        self.speaker_result = speaker_result
        super().__init__(detail or f"Uma node {node_id:016x} returned {status}")


class CommandUncertain(UmaError):
    """A dispatched command whose effect could not be confirmed."""

    def __init__(
        self,
        node_id: NodeId,
        *,
        detail: str | None = None,
        operation: MediaOperation | None = None,
        status: AckStatus | None = None,
        device_error: int | None = None,
    ) -> None:
        self.node_id = node_id
        self.detail = detail
        self.operation = operation
        self.status = status
        self.device_error = device_error
        super().__init__(detail or f"could not confirm command on Uma node {node_id:016x}")


class GroupConvergenceError(CommandUncertain):
    """A topology mutation with incomplete readback from the affected nodes."""

    def __init__(self, observed: GroupChange, *, detail: str | None = None) -> None:
        self.observed = observed
        super().__init__(observed.node.node_id, detail=detail)
