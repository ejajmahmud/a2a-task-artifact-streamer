"""A2A Task Artifact Streamer: lifecycle state machine, chunk sequencer, and resume cursor store."""
from .core import (
    TERMINAL_STATES,
    VALID_TRANSITIONS,
    A2AProtocolError,
    A2ATaskStreamManager,
    ArtifactPart,
    StreamEvent,
    TaskRecord,
)

__version__ = "0.1.0"
__all__ = [
    "TERMINAL_STATES",
    "VALID_TRANSITIONS",
    "A2AProtocolError",
    "A2ATaskStreamManager",
    "ArtifactPart",
    "StreamEvent",
    "TaskRecord",
]
