"""Core A2A JSON-RPC task lifecycle state machine and multi-part artifact chunk sequencer."""
import base64
import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


TERMINAL_STATES: Set[str] = {"completed", "failed", "canceled"}

VALID_TRANSITIONS: Dict[str, Set[str]] = {
    "submitted": {"working", "input-required", "completed", "failed", "canceled"},
    "working": {"working", "input-required", "completed", "failed", "canceled"},
    "input-required": {"working", "completed", "failed", "canceled"},
    "completed": set(),
    "failed": set(),
    "canceled": set(),
}


class A2AProtocolError(Exception):
    """Raised on invalid A2A task state transitions, unknown tasks, or integrity errors."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class ArtifactPart:
    """Single part of a multi-part A2A artifact ('text', 'file', or 'data')."""

    kind: str
    content: Any
    mime_type: str = "text/plain"
    name: Optional[str] = None

    def encode_bytes(self) -> bytes:
        if self.kind == "text":
            return str(self.content).encode("utf-8")
        if self.kind == "file":
            if isinstance(self.content, (bytes, bytearray)):
                return bytes(self.content)
            return str(self.content).encode("utf-8")
        if self.kind == "data":
            return json.dumps(self.content, sort_keys=True, separators=(",", ":")).encode("utf-8")
        raise A2AProtocolError("UNSUPPORTED_PART_KIND", f"Unknown artifact part kind '{self.kind}'.")


@dataclass(frozen=True)
class StreamEvent:
    """Monotonically sequenced A2A JSON-RPC streaming notification."""

    task_id: str
    seq: int
    method: str
    params: Dict[str, Any]

    def to_jsonrpc(self) -> Dict[str, Any]:
        return {
            "jsonrpc": "2.0",
            "method": self.method,
            "params": {
                "cursor": self.seq,
                **self.params,
            },
        }


@dataclass
class TaskRecord:
    """Internal state for an active or completed A2A task."""

    task_id: str
    state: str = "submitted"
    history: List[str] = field(default_factory=lambda: ["submitted"])
    events: List[StreamEvent] = field(default_factory=list)
    artifact_digests: Dict[str, str] = field(default_factory=dict)
    artifact_parts_raw: Dict[str, List[Tuple[str, bytes, str]]] = field(default_factory=dict)


class A2ATaskStreamManager:
    """Manages A2A task lifecycles, chunked multi-part artifacts, and cursor-based resubscription."""

    def __init__(self, chunk_size: int = 1024) -> None:
        if chunk_size <= 0:
            raise A2AProtocolError("INVALID_CHUNK_SIZE", "chunk_size must be a positive integer.")
        self.chunk_size = chunk_size
        self._tasks: Dict[str, TaskRecord] = {}

    def create_task(self, task_id: str, metadata: Optional[Dict[str, Any]] = None) -> TaskRecord:
        if not task_id or not isinstance(task_id, str):
            raise A2AProtocolError("INVALID_TASK_ID", "task_id must be a non-empty string.")
        if task_id in self._tasks:
            raise A2AProtocolError("DUPLICATE_TASK_ID", f"Task '{task_id}' already exists.")
        record = TaskRecord(task_id=task_id)
        self._tasks[task_id] = record
        self._append_event(
            record,
            method="tasks/statusUpdate",
            params={
                "id": task_id,
                "status": {"state": "submitted", "message": "Task accepted"},
                "final": False,
                "metadata": metadata or {},
            },
        )
        return record

    def get_task(self, task_id: str) -> TaskRecord:
        record = self._tasks.get(task_id)
        if record is None:
            raise A2AProtocolError("TASK_NOT_FOUND", f"Unknown task '{task_id}'.")
        return record

    def _append_event(self, record: TaskRecord, method: str, params: Dict[str, Any]) -> StreamEvent:
        seq = len(record.events) + 1
        event = StreamEvent(task_id=record.task_id, seq=seq, method=method, params=params)
        record.events.append(event)
        return event

    def transition(self, task_id: str, new_state: str, message: str = "") -> StreamEvent:
        record = self.get_task(task_id)
        allowed = VALID_TRANSITIONS.get(record.state)
        if allowed is None or new_state not in allowed:
            raise A2AProtocolError(
                "INVALID_STATE_TRANSITION",
                f"Cannot transition task '{task_id}' from '{record.state}' to '{new_state}'.",
            )
        record.state = new_state
        record.history.append(new_state)
        return self._append_event(
            record,
            method="tasks/statusUpdate",
            params={
                "id": task_id,
                "status": {"state": new_state, "message": message},
                "final": new_state in TERMINAL_STATES,
            },
        )

    def stream_artifact(
        self,
        task_id: str,
        artifact_id: str,
        parts: List[ArtifactPart],
        name: Optional[str] = None,
    ) -> List[StreamEvent]:
        record = self.get_task(task_id)
        if record.state in TERMINAL_STATES:
            raise A2AProtocolError(
                "TASK_TERMINAL",
                f"Cannot stream artifact '{artifact_id}' to terminal task '{task_id}' ({record.state}).",
            )
        if not parts:
            raise A2AProtocolError("EMPTY_ARTIFACT_PARTS", "Artifact must contain at least one part.")

        emitted: List[StreamEvent] = []
        full_hasher = hashlib.sha256()
        part_records: List[Tuple[str, bytes, str]] = []

        total_parts = len(parts)
        for part_idx, part in enumerate(parts):
            raw_bytes = part.encode_bytes()
            full_hasher.update(raw_bytes)
            part_records.append((part.kind, raw_bytes, part.mime_type))

            slices = [raw_bytes[i : i + self.chunk_size] for i in range(0, len(raw_bytes), self.chunk_size)] or [b""]
            for chunk_idx, chunk in enumerate(slices):
                is_last_chunk = part_idx == total_parts - 1 and chunk_idx == len(slices) - 1
                chunk_sha = hashlib.sha256(chunk).hexdigest()
                if part.kind == "text":
                    encoded_chunk: Dict[str, Any] = {"type": "text", "text": chunk.decode("utf-8", errors="replace")}
                elif part.kind == "file":
                    encoded_chunk = {
                        "type": "file",
                        "file": {
                            "name": part.name or "artifact.bin",
                            "mimeType": part.mime_type,
                            "bytes": base64.b64encode(chunk).decode("ascii"),
                        },
                    }
                else:
                    encoded_chunk = {"type": "data", "data_b64": base64.b64encode(chunk).decode("ascii")}

                artifact_payload: Dict[str, Any] = {
                    "artifactId": artifact_id,
                    "name": name or artifact_id,
                    "partIndex": part_idx,
                    "chunkIndex": chunk_idx,
                    "parts": [encoded_chunk],
                    "chunkSha256": chunk_sha,
                }
                if is_last_chunk:
                    artifact_payload["artifactSha256"] = full_hasher.hexdigest()

                ev = self._append_event(
                    record,
                    method="tasks/artifactUpdate",
                    params={
                        "id": task_id,
                        "artifact": artifact_payload,
                        "append": not (part_idx == 0 and chunk_idx == 0),
                        "lastChunk": is_last_chunk,
                    },
                )
                emitted.append(ev)

        record.artifact_digests[artifact_id] = full_hasher.hexdigest()
        record.artifact_parts_raw[artifact_id] = part_records
        return emitted

    def resubscribe(self, task_id: str, after_seq: int = 0) -> List[StreamEvent]:
        """Return all events with seq > after_seq for deterministic resume."""
        record = self.get_task(task_id)
        if after_seq < 0:
            raise A2AProtocolError("INVALID_CURSOR", "after_seq cursor must be >= 0.")
        return [ev for ev in record.events if ev.seq > after_seq]

    def verify_artifact(self, task_id: str, artifact_id: str) -> bool:
        """Reassemble streamed artifact chunks from the event log and verify chunk + full SHA-256."""
        record = self.get_task(task_id)
        expected_digest = record.artifact_digests.get(artifact_id)
        if expected_digest is None:
            raise A2AProtocolError("ARTIFACT_NOT_FOUND", f"Artifact '{artifact_id}' not found on task '{task_id}'.")

        reassembled = bytearray()
        final_announced: Optional[str] = None
        for ev in record.events:
            if ev.method != "tasks/artifactUpdate":
                continue
            art = ev.params.get("artifact", {})
            if art.get("artifactId") != artifact_id:
                continue
            part = art["parts"][0]
            if part["type"] == "text":
                chunk_bytes = part["text"].encode("utf-8")
            elif part["type"] == "file":
                chunk_bytes = base64.b64decode(part["file"]["bytes"])
            else:
                chunk_bytes = base64.b64decode(part["data_b64"])

            if hashlib.sha256(chunk_bytes).hexdigest() != art.get("chunkSha256"):
                return False
            reassembled.extend(chunk_bytes)
            if ev.params.get("lastChunk"):
                final_announced = art.get("artifactSha256")

        actual_digest = hashlib.sha256(bytes(reassembled)).hexdigest()
        return actual_digest == expected_digest and actual_digest == final_announced
