"""CLI entrypoint for a2a-task-artifact-streamer."""
import argparse
import json
from typing import List, Optional

from .core import A2AProtocolError, A2ATaskStreamManager, ArtifactPart


def run_demo(chunk_size: int = 18, after_seq: int = 2) -> dict:
    mgr = A2ATaskStreamManager(chunk_size=chunk_size)
    mgr.create_task("task-demo-001", metadata={"agent": "analyst"})
    mgr.transition("task-demo-001", "working", message="Collecting telemetry")
    mgr.transition("task-demo-001", "input-required", message="Confirm region filter")
    mgr.transition("task-demo-001", "working", message="Rendering multi-part artifact")
    mgr.stream_artifact(
        "task-demo-001",
        "summary-bundle",
        parts=[
            ArtifactPart(kind="text", content="Quarterly agent latency dropped 38% across p95 spans."),
            ArtifactPart(kind="data", content={"p95_ms": 142, "success_rate": 0.994}),
        ],
    )
    mgr.transition("task-demo-001", "completed", message="Done")
    replayed = mgr.resubscribe("task-demo-001", after_seq=after_seq)
    verified = mgr.verify_artifact("task-demo-001", "summary-bundle")
    return {
        "task_id": "task-demo-001",
        "final_state": mgr.get_task("task-demo-001").state,
        "total_events": len(mgr.get_task("task-demo-001").events),
        "resubscribe_after_seq": after_seq,
        "replayed_count": len(replayed),
        "artifact_integrity_verified": verified,
        "sample_event": replayed[0].to_jsonrpc() if replayed else None,
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="a2a-task-artifact-streamer",
        description="Run A2A task lifecycle and multi-part artifact chunk streaming.",
    )
    parser.add_argument("--chunk-size", type=int, default=18, help="Chunk byte size for artifact parts")
    parser.add_argument("--after-seq", type=int, default=2, help="Resume cursor sequence number")
    parser.add_argument("--demo", action="store_true", help="Run built-in A2A task & artifact streaming demo")
    args = parser.parse_args(argv)

    try:
        output = run_demo(chunk_size=args.chunk_size, after_seq=args.after_seq)
        print(json.dumps(output, indent=2))
        return 0
    except A2AProtocolError as exc:
        print(json.dumps({"error": exc.code, "message": exc.message}, indent=2))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
