"""Unit tests for a2a_task_artifact_streamer."""
import io
import json
import unittest
from contextlib import redirect_stdout

from a2a_task_artifact_streamer import A2AProtocolError, A2ATaskStreamManager, ArtifactPart
from a2a_task_artifact_streamer.cli import main


class TestA2ATaskArtifactStreamer(unittest.TestCase):
    def test_lifecycle_chunking_resubscribe_and_verify(self) -> None:
        mgr = A2ATaskStreamManager(chunk_size=10)
        mgr.create_task("t1")
        mgr.transition("t1", "working", "running")
        mgr.transition("t1", "input-required", "need token")
        mgr.transition("t1", "working", "resumed")
        chunks = mgr.stream_artifact(
            "t1",
            "a1",
            [
                ArtifactPart(kind="text", content="0123456789abcdefghij"),
                ArtifactPart(kind="file", content=b"\x01\x02\x03\x04", mime_type="application/octet-stream", name="raw.bin"),
                ArtifactPart(kind="data", content={"ok": True}),
            ],
        )
        self.assertGreaterEqual(len(chunks), 4)
        self.assertTrue(chunks[-1].params["lastChunk"])
        self.assertFalse(chunks[0].params["append"])
        self.assertTrue(chunks[1].params["append"])

        mgr.transition("t1", "completed")
        self.assertTrue(mgr.verify_artifact("t1", "a1"))
        replay = mgr.resubscribe("t1", after_seq=3)
        self.assertEqual([e.seq for e in replay], list(range(4, len(mgr.get_task("t1").events) + 1)))

    def test_invalid_transitions_and_tamper_detection(self) -> None:
        mgr = A2ATaskStreamManager(chunk_size=8)
        mgr.create_task("t2")
        mgr.transition("t2", "failed", "boom")
        with self.assertRaises(A2AProtocolError) as ctx:
            mgr.transition("t2", "working")
        self.assertEqual(ctx.exception.code, "INVALID_STATE_TRANSITION")
        with self.assertRaises(A2AProtocolError):
            mgr.stream_artifact("t2", "a2", [ArtifactPart(kind="text", content="nope")])

        mgr.create_task("t3")
        mgr.transition("t3", "working")
        mgr.stream_artifact("t3", "a3", [ArtifactPart(kind="text", content="hello world")])
        # Tamper stored chunk payload to verify SHA-256 detection catches corruption
        for ev in mgr.get_task("t3").events:
            if ev.method == "tasks/artifactUpdate":
                ev.params["artifact"]["parts"][0]["text"] = "TAMPERED"
                break
        self.assertFalse(mgr.verify_artifact("t3", "a3"))

    def test_cli_demo(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--demo"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["final_state"], "completed")
        self.assertTrue(payload["artifact_integrity_verified"])


if __name__ == "__main__":
    unittest.main()
