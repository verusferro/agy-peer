"""Run: python3 test_agy_peer.py (isolated temp dirs; never touches a live bridge or the omp daemon)."""
import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

import agy_peer

PEER = 7


class FakeTunnel:
    def __init__(self):
        self.sent = []

    def write(self, data):
        self.sent.append(json.loads(data))


class BridgeTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = temp.name
        self.run_dir = os.path.join(self.root, "run")
        os.mkdir(self.run_dir)
        for name, value in {"RUN_DIR": self.run_dir, "SUMMARIES_DB": os.path.join(self.root, "none.db"),
                            "log": lambda text: None}.items():
            patch = mock.patch.object(agy_peer, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        self.bridge = agy_peer.Bridge()
        self.bridge.tunnel = FakeTunnel()
        self.server = await asyncio.start_unix_server(self.bridge.on_waiter, self.bridge.sock)
        self.addCleanup(self.server.close)

    async def arm(self, conversation):
        reader, writer = await asyncio.open_unix_connection(self.bridge.sock)
        self.addCleanup(writer.close)
        writer.write(conversation.encode() + b"\n")
        async with asyncio.timeout(2):
            while not self.bridge.joined:
                await asyncio.sleep(0.01)
        return reader, writer

    async def deliver(self, body="hi"):
        await self.bridge.on_mesh({"t": "deliver", "id": body, "fromPid": PEER, "from": "Main", "to": "Main", "body": body})

    def receipts(self):
        return [m["receipt"] for m in self.bridge.tunnel.sent if m["t"] == "receipt"]

    async def test_conversation_id_cannot_leave_run_dir(self):
        victim = os.path.join(self.root, "hooks.json")
        with open(victim, "w") as f:
            f.write("original")
        os.mkdir(os.path.join(self.run_dir, "conv-x"))
        await self.arm("x/../../hooks")
        self.bridge.forget_conversation()
        with open(victim) as f:
            self.assertEqual(f.read(), "original")

    async def test_unjoined_session_refuses_messages(self):
        await self.deliver()
        self.assertEqual(self.receipts()[-1]["outcome"], "failed")
        self.assertEqual(self.bridge.inbox, [])

    async def test_footer_counts_unread_messages(self):
        self.bridge.joined = True
        await self.deliver("a")
        await self.deliver("b")
        self.assertIn("2 unread message(s)", self.bridge.footer())

    async def test_state_file_failure_does_not_lose_messages(self):
        with mock.patch.object(agy_peer, "write_atomic", side_effect=OSError(28, "No space left")):
            reader, writer = await self.arm("c1")
            await self.deliver("kept")
            batch = json.loads(await asyncio.wait_for(reader.readline(), 2))
            self.assertEqual(batch[0]["body"], "kept")
            writer.close()  # died before acking: the next listener must get it
            reader, _ = await self.arm("c1")
            batch = json.loads(await asyncio.wait_for(reader.readline(), 2))
        self.assertEqual(batch[0]["body"], "kept")

    async def test_listener_error_requeues_batch(self):
        self.bridge.joined = True
        await self.deliver("kept")
        self.bridge.joined = False
        with mock.patch.object(self.bridge, "publish", side_effect=RuntimeError("boom")):
            await self.arm("c1")
            async with asyncio.timeout(2):
                while self.bridge.unacked or not self.bridge.inbox:
                    await asyncio.sleep(0.01)
        self.assertEqual(self.bridge.inbox[0]["body"], "kept")

    async def test_full_inbox_does_not_spend_budget(self):
        self.bridge.joined = True
        self.bridge.inbox = [{"from": "9", "title": None, "body": "", "progress": False}] * agy_peer.MAX_INBOX
        for _ in range(agy_peer.WAKE_BUDGET):
            await self.deliver()
        self.assertEqual({r["outcome"] for r in self.receipts()}, {"failed"})
        self.bridge.inbox = []
        await self.deliver()
        self.assertEqual(self.receipts()[-1]["outcome"], "injected")

    async def test_typing_resets_only_recently_messaged_peers(self):
        now = time.time()
        for sent, allowed in ((None, False), (now - 1000, False), (now - 60, True)):
            with self.subTest(sent=sent), mock.patch.object(self.bridge, "summary", return_value=now - 5):
                self.bridge.wakes = {PEER: [now - 10] * agy_peer.WAKE_BUDGET}
                self.bridge.sent = {} if sent is None else {PEER: sent}
                self.assertEqual(self.bridge.spend(PEER), allowed)

    async def test_send_keeps_reset_earned_before_it(self):
        now = time.time()
        self.bridge.peers = {PEER: {"pid": PEER}}
        self.bridge.wakes = {PEER: [now - 10] * agy_peer.WAKE_BUDGET}
        self.bridge.sent = {PEER: now - 60}

        def reply(message, tunnel=None):
            self.bridge.pending[message["id"]].set_result({"outcome": "woken"})
        with mock.patch.object(self.bridge, "summary", return_value=now - 5), mock.patch.object(self.bridge, "emit", reply):
            _, failed = await self.bridge.call("send", {"to": str(PEER), "message": "hi"})
            self.assertFalse(failed)
            self.assertTrue(self.bridge.spend(PEER))


class ShutdownTest(unittest.TestCase):
    def test_clean_exit_leaves_no_state(self):
        with tempfile.TemporaryDirectory() as run_dir:
            code = ("import asyncio, sys, agy_peer as a; a.RUN_DIR = sys.argv[1]; a.DAEMON_DIR = sys.argv[1] + '/none'; "
                    "asyncio.run(a.Bridge().serve_mcp())")
            request = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": "peers", "_meta": {"antigravity.google/conversation_id": "abc"}}}
            with subprocess.Popen([sys.executable, "-c", code, run_dir], cwd=os.path.dirname(os.path.abspath(__file__)),
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as server:
                server.stdin.write(json.dumps(request) + "\n")
                server.stdin.flush()
                server.stdout.readline()
                self.assertIn("conv-abc.json", os.listdir(run_dir))
                _, errors = server.communicate(timeout=10)
            self.assertEqual(server.returncode, 0, errors)
            self.assertEqual(os.listdir(run_dir), ["agy_peer.py"])


if __name__ == "__main__":
    unittest.main()
