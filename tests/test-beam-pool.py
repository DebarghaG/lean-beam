#!/usr/bin/env python3
"""Pool admission, cancellation, and private protocol tests."""

import asyncio
import hashlib
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.beam_pool.pool import Pool
from scripts.beam_pool.mcp import Mcp
from scripts.beam_pool.protocol import Failure, canonical, fields
from scripts.beam_pool.transport import RpcServer, rpc, read_frame
from scripts.beam_pool.worker import Worker
from scripts.beam_pool.revisions import Revisions
from scripts.beam_pool.workspace import SharedView, Workspace

TOKEN = "pool-test-capability-0001"


class ProtocolTest(unittest.TestCase):
    def test_closed_records(self):
        for value in [None, [], {"a": 1, "extra": 2}]:
            with self.assertRaises(Failure):
                fields(value, {"a"})


class McpLifetimeTest(unittest.IsolatedAsyncioTestCase):
    async def test_workspace_retirement_bounds_a_cancellation_draining_call(self):
        worker = Worker(Path.cwd(), Path("unused"), Path("unused"), Path("unused"))
        release = asyncio.Event()
        completed = asyncio.Event()

        async def call(*args):
            try:
                await release.wait()
            except asyncio.CancelledError:
                # MCP waits for the terminal response after sending cancellation.
                await release.wait()
            completed.set()
            return {}

        worker.mcp = SimpleNamespace(call=call)
        worker.begin_recycle = Mock()
        context = SimpleNamespace(group="a", environment="e", users=0, retired=False,
                                  view=SimpleNamespace(root=Path.cwd(), close=Mock()))
        worker.contexts[("a", "e")] = context
        timeout = asyncio.timeout
        task = None
        try:
            with patch("scripts.beam_pool.worker.asyncio.timeout", side_effect=lambda _: timeout(.02)):
                task = asyncio.create_task(worker.drop_context(context))
                done, _ = await asyncio.wait({task}, timeout=.2)
            self.assertIn(task, done, "workspace retirement ignored its deadline")
            await task
            worker.begin_recycle.assert_called_once_with(worker.mcp)
            self.assertFalse(completed.is_set())
        finally:
            release.set()
            if task:
                await task
        await asyncio.wait_for(completed.wait(), 1)

    async def test_tool_errors_use_the_typed_mcp_contract(self):
        mcp = Mcp([], str(Path.cwd()), 1)
        error = {"code": "contentModified", "message": "source changed", "data": {"version": 3}}

        async def send(message):
            mcp.pending[message["id"]].result.set_result({
                "result": {"isError": True, "structuredContent": error}})

        mcp.send = send
        with self.assertRaises(Failure) as failure:
            await mcp.call("lean_run_at", {})
        self.assertEqual(failure.exception.code, "contentModified")
        self.assertEqual(failure.exception.message, "source changed")
        self.assertEqual(failure.exception.data, {"version": 3})
        for error in [{"error": error}, {"code": 1, "message": "wrong code type"},
                      {"code": "contentModified"}, {"code": "error", "message": None}]:
            with self.subTest(error=error), self.assertRaises(Failure) as failure:
                await mcp.call("lean_run_at", {})
            self.assertEqual(failure.exception.code, "protocolError")

    async def test_failed_drain_retires_worker(self):
        worker = Worker(Path.cwd(), Path("unused"), Path("unused"), Path("unused"))
        worker.begin_recycle = Mock()
        old = object()
        async def invalid_reply():
            raise ValueError("invalid terminal result")
        task = asyncio.create_task(invalid_reply())
        await asyncio.gather(task, return_exceptions=True)
        await worker.drain(task, old, [], "Proof.lean")
        worker.begin_recycle.assert_called_once_with(old)

    async def test_cancelled_success_releases_discarded_handle(self):
        # Reply successfully after cancellation wins, as an uninterruptible tactic may do.
        code = '''import json, os, sys
pending = None
handles = 0
def reply(identity, result):
    print(json.dumps({"jsonrpc": "2.0", "id": identity,
        "result": {"isError": False, "structuredContent": result}}), flush=True)
for line in sys.stdin:
    message = json.loads(line)
    if message["method"] == "notifications/cancelled":
        handles += 1
        reply(pending, {"next_handle": {"id": 1}})
    elif message["params"]["name"] == "wait":
        pending = message["id"]
        print(json.dumps({"jsonrpc": "2.0", "method": "notifications/progress",
            "params": {"progressToken": pending}}), flush=True)
    elif message["params"]["name"] == "lean_release":
        handles -= 1
        reply(message["id"], {})
    else:
        reply(message["id"], {"handles": handles,
            "credentials": any(k in os.environ for k in ("BEAM_POOL_TOKEN", "BEAM_LEAN_POOL_CONFIG"))})
'''
        mcp = Mcp([sys.executable, "-c", code], str(Path.cwd()), 1, drain_on_cancel=True)
        self.addAsyncCleanup(mcp.close)
        with patch.dict(os.environ, BEAM_POOL_TOKEN=TOKEN, BEAM_LEAN_POOL_CONFIG="unused"):
            await mcp.start()
        worker = Worker(Path.cwd(), Path("unused"), Path("unused"), Path("unused"))
        worker.snapshot = SimpleNamespace(root=Path.cwd())
        started = asyncio.Event()
        async def emit(event):
            started.set()
        async def execute():
            result = await mcp.call("wait", {}, emit)
            worker.handles[canonical(result["next_handle"])] = 0
            return {"result": result}
        task = asyncio.create_task(execute())
        await asyncio.wait_for(started.wait(), 2)
        await worker.drain(task, mcp, [SimpleNamespace(view=SimpleNamespace(root=Path.cwd()))], "Proof.lean")
        self.assertEqual(await mcp.call("inspect", {}), {"handles": 0, "credentials": False})
        self.assertFalse(worker.handles)
        self.assertIsNone(worker.reset_task)


class SchedulingTest(unittest.IsolatedAsyncioTestCase):
    """Deterministically exercise admission and disconnects without tactic timing races."""
    async def asyncSetUp(self):
        self.gate = asyncio.Event()
        self.started = []
        self.cancelled = asyncio.Event()
        self.cancel_gate = asyncio.Event()
        self.cancel_gate.set()
        self.servers = []
        endpoints = []
        for index in range(2):
            async def dispatch(op, args, emit, index=index):
                if op == "info":
                    return dict(snapshot="s", runtime="r", generation=str(index), slots=1, busy=0,
                                handles=0, ready=True, completed=0, failures=0, restarts=0)
                if op == "publish":
                    wire = {k: v for k, v in args.items() if k != "generation"}
                    return {"revision": hashlib.sha256(canonical(wire)).hexdigest(), "missing": []}
                text = args.get("text", op)
                self.started.append(text)
                if text == "block":
                    try:
                        await self.gate.wait()
                    except asyncio.CancelledError:
                        self.cancelled.set()
                        await self.cancel_gate.wait()
                        raise
                result = {"success": True, "next_handle": None}
                if args.get("store") or op == "runWith":
                    result["next_handle"] = {"id": len(self.started)}
                return {"generation": str(index), "result": result}
            server = RpcServer(dispatch, TOKEN)
            endpoints.append(await server.start("127.0.0.1", 0))
            self.servers.append(server)
        self.pool = Pool(endpoints, TOKEN, per_group=3, timeout=10)
        await self.pool.start()
        self.gateway = RpcServer(self.pool.dispatch, TOKEN)
        self.address = await self.gateway.start("127.0.0.1", 0)

    async def asyncTearDown(self):
        await self.gateway.close()
        await self.pool.close()
        for server in self.servers:
            await server.close()

    async def run_at(self, text, *, group="a", snapshot="s", store=False, **changes):
        revision = self.pool.projects.publish({"snapshot": snapshot, "group": group,
                                              "sequence": 1, "files": {}})["revision"]
        return await rpc(self.address, TOKEN, "runAt", {
            "snapshot": snapshot, "path": "Proof.lean", "line": 0, "character": 0,
            "text": text, "source": "fixture", "store": store, "group": group,
            "revision": revision, **changes})

    async def run_with(self, handle, text, *, linear=False):
        return await rpc(self.address, TOKEN, "runWith", {
            "handle": handle, "text": text, "linear": linear, "source": "fixture", "group": "a"})

    async def release(self, handle):
        return await rpc(self.address, TOKEN, "release", {"handle": handle, "group": "a"})

    async def test_rejects_invalid_execution_parameters(self):
        for changes in [{"path": "../secret.lean"}, {"line": True}, {"store": 1}, {"extra": True}]:
            with self.subTest(changes=changes), self.assertRaises(Failure) as error:
                await self.run_at("skip", **changes)
            self.assertEqual(error.exception.code, "invalidParams")
        self.assertFalse(self.started)

    async def test_capability(self):
        with self.assertRaises(Failure) as error:
            await rpc(self.address, "wrong", "info", {})
        self.assertEqual(error.exception.code, "unauthorized")

    async def until(self, condition):
        async with asyncio.timeout(3):
            while not condition():
                await asyncio.sleep(.005)

    async def test_fair_admission_and_bounded_groups(self):
        # Reserve the second peer so only one slot can run.
        list(self.pool.peers.values())[1].busy = 1
        first = asyncio.create_task(self.run_at("block"))
        await self.until(lambda: "block" in self.started)
        a1 = asyncio.create_task(self.run_at("a1"))
        a2 = asyncio.create_task(self.run_at("a2"))
        await self.until(lambda: self.pool.queued == 2)
        with self.assertRaises(Failure) as failure:
            await self.run_at("excess")
        self.assertEqual(failure.exception.code, "overloaded")
        b1 = asyncio.create_task(self.run_at("b1", group="b"))
        await self.until(lambda: self.pool.queued == 3)
        self.gate.set()
        await asyncio.gather(first, a1, a2, b1)
        self.assertEqual(self.started, ["block", "a1", "b1", "a2"])

    async def test_pinned_queue_bypass_and_reader_exclusion(self):
        root = (await self.run_at("root", store=True))["result"]["next_handle"]
        first = asyncio.create_task(self.run_with(root, "block"))
        await self.until(lambda: "block" in self.started)
        pinned = asyncio.create_task(self.run_with(root, "pinned"))
        await self.until(lambda: self.pool.queued == 1)
        with self.assertRaises(Failure) as failure:
            await self.release(root)
        self.assertEqual(failure.exception.code, "handleBusy")
        # Same group, later arrival: it can use the otherwise idle worker.
        await self.run_at("independent")
        self.assertNotIn("pinned", self.started)
        self.gate.set()
        await asyncio.gather(first, pinned)

    async def test_active_disconnect_cancels_only_its_request(self):
        first = asyncio.create_task(self.run_at("block"))
        second = asyncio.create_task(self.run_at("block"))
        await self.until(lambda: self.started.count("block") == 2)
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
        await self.until(self.cancelled.is_set)
        self.gate.set()
        self.assertTrue((await second)["result"]["success"])
        await self.until(lambda: not self.pool.jobs)
        self.assertEqual(self.pool.running, 0)
        self.assertEqual(self.pool.groups, {})

    async def test_queued_disconnect_releases_admission(self):
        for peer in self.pool.peers.values():
            peer.busy = 1
        task = asyncio.create_task(self.run_at("queued", store=True))
        await self.until(lambda: self.pool.queued == 1)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await self.until(lambda: not self.pool.jobs)
        self.assertEqual(self.started, [])
        self.assertEqual(self.pool.queued, 0)
        self.assertEqual(self.pool.reserved_handles, 0)
        self.assertEqual(self.pool.groups, {})

    async def test_cancellation_holds_worker_slot_until_drain(self):
        list(self.pool.peers.values())[1].busy = 1
        self.cancel_gate.clear()
        first = asyncio.create_task(self.run_at("block"))
        await self.until(lambda: "block" in self.started)
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
        await self.until(self.cancelled.is_set)
        following = asyncio.create_task(self.run_at("following"))
        try:
            await self.until(lambda: self.pool.queued == 1 or "following" in self.started)
            self.assertNotIn("following", self.started)
            self.assertEqual(self.pool.running, 1)
        finally:
            self.cancel_gate.set()
            await following

    async def test_unacknowledged_cancellation_retires_peer(self):
        owner, other = self.pool.peers.values()
        other.busy = 1
        self.pool.background[0].cancel()
        await asyncio.gather(self.pool.background[0], return_exceptions=True)
        self.cancel_gate.clear()
        first = asyncio.create_task(self.run_at("block"))
        await self.until(lambda: "block" in self.started)
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
        try:
            async with asyncio.timeout(7):
                while self.pool.jobs:
                    await asyncio.sleep(.01)
            self.assertFalse(owner.info["ready"])
            self.assertEqual(owner.busy, 0)
        finally:
            self.cancel_gate.set()

    async def test_completed_requests_are_not_retained(self):
        root = (await self.run_at("root", store=True))["result"]["next_handle"]
        for _ in range(300):
            root = (await self.run_with(root, "step", linear=True))["result"]["next_handle"]
        await self.until(lambda: not self.pool.jobs)
        self.assertEqual(len(self.pool.handles), 1)
        self.assertEqual(self.pool.reserved_handles, 0)
        await self.release(root)
        self.assertFalse(self.pool.handles)

    async def test_queued_consumers_preserve_handle_on_disconnect_or_timeout(self):
        for op in ("linear", "release"):
            for ending in ("disconnect", "timeout"):
                with self.subTest(op=op, ending=ending):
                    root = (await self.run_at("root", store=True))["result"]["next_handle"]
                    before = list(self.started)
                    for peer in self.pool.peers.values():
                        peer.busy = 1
                    self.pool.timeout = .1 if ending == "timeout" else 10
                    call = self.run_with(root, "step", linear=True) if op == "linear" else self.release(root)
                    task = asyncio.create_task(call)
                    await self.until(lambda: self.pool.queued == 1)
                    with self.assertRaises(Failure) as busy:
                        await self.run_with(root, "reader")
                    self.assertEqual(busy.exception.code, "handleBusy")
                    if ending == "disconnect":
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                    else:
                        with self.assertRaises(Failure) as failure:
                            await task
                        self.assertEqual(failure.exception.code, "deadlineExceeded")
                    await self.until(lambda: not self.pool.jobs)
                    self.assertEqual(self.started, before)
                    self.assertIn(root, self.pool.handles)
                    self.assertEqual(self.pool.reserved_handles, 0)
                    self.pool.timeout = 10
                    for peer in self.pool.peers.values():
                        peer.busy = 0
                    self.pool.wakeup.set()
                    await self.release(root)

    async def test_worker_rejection_preserves_handle_and_readiness(self):
        from scripts.beam_pool import pool as module
        root = (await self.run_at("root", store=True))["result"]["next_handle"]
        owner = self.pool.handles[root].peer
        real_rpc = module.rpc
        for code in ("overloaded", "contentModified"):
            async def reject(endpoint, token, op, args, *rest, **kwargs):
                if args.get("text") == "reject":
                    raise Failure(code, "request rejected before execution")
                return await real_rpc(endpoint, token, op, args, *rest, **kwargs)
            with patch.object(module, "rpc", side_effect=reject):
                with self.assertRaises(Failure) as failure:
                    await self.run_with(root, "reject", linear=True)
                self.assertEqual(failure.exception.code, code)
            self.assertIn(root, self.pool.handles)
            self.assertTrue(owner.info["ready"])
            child = (await self.run_with(root, "step"))["result"]["next_handle"]
            await self.release(child)

    async def test_expiry_skips_changed_generation(self):
        root = (await self.run_at("root", store=True))["result"]["next_handle"]
        handle = self.pool.handles[root]
        handle.peer.info["generation"] = "replacement"
        with patch("scripts.beam_pool.pool.rpc") as release:
            await self.pool.expire_handles()
        release.assert_not_awaited()
        self.assertNotIn(root, self.pool.handles)

    async def test_expiry_does_not_block_discovery_or_other_workers(self):
        from scripts.beam_pool import pool as module
        await self.run_at("first", store=True)
        await self.run_at("second", store=True)
        for handle in self.pool.handles.values():
            handle.touched -= self.pool.handle_ttl + 1
        entered, unblock = set(), asyncio.Event()
        real_rpc = module.rpc
        async def release(endpoint, token, op, args, *rest, **kwargs):
            if op == "release":
                entered.add(endpoint)
                await unblock.wait()
                return {}
            return await real_rpc(endpoint, token, op, args, *rest, **kwargs)
        with patch.object(module, "rpc", side_effect=release), \
             patch.object(self.pool, "discover", wraps=self.pool.discover) as discover:
            try:
                await self.until(lambda: len(entered) == 2)
                count = discover.await_count
                await self.until(lambda: discover.await_count > count)
            finally:
                unblock.set()
                await self.until(lambda: not self.pool.handles)

    async def test_discovery_gap_preserves_peer_identity(self):
        root = (await self.run_at("root", store=True))["result"]["next_handle"]
        owner = self.pool.handles[root].peer
        self.pool.endpoints.remove(owner.endpoint)
        await self.pool.discover()
        with self.assertRaises(Failure) as failure:
            await self.run_with(root, "step")
        self.assertEqual(failure.exception.code, "contentModified")
        self.pool.endpoints.append(owner.endpoint)
        await self.pool.discover()
        self.assertIs(self.pool.peers[owner.endpoint], owner)
        self.assertTrue((await self.run_with(root, "step"))["result"]["success"])

    async def test_connection_cap_applies_before_first_frame(self):
        server = RpcServer(self.pool.dispatch, TOKEN, max_connections=1)
        address = await server.start("127.0.0.1", 0)
        writers = []
        try:
            _, first = await asyncio.open_connection(*address)
            writers.append(first)
            await self.until(lambda: len(server.tasks) == 1)
            reader, second = await asyncio.open_connection(*address)
            writers.append(second)
            self.assertEqual(await asyncio.wait_for(reader.read(), 1), b"")
            self.assertEqual(len(server.tasks), 1)
        finally:
            for writer in writers:
                writer.close()
            await asyncio.gather(*(writer.wait_closed() for writer in writers))
            await server.close()

    async def test_health_deadline_does_not_wait_for_execution_cleanup(self):
        unblock = asyncio.Event()
        async def slow_info(op, args, emit):
            try:
                await unblock.wait()
            except asyncio.CancelledError:
                await unblock.wait()
                raise
            return {}
        server = RpcServer(slow_info, TOKEN)
        address = await server.start("127.0.0.1", 0)
        try:
            with self.assertRaises(Failure) as failure:
                await asyncio.wait_for(rpc(address, TOKEN, "info", {}, timeout=.05), .5)
            self.assertEqual(failure.exception.code, "deadlineExceeded")
        finally:
            unblock.set()
            await server.close()

    async def test_wrong_snapshot_fails_without_waiting_for_deadline(self):
        with self.assertRaises(Failure) as failure:
            await self.run_at("skip", snapshot="different")
        self.assertEqual(failure.exception.code, "contentModified")

    async def test_mixed_runtime_rejected_even_when_peer_busy(self):
        peer = list(self.pool.peers.values())[1]
        peer.info["runtime"], peer.busy = "different", 1
        with self.assertRaises(Failure) as failure:
            await self.run_at("skip")
        self.assertEqual(failure.exception.code, "contentModified")

    async def test_malformed_frames_and_typed_response(self):
        for payload in [b'{"id":1,"id":2}\n', b'{"n":NaN}\n', b'[]\n']:
            reader = asyncio.StreamReader()
            reader.feed_data(payload)
            reader.feed_eof()
            with self.assertRaises(Failure):
                await read_frame(reader)
        async def invalid(op, args, emit):
            return []
        server = RpcServer(invalid, TOKEN)
        address = await server.start("127.0.0.1", 0)
        try:
            with self.assertRaises(Failure) as failure:
                await rpc(address, TOKEN, "info", {})
            self.assertEqual(failure.exception.code, "protocolError")
        finally:
            await server.close()


class AffinityCase(unittest.IsolatedAsyncioTestCase):
    """Two one-slot workers that record which of them ran each request."""
    workers, contexts, place = 2, 2, "best"

    async def asyncSetUp(self):
        self.gate = asyncio.Event()
        self.ran = []                                   # (worker, text) in start order
        self.generations = [f"g{i}" for i in range(self.workers)]
        self.reported_busy = [0] * self.workers
        self.ready = [True] * self.workers
        self.broken: dict[int, str] = {}                # worker -> failure code
        self.servers, endpoints = [], []
        for index in range(self.workers):
            async def dispatch(op, args, emit, index=index):
                if op == "info":
                    return dict(snapshot="s", runtime="r", generation=self.generations[index], slots=1,
                                busy=self.reported_busy[index], handles=0, ready=self.ready[index],
                                completed=0, failures=0, restarts=0)
                if op == "publish":
                    wire = {k: v for k, v in args.items() if k != "generation"}
                    return {"revision": hashlib.sha256(canonical(wire)).hexdigest(), "missing": []}
                text = args.get("text", op)
                self.ran.append((index, text))
                if index in self.broken:
                    raise Failure(self.broken[index], "fixture failure")
                if text.startswith("block"):
                    await self.gate.wait()
                result = {"success": True, "next_handle": None}
                if args.get("store") or op == "runWith":
                    result["next_handle"] = {"id": len(self.ran)}
                return {"generation": self.generations[index], "result": result}
            server = RpcServer(dispatch, TOKEN)
            endpoints.append(await server.start("127.0.0.1", 0))
            self.servers.append(server)
        self.pool = Pool(endpoints, TOKEN, timeout=10, affinity_contexts=self.contexts, affinity_place=self.place)
        await self.pool.start()
        self.gateway = RpcServer(self.pool.dispatch, TOKEN)
        self.address = await self.gateway.start("127.0.0.1", 0)
        self.order = [self.pool.peers[e] for e in endpoints]

    async def asyncTearDown(self):
        self.gate.set()
        await self.gateway.close()
        await self.pool.close()
        for server in self.servers:
            await server.close()

    async def run_at(self, text, group, *, store=False, files=None):
        revision = self.pool.projects.publish({"snapshot": "s", "group": group, "sequence": 1,
                                               "files": files or {}})["revision"]
        return await rpc(self.address, TOKEN, "runAt", {
            "snapshot": "s", "path": "Proof.lean", "line": 0, "character": 0, "text": text,
            "source": "fixture", "store": store, "group": group, "revision": revision})

    async def until(self, condition):
        async with asyncio.timeout(5):
            while not condition():
                await asyncio.sleep(.005)

    def worker_of(self, text):
        return next(w for w, t in self.ran if t == text)


class AffinityTest(AffinityCase):
    """Agents stay on the worker that holds their workspace when --affinity-contexts is set."""

    async def test_agent_stays_on_one_worker_while_another_is_idle(self):
        for i in range(6):
            await self.run_at(f"p{i}", "a")
        self.assertEqual({w for w, _ in self.ran}, {self.ran[0][0]})

    async def test_agents_spread_over_workers(self):
        await self.run_at("a0", "a")
        await self.run_at("b0", "b")
        self.assertNotEqual(self.worker_of("a0"), self.worker_of("b0"))
        await self.run_at("a1", "a")
        await self.run_at("b1", "b")
        self.assertEqual(self.worker_of("a0"), self.worker_of("a1"))
        self.assertEqual(self.worker_of("b0"), self.worker_of("b1"))

    async def test_probe_waits_for_its_busy_worker_and_does_not_block_others(self):
        first = asyncio.create_task(self.run_at("block", "a"))
        await self.until(lambda: self.ran)
        second = asyncio.create_task(self.run_at("second", "a"))
        await self.until(lambda: self.pool.queued == 1)
        await self.run_at("other", "b")                 # the idle worker still serves other agents
        self.assertEqual([t for _, t in self.ran], ["block", "other"])
        self.gate.set()
        await asyncio.gather(first, second)
        self.assertEqual(self.worker_of("second"), self.worker_of("block"))

    async def test_new_agent_waits_rather_than_evicting_from_an_idle_full_worker(self):
        # Fill worker x with two agents and y with one, then keep y busy. A new agent belongs on y,
        # which has room, even though x is idle.
        for g in ("a", "b", "c"):
            await self.run_at(g, g)
        counts = [len(p.workspaces) for p in self.order]
        self.assertEqual(sorted(counts), [1, 2])
        roomy = counts.index(1)
        owner = next(g for g in ("a", "b", "c") if self.worker_of(g) == roomy)
        blocked = asyncio.create_task(self.run_at("block", owner))
        await self.until(lambda: ("block" in [t for _, t in self.ran]))
        new = asyncio.create_task(self.run_at("new", "d"))
        await self.until(lambda: self.pool.queued == 1)
        self.assertNotIn("new", [t for _, t in self.ran])
        self.gate.set()
        await asyncio.gather(blocked, new)
        self.assertEqual(self.worker_of("new"), roomy)

    async def test_full_workers_give_up_the_stalest_workspace(self):
        for g in ("a", "b", "c", "d"):                  # two workspaces on each of two workers
            await self.run_at(g, g)
        for g in ("b", "c", "d"):                       # a is now the stalest
            await self.run_at(g + "1", g)
        await self.run_at("e", "e")
        self.assertEqual(self.worker_of("e"), self.worker_of("a"))
        self.assertFalse(any(any(k[0] == "a" for k in p.workspaces) for p in self.order))

    async def test_restarted_worker_is_not_assumed_to_hold_anything(self):
        await self.run_at("a0", "a")
        home = self.ran[0][0]
        self.generations[home] = "restarted"
        await self.until(lambda: self.order[home].info.get("generation") == "restarted")
        self.assertFalse(any(p.holds(w) for p in self.order for w in list(p.workspaces)))
        await self.run_at("a1", "a")
        self.assertEqual(sum(p.holds(w) for p in self.order for w in p.workspaces), 1)

    async def test_agent_moves_when_its_worker_is_not_ready(self):
        await self.run_at("a0", "a")
        home = self.ran[0][0]
        self.ready[home] = False
        await self.until(lambda: not self.order[home].info["ready"])
        await self.run_at("a1", "a")
        self.assertEqual(self.worker_of("a1"), 1 - home)

    async def test_agent_moves_off_a_worker_that_cannot_serve_it(self):
        await self.run_at("a0", "a")
        home = self.ran[0][0]
        self.broken[home] = "internalError"
        with self.assertRaises(Failure):
            await self.run_at("a1", "a")
        await self.run_at("a2", "a")                    # one failure, then elsewhere
        self.assertEqual(self.worker_of("a2"), 1 - home)
        await self.run_at("new", "b")                   # and nobody new is sent to it
        self.assertEqual(self.worker_of("new"), 1 - home)

    async def test_proof_errors_and_deadlines_do_not_move_an_agent(self):
        await self.run_at("a0", "a")
        home = self.ran[0][0]
        self.broken[home] = "deadlineExceeded"
        with self.assertRaises(Failure):
            await self.run_at("a1", "a")
        del self.broken[home]
        await self.run_at("a2", "a")
        self.assertEqual(self.worker_of("a2"), home)

    async def test_worker_still_draining_is_not_sent_work(self):
        await self.run_at("a0", "a")
        home = self.ran[0][0]
        self.reported_busy[home] = 1                    # the worker is busy, the gateway sent nothing
        await self.until(lambda: self.order[home].draining())
        waiting = asyncio.create_task(self.run_at("a1", "a"))
        await self.until(lambda: self.pool.queued == 1)
        self.assertNotIn("a1", [t for _, t in self.ran])
        self.reported_busy[home] = 0
        await waiting
        self.assertEqual(self.worker_of("a1"), home)

    async def test_changed_build_artifacts_are_a_different_workspace(self):
        await self.run_at("a0", "a")
        digest = hashlib.sha256(b"x").hexdigest()
        self.pool.projects.blob(digest).write_bytes(b"x")
        self.pool.projects.blobs[digest] = (1, time.monotonic())
        await self.run_at("a1", "a", files={".lake/build/lib/lean/Dep.olean": digest})
        keys = [k for p in self.order for k in p.workspaces]
        self.assertEqual(len([k for k in keys if k[0] == "a"]), 2)

    async def test_continuations_stay_with_their_owner_and_keep_it_fresh(self):
        handle = (await self.run_at("a0", "a", store=True))["result"]["next_handle"]
        home = self.ran[0][0]
        before = dict(self.order[home].workspaces)
        await rpc(self.address, TOKEN, "runWith", {"handle": handle, "text": "more", "linear": False,
                                                   "source": "fixture", "group": "a"})
        self.assertEqual(self.worker_of("more"), home)
        self.assertGreater(list(self.order[home].workspaces.values())[-1], list(before.values())[-1])


class FreePlacementTest(AffinityCase):
    """--affinity-place free (the default): a workspace no worker holds goes to a free worker, never waits for a
    busy one."""
    place = "free"

    async def test_new_agent_takes_the_idle_worker_that_evicts_least(self):
        # As in the "best" test: x holds two agents, y one and is busy. Now the new agent takes x at once.
        for g in ("a", "b", "c"):
            await self.run_at(g, g)
        counts = [len(p.workspaces) for p in self.order]
        roomy = counts.index(1)
        owner = next(g for g in ("a", "b", "c") if self.worker_of(g) == roomy)
        blocked = asyncio.create_task(self.run_at("block", owner))
        await self.until(lambda: ("block" in [t for _, t in self.ran]))
        await self.run_at("new", "d")
        self.assertEqual(self.worker_of("new"), 1 - roomy)
        self.gate.set()
        await blocked

    async def test_agent_still_waits_for_the_worker_that_holds_it(self):
        first = asyncio.create_task(self.run_at("block", "a"))
        await self.until(lambda: self.ran)
        second = asyncio.create_task(self.run_at("second", "a"))
        await self.until(lambda: self.pool.queued == 1)
        self.gate.set()
        await asyncio.gather(first, second)
        self.assertEqual(self.worker_of("second"), self.worker_of("block"))

    async def test_new_agent_waits_when_every_worker_is_busy(self):
        blocks = [asyncio.create_task(self.run_at(f"block{g}", g)) for g in ("a", "b")]
        await self.until(lambda: len(self.ran) == 2)
        new = asyncio.create_task(self.run_at("new", "c"))
        await self.until(lambda: self.pool.queued == 1)
        self.gate.set()
        await asyncio.gather(*blocks, new)
        self.assertIn(self.worker_of("new"), {0, 1})

    def test_rejects_an_unknown_rule(self):
        with self.assertRaises(Failure):
            Pool([], TOKEN, affinity_contexts=2, affinity_place="nearest")

    def test_is_the_default(self):
        self.assertEqual(Pool([], TOKEN, affinity_contexts=2).affinity_place, "free")


class AffinityOffTest(AffinityCase):
    """Without the option requests go to the least busy worker and nothing is recorded."""
    contexts = 0

    async def test_requests_spread_over_workers(self):
        for i in range(6):
            await self.run_at(f"p{i}", "a")
        self.assertEqual({w for w, _ in self.ran}, {0, 1})
        self.assertFalse(any(p.workspaces for p in self.order))

    async def test_request_uses_an_idle_worker_at_once(self):
        first = asyncio.create_task(self.run_at("block", "a"))
        await self.until(lambda: self.ran)
        await self.run_at("second", "a")
        self.assertNotEqual(self.worker_of("second"), self.worker_of("block"))
        self.gate.set()
        await first


class RevisionTest(unittest.TestCase):
    def setUp(self):
        self.store = Revisions(max_bytes=128, max_revisions=2, ttl=1)
        self.addCleanup(self.store.close)

    def put(self, value, upload="file", offset=0, last=True, group="a"):
        return self.store.put({"group": group, "upload": upload, "offset": offset,
                               "data": value.hex(), "last": last})["digest"]

    def publish(self, files, sequence=1, group="a", pinned=frozenset()):
        return self.store.publish({"snapshot": "base", "group": group,
                                   "sequence": sequence, "files": files}, pinned)

    def test_chunks_are_ordered_bounded_and_deduplicated(self):
        self.assertIsNone(self.put(b"ab", last=False))
        with self.assertRaises(Failure):
            self.put(b"c", offset=1)
        digest = self.put(b"c", offset=2)
        self.assertEqual(digest, hashlib.sha256(b"abc").hexdigest())
        self.assertEqual(self.put(b"abc", upload="again"), digest)
        self.assertEqual(self.store.used, 3)
        with self.assertRaises(Failure):
            self.put(b"x" * 129, upload="overflow")
        self.assertEqual(self.store.used, 3)

    def test_publication_is_complete_and_owned_by_one_group(self):
        digest = hashlib.sha256(b"proof").hexdigest()
        self.assertEqual(self.publish({"Proof.lean": digest}), {"revision": None, "missing": [digest]})
        self.put(b"proof")
        identity = self.publish({"Proof.lean": digest})["revision"]
        with self.assertRaises(Failure):
            self.store.get(identity, "b")
        for path in ("../secret.lean", "/secret.lean", ".beam/private.lean", ".env"):
            with self.subTest(path=path), self.assertRaises(Failure):
                self.publish({path: digest})

    def test_incomplete_revision_reserves_its_uploaded_files(self):
        self.store.max_bytes = 4
        first, second = hashlib.sha256(b"ab").hexdigest(), hashlib.sha256(b"cde").hexdigest()
        result = self.publish({"A.olean": first, "B.olean": second})
        self.assertIsNone(result["revision"])
        identity = next(iter(self.store.revisions))
        with self.assertRaises(Failure):
            self.store.get(identity, "a")
        self.put(b"ab")
        with self.assertRaises(Failure) as error:
            self.put(b"cde")
        self.assertEqual(error.exception.code, "resourceExhausted")
        self.assertTrue(self.store.blob(first).exists())

    def test_source_edits_reuse_environment_but_artifacts_do_not(self):
        first, second = self.put(b"a"), self.put(b"b")
        a = self.store.get(self.publish({"Proof.lean": first})["revision"], "a")
        b = self.store.get(self.publish({"Proof.lean": second}, 2)["revision"], "a")
        self.assertNotEqual(a.identity, b.identity)
        self.assertEqual(a.environment, b.environment)
        c = self.store.get(self.publish({"Helper.olean": second}, 3)["revision"], "a")
        self.assertNotEqual(a.environment, c.environment)

    def test_collection_and_pressure_preserve_pinned_revisions(self):
        digest = self.put(b"proof")
        pinned = self.publish({"Proof.lean": digest})["revision"]
        old = self.publish({}, 2)["revision"]
        self.publish({}, 3, pinned={pinned})
        self.assertNotIn(old, self.store.revisions)
        for revision in self.store.revisions.values():
            revision.touched = 0
        self.store.blobs[digest] = (5, 0)
        self.store.collect({pinned})
        self.assertTrue(self.store.blob(digest).exists())
        self.store.collect()
        self.assertFalse(self.store.blob(digest).exists())
        self.assertEqual(self.store.used, 0)

    def test_workspace_changes_never_write_through_to_base_or_peer(self):
        with tempfile.TemporaryDirectory(prefix="beam-pool-view-test-") as temporary:
            base = Path(temporary) / "base"
            (base / "Nested").mkdir(parents=True)
            (base / "Nested/Proof.lean").write_text("original")
            (base / "Nested/Helper.olean").write_bytes(b"artifact")
            a = Workspace(Path(temporary) / "a", base, self.store)
            b = Workspace(Path(temporary) / "b", base, self.store)
            a.source("Nested/Proof.lean", "original")
            b.source("Nested/Proof.lean", "original")
            source, artifact = self.put(b"edited"), self.put(b"changed artifact")
            a.apply({"Nested/Proof.lean": source, "Nested/Helper.olean": artifact,
                     "New.lean": source})
            self.assertEqual(a.source("Nested/Proof.lean", "edited").resolve(), a.root / "Nested/Proof.lean")
            self.assertEqual((a.root / "Nested/Helper.olean").read_bytes(), b"changed artifact")
            self.assertEqual((base / "Nested/Proof.lean").read_text(), "original")
            self.assertEqual((b.root / "Nested/Proof.lean").read_text(), "original")
            self.assertEqual((base / "Nested/Helper.olean").read_bytes(), b"artifact")
            a.apply({"Nested/Proof.lean": None})
            self.assertFalse((a.root / "Nested/Proof.lean").exists())
            self.assertFalse((a.root / "New.lean").exists())
            a.apply({})
            self.assertEqual(a.source("Nested/Proof.lean", "original").read_text(), "original")

    def test_shared_workspace_gives_each_client_its_own_files(self):
        with tempfile.TemporaryDirectory(prefix="beam-pool-shared-test-") as temporary:
            base = Path(temporary) / "base"
            (base / "Nested").mkdir(parents=True)
            (base / "Nested/Proof.lean").write_text("original")
            shared = Workspace(Path(temporary) / "shared", base, self.store)
            a, b = SharedView(shared, "Aa"), SharedView(shared, "Ab")
            self.assertEqual(a.mcp_path("Nested/Proof.lean"), "Nested/Proof_Aa.lean")
            self.assertEqual(a.client_path("Nested/Proof_Aa.lean"), "Nested/Proof.lean")
            self.assertEqual(a.client_path("Other.lean"), "Other.lean")
            self.assertEqual(a.root, b.root)
            # Unchanged files are placed from the base on first use, under the client's own name.
            self.assertEqual(b.source("Nested/Proof.lean", "original"), shared.root / "Nested/Proof_Ab.lean")
            edited = self.put(b"edited")
            a.apply({"Nested/Proof.lean": edited, "New.lean": edited})
            self.assertEqual(a.source("Nested/Proof.lean", "edited").read_text(), "edited")
            self.assertEqual((shared.root / "New_Aa.lean").read_text(), "edited")
            self.assertEqual((base / "Nested/Proof.lean").read_text(), "original")
            self.assertEqual(b.source("Nested/Proof.lean", "original").read_text(), "original")
            with self.assertRaises(Failure):
                b.source("Nested/Proof.lean", "edited")
            # Back to the base version, then a deleted file, then retirement removes only this client's files.
            a.apply({"New.lean": edited})
            self.assertEqual(a.source("Nested/Proof.lean", "original").read_text(), "original")
            a.apply({"Nested/Proof.lean": None})
            self.assertFalse((shared.root / "Nested/Proof_Aa.lean").exists())
            self.assertFalse((shared.root / "New_Aa.lean").exists())
            with self.assertRaises(Failure):
                a.apply({"lakefile.toml": edited})
            a.close()
            self.assertFalse(any(path.name.endswith("_Aa.lean") for path in shared.root.rglob("*.lean")))
            self.assertTrue((shared.root / "Nested/Proof_Ab.lean").exists())


if __name__ == "__main__":
    unittest.main()
