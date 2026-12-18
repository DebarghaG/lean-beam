#!/usr/bin/env python3
"""Real CLI/MCP regressions for internal pool routing; no additional Python dependencies."""

import asyncio
import contextlib
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import ClassVar
from unittest.mock import patch

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from scripts.beam_pool.attach import CONFIG_SCHEMA, attach
from scripts.beam_pool.mcp import Mcp
from scripts.beam_pool.pool import Pool
from scripts.beam_pool.protocol import Failure, Snapshot
from scripts.beam_pool.transport import RpcServer
from scripts.beam_pool.worker import Worker, file_io
from tests.installation_fixture import stage

TOKEN = "integration-test-pool-capability"
TOOLCHAIN = os.environ.get("BEAM_TEST_TOOLCHAIN", (REPO / "lean-toolchain").read_text().strip())
_INSTALLATION: Path | None = None


def installation() -> Path:
    """Use the compatibility job's installation or stage the pinned compiler locally."""
    global _INSTALLATION
    if "BEAM_TEST_INSTALLATION" in os.environ:
        return Path(os.environ["BEAM_TEST_INSTALLATION"]).resolve(strict=True)
    if _INSTALLATION is None:
        directory = tempfile.TemporaryDirectory(prefix="beam-pool-installation-")
        unittest.addModuleCleanup(directory.cleanup)
        current = Path(directory.name) / "current"
        stage(current)
        _INSTALLATION = current
    return _INSTALLATION


class AttachmentTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="beam-pool-attach-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "lean-toolchain").write_text(TOOLCHAIN + "\n")
        (self.root / "Main.lean").write_text("example : True := by trivial\n")
        self.files = Snapshot.create(self.root).files
        self.snapshots = ["prepared"]
        self.config = self.root / ".beam/client.json"

    async def rpc(self, endpoint, token, op, args):
        if op == "info":
            return {"workers": [{"snapshot": s, "ready": True} for s in self.snapshots]}
        items = sorted(self.files.items())
        offset = args["offset"]
        return {"snapshot": args["snapshot"], "runtime": "exact-runtime",
                "files": dict(items[offset:offset+1]),
                "next": offset+1 if offset+1 < len(items) else None}

    async def test_attachment_excludes_task_worktrees_and_their_build_caches(self):
        for directory in (".worktrees", ".codex-worktrees", ".claude/worktrees"):
            task = self.root / directory / "other"
            task.mkdir(parents=True)
            (task / "lean-toolchain").write_text("another-toolchain\n")
            (task / "Main.lean").write_text("def unrelated := 23\n")
        cache = self.root / ".worktrees/_lake-artifact-cache"
        cache.mkdir()
        (cache / "Dependency.olean").write_bytes(b"artifact")
        self.assertEqual(Snapshot.create(self.root).files, self.files)

    async def test_paginated_attachment_keeps_credentials_out_of_config(self):
        with patch("scripts.beam_pool.attach.rpc", side_effect=self.rpc):
            await attach(self.root, ("localhost", 9000), TOKEN, self.config)
        self.assertNotIn(TOKEN, self.config.read_text())
        self.assertEqual(self.config.stat().st_mode & 0o777, 0o600)
        binding = json.loads(self.config.read_text())["bindings"][0]
        manifest = self.config.parent / binding["inputs"]
        self.assertEqual({i["path"] for i in json.loads(manifest.read_text())}, self.files.keys())
        self.assertEqual(manifest.stat().st_mode & 0o777, 0o600)

    async def test_multiple_workspace_bindings_share_their_input_manifest(self):
        with tempfile.TemporaryDirectory(prefix="beam-pool-attach-peer-") as other:
            shutil.copytree(self.root, other, dirs_exist_ok=True)
            with patch("scripts.beam_pool.attach.rpc", side_effect=self.rpc):
                await attach(self.root, ("localhost", 9000), TOKEN, self.config)
                await attach(Path(other), ("localhost", 9000), TOKEN, self.config)
        bindings = json.loads(self.config.read_text())["bindings"]
        self.assertEqual(len(bindings), 2)
        self.assertEqual(bindings[0]["inputs"], bindings[1]["inputs"])
        self.assertLess(self.config.stat().st_size, 2048)

    async def test_concurrent_attachments_preserve_both_bindings(self):
        self.config.parent.mkdir()
        self.config.write_text(json.dumps({"schema": CONFIG_SCHEMA, "bindings": []}))
        readers = threading.Barrier(2)
        read_text = Path.read_text

        def read_together(path, *args, **kwargs):
            text = read_text(path, *args, **kwargs)
            if path == self.config:
                # Force overlapping reads if writers are unlocked. A serialized writer
                # proceeds when the barrier expires, then lets the other read its update.
                try:
                    readers.wait(timeout=1)
                except threading.BrokenBarrierError:
                    pass
            return text

        with tempfile.TemporaryDirectory(prefix="beam-pool-attach-peer-") as other:
            shutil.copytree(self.root, other, dirs_exist_ok=True)
            with patch("scripts.beam_pool.attach.rpc", side_effect=self.rpc), \
                    patch.object(Path, "read_text", read_together):
                async with asyncio.timeout(10):
                    await asyncio.gather(*(asyncio.to_thread(asyncio.run,
                        attach(root, ("localhost", 9000), TOKEN, self.config))
                        for root in (self.root, Path(other))))
            bindings = json.loads(self.config.read_text())["bindings"]
            self.assertEqual({b["root"] for b in bindings}, {str(self.root), other})
            for binding in bindings:
                self.assertTrue((self.config.parent / binding["inputs"]).is_file())

    async def test_source_mismatch_preserves_existing_configuration(self):
        with patch("scripts.beam_pool.attach.rpc", side_effect=self.rpc):
            await attach(self.root, ("localhost", 9000), TOKEN, self.config)
            original = self.config.read_bytes()
            (self.root / "Main.lean").write_text("example : True := True.intro\n")
            with self.assertRaises(Failure) as error:
                await attach(self.root, ("localhost", 9000), TOKEN, self.config)
        self.assertEqual(error.exception.code, "contentModified")
        self.assertEqual(self.config.read_bytes(), original)

    async def test_multiple_runtimes_require_explicit_operator_selection(self):
        self.snapshots.append("another-runtime")
        with patch("scripts.beam_pool.attach.rpc", side_effect=self.rpc):
            with self.assertRaises(Failure):
                await attach(self.root, ("localhost", 9000), TOKEN, self.config)
            reply = await attach(self.root, ("localhost", 9000), TOKEN, self.config, "prepared")
        self.assertEqual(reply["snapshot"], "prepared")


class PoolFixture(unittest.IsolatedAsyncioTestCase):
    worker_options: ClassVar[dict[str, int | bool]] = {}
    pool_options: ClassVar[dict[str, int]] = {}
    extra_library = ""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="beam-pool-integration-")
        self.addCleanup(self.temp.cleanup)
        self.addAsyncCleanup(self.close_resources)
        self.cli_owner = self.native = self.gateway = self.pool = None
        self.workers, self.servers = [], []
        self.state = Path(self.temp.name)
        self.root = self.state / "project"
        self.root.mkdir()
        (self.root / "lean-toolchain").write_text(TOOLCHAIN + "\n")
        (self.root / "lakefile.toml").write_text(
            'name = "pool_integration"\n' + self.extra_library +
            '[[lean_lib]]\nname = "Proof"\n'
            '[[lean_lib]]\nname = "Helper"\n')
        (self.root / "Helper.lean").write_text('import Lean\ndef helper : Nat := 1\n')
        # Prepare Lake metadata before hashing an immutable snapshot.
        process = await asyncio.create_subprocess_exec("lake", "update", cwd=self.root,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        self.assertEqual(await process.wait(), 0)
        process = await asyncio.create_subprocess_exec("lake", "build", "Helper", cwd=self.root,
            stdout=asyncio.subprocess.DEVNULL)
        self.assertEqual(await process.wait(), 0)
        self.code = ('import Helper\nelab "pool_sleep" : tactic => do let _ ← IO.sleep 10000; pure ()\n'
                     'example : True ∧ True := by\n  constructor <;> trivial\n')
        (self.root / "Proof.lean").write_text(self.code)
        (self.root / "Other.lean").write_text(self.code)
        worker_root = self.state / "prepared-worker-project"
        shutil.copytree(self.root, worker_root)
        endpoints = []
        for _ in range(2):
            worker = Worker(worker_root, installation(), **self.worker_options)
            self.workers.append(worker)
            await worker.start()
            server = RpcServer(worker.dispatch, TOKEN)
            self.servers.append(server)
            endpoints.append(await server.start("127.0.0.1", 0))
        self.pool = Pool(endpoints, TOKEN, timeout=30, **self.pool_options)
        await self.pool.start()
        self.gateway = RpcServer(self.pool.dispatch, TOKEN)
        self.endpoint = await self.gateway.start("127.0.0.1", 0)
        self.config = self.state / "pool.json"
        await attach(self.root, self.endpoint, TOKEN, self.config)
        self.native = Mcp(["env", f"BEAM_LEAN_POOL_CONFIG={self.config}", f"BEAM_POOL_TOKEN={TOKEN}",
            str(installation() / "bin/lean-beam-mcp")], str(self.root), 2)
        await self.native.start()
        synced = await self.call("lean_sync", diagnostics="all")
        self.assertEqual(synced["readiness"]["blocking_error_count"], 0, synced)
        self.version = synced["version"]

    async def close_resources(self):
        if self.cli_owner:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.cli("stop"), 10)
            try:
                await asyncio.wait_for(self.cli_owner.wait(), 10)
            except TimeoutError:
                self.cli_owner.terminate()
                await self.cli_owner.wait()
        if self.native:
            await self.native.close()
        if self.gateway:
            await self.gateway.close()
        if self.pool:
            await self.pool.close()
        for server in self.servers:
            await server.close()
        for worker in self.workers:
            await worker.close()

    async def call(self, name, **args):
        return await self.native.call(name, {"workspace": {"root": str(self.root)},
                                            "path": "Proof.lean", **args})

    async def root_handle(self):
        return (await self.call("lean_run_at_handle", version=self.version, line=3, character=2,
                                text="constructor"))["next_handle"]

    async def second_client(self):
        root = self.state / "second-client"
        shutil.copytree(self.state / "prepared-worker-project", root)
        await attach(root, self.endpoint, TOKEN, self.config)
        native = Mcp(list(self.native.command), str(root), 2)
        self.addAsyncCleanup(native.close)
        await native.start()
        async def call(name, **args):
            return await native.call(name, {"workspace": {"root": str(root)}, "path": "Proof.lean", **args})
        version = (await call("lean_sync"))["version"]
        return call, version


class WorkerSetupTest(unittest.IsolatedAsyncioTestCase):
    async def test_incompatible_runtime_does_not_advertise_readiness(self):
        # The staged installation only contains the default project compiler.
        with tempfile.TemporaryDirectory() as temp:
            project = Path(temp)
            (project / "lean-toolchain").write_text(str(project / "unavailable-sdk") + "\n")
            (project / "lakefile.toml").write_text('name = "mismatch"\n')
            worker = Worker(project, installation())
            self.addAsyncCleanup(worker.close)
            with self.assertRaises(Failure) as error:
                await worker.start()
            self.assertEqual(error.exception.code, "setupFailed")
            self.assertFalse(worker.prepared)
            self.assertIsNone(worker.mcp)


class SharedIntegrationTest(PoolFixture):
    worker_options: ClassVar[dict[str, int | bool]] = {"shared_workspace": True, "slots": 2}
    pool_options: ClassVar[dict[str, int]] = {"affinity_contexts": 4}
    extra_library = ('[[lean_lib]]\nname = "Extra"\nsrcDir = "src"\n'
                     'leanOptions = { autoImplicit = false }\n'
                     'moreServerOptions = { pp.universes = true }\n')

    async def test_new_module_uses_its_library_options_and_source_root(self):
        path = "src/Extra/Probe.lean"
        (self.root / path).parent.mkdir(parents=True)
        (self.root / path).write_text("import Lean\nexample : True := by trivial\n")
        version = (await self.call("lean_sync", path=path))["version"]
        probe = ('run_cmd Lean.logInfo m!"{← Lean.getMainModule} '
                 '{(← Lean.getOptions).getBool `autoImplicit true} {Lean.pp.universes.get (← Lean.getOptions)}"')
        request = {"path": path, "line": 1, "character": 0, "text": probe}
        result = await self.call("lean_run_at", version=version, **request)
        self.assertTrue(result["success"])
        self.assertTrue(result["messages"][0]["text"].startswith("Extra.Probe false "))
        # Lean 4.34.1 and later releases differ in how they apply moreServerOptions.
        # Compare with the same compiler opening the source outside the pool.
        local = Mcp([str(installation() / "bin/lean-beam-mcp")], str(self.root), 2)
        self.addAsyncCleanup(local.close)
        await local.start()
        workspace = {"root": str(self.root)}
        synced = await local.call("lean_sync", {"workspace": workspace, "path": path})
        expected = await local.call("lean_run_at", dict(workspace=workspace, version=synced["version"], **request))
        self.assertTrue(expected["success"])
        self.assertEqual(result["messages"], expected["messages"])

    async def test_shared_worker_rejects_edits_to_imported_modules(self):
        (self.root / "Helper.lean").write_text("import Lean\ndef helper : Nat := 2\n")
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_at", version=self.version, line=2, character=0, text="#eval helper")
        self.assertEqual(error.exception.code, "invalidParams")
        self.assertIn("Helper.lean", str(error.exception))

    async def test_concurrent_clients_keep_module_identity_and_separate_sources(self):
        other, version = await self.second_client()
        # Require both clients to share a single Lean session.
        list(self.pool.peers.values())[1].busy = 2
        (self.root / "Proof.lean").write_text(self.code.replace("True ∧ True", "True ∧ (2 = 2)"))
        edited = (await self.call("lean_sync"))["version"]

        async def probe(call, version, goal):
            module = await call("lean_run_at", version=version, line=2, character=0,
                                text='run_cmd Lean.logInfo m!"{← Lean.getMainModule}"')
            self.assertTrue(module["success"])
            self.assertEqual(module["messages"][0]["text"], "Proof")
            branch = await call("lean_run_at_handle", version=version, line=3,
                                character=2, text="constructor")
            self.assertEqual(branch["proof_state"]["goals"][1]["target"], goal)
            await call("lean_release", handle=branch["next_handle"])

        await asyncio.gather(probe(self.call, edited, "2 = 2"), probe(other, version, "True"))
        worker = next(w for w in self.workers if w.contexts)
        self.assertEqual(len(worker.contexts), 2)
        stats = await worker.mcp.call("beam_stats", {})
        self.assertEqual([w["session"]["open_doc_count"] for w in stats["workspaces"].values()], [2])

    async def test_reusing_a_shared_source_directory_preserves_the_other_clients_handle(self):
        other, version = await self.second_client()
        list(self.pool.peers.values())[1].busy = 2
        stale = await self.root_handle()
        worker = next(w for w in self.workers if w.contexts)
        first, = worker.contexts.values()
        result = await other("lean_run_at_handle", version=version, line=3,
                             character=2, text="constructor", profile=True)
        retained = result["next_handle"]
        self.assertEqual(len(worker.contexts), 2)
        await worker.drop_context(first)
        replacement = await self.root_handle()
        self.assertEqual(worker.contexts[(first.group, first.environment)].view.tag, first.view.tag)
        with self.assertRaises(Failure) as failure:
            await self.call("lean_run_with", handle=stale, text="skip")
        self.assertEqual(failure.exception.code, "contentModified")
        solved = await other("lean_run_with", handle=retained, text="all_goals trivial", profile=True)
        self.assertTrue(solved["success"])
        self.assertIn("profile", solved)
        self.assertFalse(solved["proof_state"]["goals"])
        await other("lean_release", handle=solved["next_handle"])
        await other("lean_release", handle=retained)
        await self.call("lean_release", handle=replacement)
        self.assertFalse(worker.handles)
        self.assertEqual(worker.restarts, 0)

    async def test_shutdown_waits_for_active_sync_without_restarting_the_worker(self):
        worker = self.workers[0]
        started, finish = asyncio.Event(), asyncio.Event()

        async def delayed_failure(*_args):
            started.set()
            await finish.wait()
            raise Failure("workerLost", "MCP closed during sync")

        args = {"snapshot": worker.snapshot.identity, "generation": worker.generation, "path": "Proof.lean"}
        with patch.object(worker.mcp, "call", delayed_failure):
            request = asyncio.create_task(worker.dispatch("warm", args, None))
            await asyncio.wait_for(started.wait(), 5)
            shutdown = asyncio.create_task(worker.close())
            try:
                await asyncio.wait_for(worker.mcp.proc.wait(), 10)
                done, _ = await asyncio.wait({shutdown}, timeout=.1)
                self.assertFalse(done, "worker removed the workspace while sync still owned it")
            finally:
                finish.set()
                result, closed = await asyncio.gather(request, shutdown, return_exceptions=True)
            self.assertIsNone(closed)
            self.assertIsInstance(result, Failure)
            self.assertEqual(result.code, "workerLost")
            self.assertIsNone(worker.reset_task)
            self.assertFalse(Path(worker.workspaces.name).exists())

    async def test_cancelled_first_sync_closes_the_opened_document_on_eviction(self):
        worker = self.workers[0]
        opened = asyncio.Event()
        call = worker.mcp.call

        async def withhold_version(name, args, *rest):
            result = await call(name, args, *rest)
            if name == "lean_sync":
                opened.set()
                await asyncio.Future()
            return result

        async def quiet(_event):
            pass

        args = {"snapshot": worker.snapshot.identity, "generation": worker.generation, "group": "cancel"}
        revision = await worker.dispatch("publish", dict(args, sequence=1, files={}), quiet)
        with patch.object(worker.mcp, "call", withhold_version):
            task = asyncio.create_task(worker.dispatch("runAt", dict(
                args, revision=revision["revision"], path="Proof.lean", source=self.code,
                line=3, character=2, text="constructor", store=False), quiet))
            try:
                await asyncio.wait_for(opened.wait(), 15)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        for context in list(worker.contexts.values()):
            await worker.drop_context(context)
        self.assertFalse(worker.contexts)
        stats = await worker.mcp.call("beam_stats", {})
        self.assertFalse(any(w["session"].get("open_doc_count") for w in stats["workspaces"].values()))
        self.assertEqual(worker.restarts, 0)


class IntegrationTest(PoolFixture):
    @unittest.skipUnless(Path("/proc/self/fd").is_dir(), "requires Linux descriptor accounting")
    async def test_workspace_cleanup_releases_backend_pipes(self):
        # Measure the long-lived worker's own MCP process through its actual eviction path.
        worker = self.workers[0]
        args = {"snapshot": worker.snapshot.identity, "generation": worker.generation, "path": "Proof.lean"}

        async def cycle():
            await worker.dispatch("warm", args, None)
            context, = worker.contexts.values()
            await worker.drop_context(context)
            self.assertFalse(worker.contexts)
            self.assertEqual(worker.restarts, 0)

        await cycle()
        descriptors = Path(f"/proc/{worker.mcp.proc.pid}/fd")
        baseline = len(list(descriptors.iterdir()))
        counts = []
        for _ in range(8):
            await cycle()
            # The response reader finishes independently of the workspace-control response.
            deadline = time.monotonic() + 3
            while len(list(descriptors.iterdir())) > baseline and time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            counts.append(len(list(descriptors.iterdir())))
        self.assertLessEqual(max(counts), baseline, counts)

    async def test_new_task_worktrees_do_not_invalidate_the_attachment(self):
        for directory in (".worktrees", ".codex-worktrees", ".claude/worktrees"):
            task = self.root / directory / "other"
            task.mkdir(parents=True)
            (task / "lean-toolchain").write_text("another-toolchain\n")
            (task / "Other.lean").write_text("def unrelated := 23\n")
            result = await self.call("lean_run_at", version=self.version, line=3,
                                     character=2, text="constructor <;> trivial")
            self.assertTrue(result["success"], result)
        for worker in self.workers:
            for revision in worker.projects.revisions.values():
                self.assertEqual(revision.files, {})

    async def test_unused_workspace_manifests_are_not_loaded(self):
        config = json.loads(self.config.read_text())
        config["bindings"].append(config["bindings"][0] | {
            "root": str(self.state / "unused-workspace"), "binding": "unused",
            "inputs": "missing.inputs.json"})
        self.config.write_text(json.dumps(config))
        result = await self.call("lean_run_at", version=self.version, line=3, character=2,
                                 text="constructor <;> trivial")
        self.assertTrue(result["success"])
        self.assertFalse(result["proof_state"]["goals"])
        self.assertEqual(self.pool.completed, 1)

    async def test_mcp_routes_independent_calls_and_preserves_results(self):
        replies = await asyncio.gather(*(self.call("lean_run_at", version=self.version, line=3,
            character=2, text="((run_tac do let _ ← IO.sleep 50; pure ()); constructor <;> trivial)")
            for _ in range(8)))
        self.assertTrue(all(r["success"] and not r["proof_state"]["goals"] for r in replies))
        self.assertTrue(all(w.completed > 1 for w in self.workers))
        self.assertEqual(set(replies[0]), {"success", "messages", "traces", "proof_state", "workspace"})
        self.assertFalse(any(w.handles for w in self.workers))
        failed = await self.call("lean_run_at", version=self.version, line=3, character=2,
                                 text="exact pool_missing_witness")
        self.assertFalse(failed["success"])

    async def test_out_of_range_position_is_rejected_before_dispatch(self):
        def worker_calls():
            return [(w.completed, w.failures) for w in self.workers]
        before = worker_calls()
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_at", version=self.version, line=99, character=0,
                            text="trivial")
        self.assertEqual(error.exception.code, "invalidParams")
        self.assertEqual(worker_calls(), before)

    async def test_command_continuations_preserve_isolation(self):
        reply = await self.call("lean_run_at_handle", version=self.version, line=2, character=0,
                                text="def poolOnly : Nat := 7")
        self.assertTrue(reply["success"])
        root = reply["next_handle"]
        child = await self.call("lean_run_with", handle=root, text="#check poolOnly")
        self.assertTrue(child["success"])
        fresh = await self.call("lean_run_at", version=self.version, line=2, character=0,
                                text="#check poolOnly")
        self.assertFalse(fresh["success"])
        await self.call("lean_release", handle=root)
        await self.call("lean_release", handle=child["next_handle"])

    async def test_profile_survives_pool_and_requires_profiled_continuations(self):
        initial = await self.call("lean_run_at_handle", version=self.version, line=3,
                                  character=2, text="constructor", profile=True)
        handle = initial["next_handle"]
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_with", handle=handle, text="trivial")
        self.assertEqual(error.exception.code, "invalidParams")
        branch = await self.call("lean_run_with", handle=handle, text="trivial", profile=True)
        solved = await self.call("lean_run_with_linear", handle=branch["next_handle"],
                                 text="trivial", profile=True)
        for result in (initial, branch, solved):
            self.assertTrue(result["success"])
            profile = result["profile"]
            self.assertEqual(set(profile), {"elapsed_ms", "initial_threshold_ms", "summary",
                                            "spans", "truncated"})
            self.assertIn("top_spans", profile["summary"])
            self.assertGreaterEqual(profile["elapsed_ms"], 0)
        self.assertFalse(solved["proof_state"]["goals"])
        await self.call("lean_release", handle=handle)
        await self.call("lean_release", handle=solved["next_handle"])

    async def test_mcp_handles_linear_release_and_wrong_file(self):
        root = await self.root_handle()
        child = (await self.call("lean_run_with", handle=root, text="trivial"))["next_handle"]
        self.assertEqual(len(self.pool.handles), 2)
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_with", path="Other.lean", handle=root, text="trivial")
        self.assertEqual(error.exception.code, "invalidParams")
        solved = await self.call("lean_run_with_linear", handle=child, text="all_goals trivial")
        self.assertTrue(solved["success"])
        with self.assertRaises(Failure):
            await self.call("lean_run_with", handle=child, text="trivial")
        await self.call("lean_release", handle=root)
        if solved["next_handle"]:
            await self.call("lean_release", handle=solved["next_handle"])
        self.assertEqual(len(self.pool.handles), 0)
        self.assertFalse(any(w.handles for w in self.workers))

    async def test_close_reopen_invalidates_handle_even_at_same_version(self):
        await self.check_reopened_handle("lean_close")

    async def test_close_save_reopen_invalidates_handle_even_at_same_version(self):
        await self.check_reopened_handle("lean_close_save")

    async def check_reopened_handle(self, close):
        handle = await self.root_handle()
        await self.call(close)
        self.assertEqual((await self.call("lean_sync"))["version"], self.version)
        # Acquiring another handle for the same source must never revive the first one.
        replacement = await self.root_handle()
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_with", handle=handle, text="trivial")
        self.assertEqual(error.exception.code, "contentModified")
        await self.call("lean_release", handle=replacement)

    async def test_linear_replacement_at_handle_budget(self):
        self.pool.max_handles = 1
        for worker in self.workers:
            worker.max_handles = 1
        root = await self.root_handle()
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_with", handle=root, text="skip")
        self.assertEqual(error.exception.code, "resourceExhausted")
        child = await self.call("lean_run_with_linear", handle=root, text="skip")
        self.assertEqual(len(self.pool.handles), 1)
        self.assertEqual(sum(len(w.handles) for w in self.workers), 1)
        await self.call("lean_release", handle=child["next_handle"])

    async def test_expired_lease_releases_remote_state(self):
        handle = await self.root_handle()
        for retained in self.pool.handles.values():
            retained.touched = time.monotonic() - self.pool.handle_ttl - 1
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_with", handle=handle, text="trivial")
        self.assertEqual(error.exception.code, "contentModified")
        await self.pool.expire_handles()
        self.assertFalse(self.pool.handles)
        self.assertFalse(any(w.handles for w in self.workers))

    async def test_stale_version_fails_before_remote_execution(self):
        count = self.pool.completed
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_at", version=self.version+1, line=3, character=2, text="skip")
        self.assertEqual(error.exception.code, "contentModified")
        self.assertEqual(self.pool.completed, count)

    async def test_edit_sync_probe_preserves_other_clients_on_same_worker(self):
        unused = list(self.pool.peers.values())[1]
        unused.busy = 1
        old = await self.root_handle()
        other, other_version = await self.second_client()
        retained = (await other("lean_run_at_handle", version=other_version, line=3,
                                character=2, text="constructor"))["next_handle"]
        owners = {id(h.peer) for h in self.pool.handles.values()}
        self.assertEqual(len(owners), 1)
        (self.root / "Proof.lean").write_text(self.code.replace("True ∧ True", "True ∧ (2 = 2)"))
        version = (await self.call("lean_sync"))["version"]
        self.assertGreater(version, self.version)
        edited = await self.call("lean_run_at", version=version, line=3, character=2, text="constructor")
        self.assertTrue(edited["success"])
        self.assertEqual(edited["proof_state"]["goals"][1]["target"], "2 = 2")
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_with", handle=old, text="all_goals trivial")
        self.assertEqual(error.exception.code, "contentModified")
        solved = await other("lean_run_with", handle=retained, text="all_goals trivial")
        self.assertTrue(solved["success"])
        self.assertFalse(solved["proof_state"]["goals"])
        await other("lean_release", handle=retained)
        await other("lean_release", handle=solved["next_handle"])
        self.assertTrue(all(w.restarts == 0 for w in self.workers))
        unused.busy = 0

    async def test_cache_pressure_cannot_evict_a_revision_being_applied(self):
        unused = list(self.pool.peers.values())[1]
        unused.busy = 1
        await self.call("lean_run_at", version=self.version, line=3, character=2, text="skip")
        worker = next(w for w in self.workers if w.contexts)
        (self.root / "Proof.lean").write_text(self.code.replace("True ∧ True", "True ∧ (2 = 2)"))
        version = (await self.call("lean_sync"))["version"]
        applying, proceed = asyncio.Event(), asyncio.Event()

        async def pause_apply(function, *args):
            if function.__name__ == "apply":
                applying.set()
                await proceed.wait()
            return await file_io(function, *args)

        with patch("scripts.beam_pool.worker.file_io", side_effect=pause_apply):
            task = asyncio.create_task(self.call("lean_run_at", version=version, line=3,
                                                character=2, text="constructor"))
            try:
                await asyncio.wait_for(applying.wait(), 10)
                with self.assertRaises(Failure) as error:
                    worker.projects.make_room(worker.projects.max_bytes, worker.pinned_revisions())
                self.assertEqual(error.exception.code, "resourceExhausted")
            finally:
                proceed.set()
                result = await task
        self.assertTrue(result["success"])
        self.assertEqual(result["proof_state"]["goals"][1]["target"], "2 = 2")
        self.assertFalse(worker.active_revisions)
        unused.busy = 0

    async def test_workspace_budget_preserves_handles_and_evicts_released_state(self):
        await self.check_workspace_budget()

    async def test_free_placement_retries_the_only_idle_peer_after_release(self):
        self.pool.affinity_contexts = 1
        self.pool.affinity_place = "free"
        self.pool.timeout = 10
        await self.check_workspace_budget()

    async def check_workspace_budget(self):
        unused = list(self.pool.peers.values())[1]
        unused.busy = 1
        for worker in self.workers:
            worker.max_contexts = 1
        retained = await self.root_handle()
        other, version = await self.second_client()
        with self.assertRaises(Failure) as error:
            await other("lean_run_at", version=version, line=3, character=2, text="skip")
        self.assertEqual(error.exception.code, "resourceExhausted")
        resumed = await self.call("lean_run_with", handle=retained, text="all_goals trivial")
        self.assertTrue(resumed["success"])
        await self.call("lean_release", handle=retained)
        await self.call("lean_release", handle=resumed["next_handle"])
        solved = await other("lean_run_at", version=version, line=3, character=2,
                             text="constructor <;> trivial")
        self.assertTrue(solved["success"])
        self.assertFalse(solved["proof_state"]["goals"])
        self.assertTrue(all(len(w.contexts) <= 1 and w.restarts == 0 for w in self.workers))
        unused.busy = 0

    async def test_edit_with_restored_mtime_before_first_probe_is_transferred(self):
        # No broker watch exists between attachment and the first speculative request.
        path = self.root / "Other.lean"
        stamp = path.stat()
        path.write_text(self.code.replace("True ∧ True", "True ∨ True"))
        os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
        self.assertEqual(path.stat().st_size, stamp.st_size)
        version = (await self.call("lean_sync", path=path.name))["version"]
        result = await self.call("lean_run_at", path=path.name, version=version,
                                 line=3, character=2, text="skip")
        self.assertEqual(result["proof_state"]["goals"][0]["target"], "True ∨ True")

    async def test_configuration_with_restored_mtime_cannot_reuse_attachment(self):
        path = self.root / "lakefile.toml"
        stamp = path.stat()
        path.write_text(path.read_text().replace("pool_integration", "fool_integration"))
        os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_at", version=self.version, line=3, character=2, text="skip")
        self.assertEqual(error.exception.code, "contentModified")
        self.assertEqual(self.pool.completed, 0)

    async def test_new_file_and_unchanged_metadata_edits_are_transferred(self):
        await self.call("lean_run_at", version=self.version, line=3, character=2, text="skip")
        new = self.root / "Nested/New.lean"
        new.parent.mkdir()
        new.write_text("example : 3 = 3 := by\n  sorry\n")
        version = (await self.call("lean_sync", path="Nested/New.lean"))["version"]
        result = await self.call("lean_run_at", path="Nested/New.lean", version=version,
                                 line=1, character=2, text="rfl")
        self.assertTrue(result["success"])
        stamp = new.stat()
        new.write_text("example : 4 = 4 := by\n  sorry\n")
        os.utime(new, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
        version = (await self.call("lean_sync", path="Nested/New.lean"))["version"]
        result = await self.call("lean_run_at", path="Nested/New.lean", version=version,
                                 line=1, character=2, text="skip")
        self.assertEqual(result["proof_state"]["goals"][0]["target"], "4 = 4")

    async def test_saved_imports_create_private_dependency_revisions(self):
        first = await self.call("lean_run_at_handle", version=self.version, line=2, character=0,
                                text="def savedHelper : Nat := helper")
        self.assertTrue(first["success"])
        (self.root / "Helper.lean").write_text("import Lean\ndef helper : Nat := 2\n")
        await self.call("lean_sync", path="Helper.lean")
        await self.call("lean_save", path="Helper.lean")
        # An existing continuation retains its imported environment until its own file is refreshed.
        continued = await self.call("lean_run_with", handle=first["next_handle"], text="#eval helper")
        self.assertEqual(continued["messages"][0]["text"], "1")
        await self.call("lean_release", handle=continued["next_handle"])
        await self.call("lean_release", handle=first["next_handle"])
        version = (await self.call("lean_refresh"))["version"]
        fresh = await self.call("lean_run_at", version=version, line=2, character=0, text="#eval helper")
        self.assertTrue(fresh["success"])
        self.assertEqual(fresh["messages"][0]["text"], "2")
        self.assertEqual((self.state / "prepared-worker-project/Helper.lean").read_text(),
                         "import Lean\ndef helper : Nat := 1\n")

    async def test_new_configuration_is_rejected_before_upload(self):
        (self.root / "lakefile.lean").write_text("import Lake\nopen Lake DSL\npackage alternate\n")
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_at", version=self.version, line=3, character=2, text="skip")
        self.assertEqual(error.exception.code, "contentModified")
        self.assertFalse(self.pool.projects.blobs)
        self.assertFalse(self.pool.projects.revisions)

    async def test_configuration_changes_still_require_a_new_environment(self):
        await self.root_handle()
        (self.root / "lakefile.toml").write_text('name = "different"\n')
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_at", version=self.version, line=3, character=2, text="skip")
        self.assertEqual(error.exception.code, "contentModified")

    async def test_close_during_execution_rejects_and_releases_the_result(self):
        task = asyncio.create_task(self.call("lean_run_at_handle", version=self.version,
            line=3, character=2, text="run_tac do let _ ← IO.sleep 1000; pure ()"))
        async with asyncio.timeout(5):
            while not any(w.busy for w in self.workers):
                if task.done():
                    await task
                await asyncio.sleep(.01)
        await self.call("lean_close")
        with self.assertRaises(Failure) as error:
            await task
        self.assertEqual(error.exception.code, "contentModified")
        self.assertFalse(self.pool.handles)
        self.assertFalse(any(w.handles for w in self.workers))

    async def test_workspace_eviction_invalidates_continuation(self):
        handle = await self.root_handle()
        await self.native.call("lean_drop_workspace", {"workspace": {"root": str(self.root)}})
        await self.call("lean_sync")
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_with", handle=handle, text="trivial")
        self.assertEqual(error.exception.code, "contentModified")

    async def test_deleted_client_source_releases_the_remote_result(self):
        task = asyncio.create_task(self.call("lean_run_at_handle", version=self.version,
            line=3, character=2, text="run_tac do let _ ← IO.sleep 1000; pure ()"))
        async with asyncio.timeout(5):
            while not any(w.busy for w in self.workers):
                if task.done():
                    await task
                await asyncio.sleep(.01)
        await self.call("lean_close")
        (self.root / "Proof.lean").unlink()
        with self.assertRaises(Failure) as error:
            await task
        self.assertEqual(error.exception.code, "contentModified")
        self.assertFalse(self.pool.handles)
        self.assertFalse(any(w.handles for w in self.workers))

    async def test_uncooperative_cancellation_retires_only_its_workspace(self):
        handle = await self.root_handle()
        owner = next(iter(self.pool.handles.values())).peer
        other_peer = next(p for p in self.pool.peers.values() if p is not owner)
        other_peer.busy = 1
        other, version = await self.second_client()
        retained = (await other("lean_run_at_handle", version=version, line=3, character=2,
                                text="constructor"))["next_handle"]
        other_peer.busy = 0
        generations = [w.generation for w in self.workers]
        task = asyncio.create_task(self.call("lean_run_with", handle=handle, text="pool_sleep"))
        async with asyncio.timeout(5):
            while not any(w.busy for w in self.workers):
                if task.done():
                    await task
                await asyncio.sleep(.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        async with asyncio.timeout(15):
            while any(w.busy for w in self.workers):
                await asyncio.sleep(.01)
        self.assertEqual([w.generation for w in self.workers], generations)
        solved = await other("lean_run_with", handle=retained, text="all_goals trivial")
        self.assertTrue(solved["success"])
        await other("lean_release", handle=solved["next_handle"])
        await other("lean_release", handle=retained)

    async def test_cooperative_cancellation_and_timeout_preserve_other_clients_handles(self):
        handle = await self.root_handle()
        owner = next(h.peer for h in self.pool.handles.values())
        other = next(p for p in self.pool.peers.values() if p is not owner)
        worker = self.workers[self.pool.endpoints.index(owner.endpoint)]
        generation = worker.generation
        second = Mcp(list(self.native.command), str(self.root), 2)
        self.addAsyncCleanup(second.close)
        await second.start()

        async def call(name, **args):
            return await second.call(name, {
                "workspace": {"root": str(self.root)}, "path": "Proof.lean", **args})

        version = (await call("lean_sync"))["version"]
        other.busy = 1
        retained = (await call("lean_run_at_handle", version=version, line=3, character=2,
                               text="constructor"))["next_handle"]
        self.assertTrue(all(h.peer is owner for h in self.pool.handles.values()))
        other.busy = 0
        text = ("run_tac do\n  for _ in [0:1000] do\n"
                "    Lean.Core.checkInterrupted\n    let _ ← IO.sleep 10\n    pure ()")
        for ending in ("cancel", "timeout"):
            with self.subTest(ending=ending):
                worker.timeout = .3 if ending == "timeout" else 60
                task = asyncio.create_task(self.call("lean_run_with", handle=handle, text=text))
                async with asyncio.timeout(5):
                    while not worker.mcp.pending:
                        if task.done():
                            await task
                            self.fail("cooperative tactic finished before cancellation")
                        await asyncio.sleep(.01)
                if ending == "cancel":
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                else:
                    with self.assertRaises(Failure) as error:
                        await task
                    self.assertEqual(error.exception.code, "deadlineExceeded")
                async with asyncio.timeout(10):
                    while worker.busy or self.pool.jobs:
                        await asyncio.sleep(.01)
                self.assertEqual(worker.generation, generation)
                self.assertIsNone(worker.reset_task)
                self.assertEqual(len(worker.handles), 2)
                self.assertTrue(owner.info["ready"])
                worker.timeout = 60
                child = await call("lean_run_with", handle=retained, text="all_goals trivial")
                self.assertTrue(child["success"])
                await call("lean_release", handle=child["next_handle"])

    async def test_worker_loss_keeps_typed_failure_without_local_reexecution(self):
        root = await self.root_handle()
        for worker in self.workers:
            await worker.recycle(worker.mcp)
        await self.pool.discover()
        with self.assertRaises(Failure) as error:
            await self.call("lean_run_with", handle=root, text="all_goals trivial")
        self.assertEqual(error.exception.code, "contentModified")

    async def test_discovery_recovers_an_idle_mcp_exit_without_retrying_handles(self):
        handle = await self.root_handle()
        owner = next(iter(self.pool.handles.values())).peer
        worker = self.workers[self.pool.endpoints.index(owner.endpoint)]
        old = worker.mcp
        generation = worker.generation
        # End the owned process between requests. No active dispatch can observe its exit.
        old.proc.stdin.close()
        await asyncio.wait_for(old.proc.wait(), 10)
        await self.pool.discover()
        self.assertIsNotNone(worker.reset_task)
        await asyncio.wait_for(asyncio.shield(worker.reset_task), 10)
        await self.pool.discover()
        self.assertNotEqual(worker.generation, generation)
        self.assertTrue(owner.info["ready"])
        self.assertEqual(worker.restarts, 1)
        with self.assertRaises(Failure) as failure:
            await self.call("lean_run_with", handle=handle, text="all_goals trivial")
        self.assertEqual(failure.exception.code, "contentModified")
        for peer in self.pool.peers.values():
            if peer is not owner:
                peer.busy = peer.info["slots"]
        replacement = await self.root_handle()
        self.assertTrue(worker.handles)
        await self.call("lean_release", handle=replacement)

    def cli_env(self):
        return dict(os.environ, BEAM_LEAN_POOL_CONFIG=str(self.config),
                    BEAM_POOL_TOKEN=TOKEN, BEAM_SESSION_ROOT=str(self.state / "sessions"))

    async def cli(self, *args):
        proc = await asyncio.create_subprocess_exec(str(installation() / "bin/lean-beam"),
            "--root", str(self.root), *args, env=self.cli_env(),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await proc.communicate()
        self.assertEqual(proc.returncode, 0, err.decode())
        return json.loads(out)

    async def test_existing_cli_uses_the_same_internal_route(self):
        self.cli_owner = await asyncio.create_subprocess_exec(str(installation() / "bin/lean-beam"),
            "--root", str(self.root), "serve", env=self.cli_env(),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        async with asyncio.timeout(180):
            line = await self.cli_owner.stdout.readline()
        self.assertTrue(line, "CLI session failed to start")
        synced = await self.cli("sync", "Proof.lean")
        version = str(synced["result"]["version"])
        before = self.pool.completed
        reply = await self.cli("run-at-handle", "Proof.lean", version, "3", "2", "--profile", "constructor")
        self.assertTrue(reply["result"]["success"])
        self.assertIn("elapsed_ms", reply["result"]["profile"])
        self.assertGreater(self.pool.completed, before)
        handle = json.dumps(reply["result"]["next_handle"])
        child = await self.cli("run-with-linear", "Proof.lean", handle, "--profile", "all_goals trivial")
        self.assertTrue(child["result"]["success"])
        self.assertIn("summary", child["result"]["profile"])
        if "next_handle" in child["result"]:
            await self.cli("release", "Proof.lean", json.dumps(child["result"]["next_handle"]))


if __name__ == "__main__":
    unittest.main()
