"""Exercise restart, transactions and approval decisions without external calls."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from contextvars import ContextVar
from importlib.util import find_spec
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from threading import Event
from time import monotonic, sleep
from unittest.mock import patch

import httpx

from easy_agent import (
    ApprovalDecision, ConfigurationError, Graph, GraphValidationError, Info, LoggingError,
    Node, PermissionDeniedError, ResultError, RunStore, Tool, UnsupportedFeatureError,
)
from test_execution_fixes import FixTestCase, response


class _LocalNode(Node):
    def __init__(self, process, **options):
        super().__init__(**options)
        self.process = process


def _approval_flow(root, *, revision="1", expires=None, fail_release=False):
    def record(name, result):
        with (root / "executed.txt").open("a", encoding="utf8") as stream:
            stream.write(name + "\n")
        return result

    def release(info):
        reply = record("release", Info(info.get("input")["title"]))
        if fail_release:
            raise RuntimeError("temporary failure")
        return reply

    prepare = Graph(name="prepare", log_dir=root / "logs")
    prepare.extract = _LocalNode(lambda info: record("extract", Info(info.data)))
    prepare.check = _LocalNode(lambda info: record("check", Info(dict(info.data))))
    prepare.extract.send_to(prepare.check)
    gate = Node(approval_permission="review", approval_expires_in=expires)
    auto = _LocalNode(lambda info: record("auto", Info("automatic")))
    finish = _LocalNode(release)
    reject = _LocalNode(lambda info: record("reject", Info(info.get("decision"))))
    output = _LocalNode(lambda info: info)
    workflow = Graph(name="workflow", revision=revision, log_dir=root / "logs")
    workflow.involve(
        nodes=[prepare, auto, gate, finish, reject, output],
        relations=[(auto, output), (finish, output), (reject, output)],
        start=[prepare], end=[output],
        routes={
            prepare: {"field": "risk", "cases": {"high": gate, "low": auto}},
            gate: {"field": "decision", "cases": {"approved": finish, "rejected": reject, "expired": reject}},
        },
    )
    return workflow


def _blocked_flow(root):
    def block(info):
        (root / "worker-entered").touch()
        Event().wait(30)
        return info

    graph = Graph(name="worker", revision="1", log_dir=root / "logs")
    graph.block = _LocalNode(block)
    return graph


def _parallel_crash_flow(root):
    async def block(info):
        await asyncio.Event().wait()
        return info

    graph = Graph(name="parallel_crash", revision="1", execution="async", max_concurrency=3, log_dir=root / "logs")
    graph.fast = _LocalNode(lambda info: Info("completed"))
    graph.second = _LocalNode(block)
    graph.third = _LocalNode(block)
    graph.start = [graph.fast, graph.second, graph.third]
    graph.end = graph.start
    return graph


def _child(directory, run_id, point):
    root = Path(directory)
    store = RunStore(root / "runs.db")
    if point == "in_flight":
        flow = _blocked_flow(root)
    elif point == "parallel":
        flow = _parallel_crash_flow(root)
    else:
        flow = _approval_flow(root)
    if point == "between_nodes":
        with closing(sqlite3.connect(store.path)) as connection, connection:
            connection.execute("""
                CREATE TRIGGER stop_next_claim BEFORE UPDATE ON easy_agent_runs
                WHEN json_extract(NEW.snapshot, '$.claimed') IS NOT NULL
                  AND json_extract(NEW.snapshot, '$.budgets.steps') = 2
                BEGIN SELECT RAISE(ABORT, 'test next claim failed'); END
            """)
    if point in {"between_nodes", "batched_claim"}:
        save = store._save

        def pause_at_boundary(write):
            try:
                save(write)
            except LoggingError:
                if point == "between_nodes":
                    (root / "worker-entered").touch()
                    Event().wait(30)
                raise
            if point == "batched_claim" and write.before:
                snapshot = json.loads(write.snapshot)
                if snapshot["budgets"]["steps"] == 2 and snapshot["claimed"]:
                    (root / "worker-entered").touch()
                    Event().wait(30)

        store._save = pause_at_boundary
    elif point == "parallel":
        save = store._save

        def pause_after_parallel_commit(write):
            save(write)
            snapshot = json.loads(write.snapshot)
            if snapshot["candidates"] and snapshot.get("claimed_tail"):
                (root / "worker-entered").touch()
                Event().wait(30)

        store._save = pause_after_parallel_commit
    flow.resume_run(run_id, store=store)
    if point == "approval":
        (root / "worker-entered").touch()
        Event().wait(30)


class DurableRunTests(FixTestCase):
    def setUp(self):
        super().setUp()
        self.store = RunStore(self.directory / "runs.db")
        self.input = Info({"title": "draft", "risk": "high"})

    def decision(self, run, outcome="approved", **change):
        fields = dict(approval_id=run.approval.approval_id, digest=run.approval.digest,
                      decision=outcome, reviewer="alice", permissions={"review"})
        return ApprovalDecision(**{**fields, **change})

    def executions(self):
        return (self.directory / "executed.txt").read_text(encoding="utf8").splitlines()

    def stop_child_at(self, run_id, point):
        script = "import sys; sys.path.insert(0, 'tests'); from test_durable_runs import _child; _child(*sys.argv[1:])"
        process = subprocess.Popen(
            [sys.executable, "-B", "-X", "utf8", "-c", script, str(self.directory), run_id, point],
            cwd=Path(__file__).resolve().parents[1], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, encoding="utf8",
        )
        marker = self.directory / "worker-entered"
        try:
            deadline = monotonic() + 10
            while not marker.exists():
                if process.poll() is not None:
                    _, error = process.communicate()
                    self.fail(f"worker exited before the checkpoint: {error}")
                if monotonic() >= deadline:
                    self.fail("worker did not reach the requested checkpoint")
                sleep(0.01)
        finally:
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=5)
        self.assertNotEqual(process.returncode, 0)

    def test_process_exit_at_approval_preserves_lineage_budget_and_idempotence(self):
        flow = _approval_flow(self.directory)
        with self.assertRaises(UnsupportedFeatureError):
            flow.run([self.input])
        run_id = flow.start_run([self.input], store=self.store, max_steps=5)
        self.assertEqual(self.store.get_run(run_id).status, "READY")
        self.stop_child_at(run_id, "approval")
        store = RunStore(self.store.path)
        waiting = store.get_run(run_id)
        self.assertEqual(waiting.status, "WAITING_APPROVAL")
        self.assertEqual(waiting.approval.node_path, "node_3")
        self.assertEqual(waiting.budgets["steps"], 2)
        self.assertEqual(self.executions(), ["extract", "check"])
        signal = self.decision(waiting)
        rebuilt = _approval_flow(self.directory)
        result = rebuilt.resume_run(run_id, store=store, decision=signal)
        duplicate = rebuilt.resume_run(run_id, store=store, decision=signal)
        self.assertEqual((result.run_id, result.status, result.outputs[0].text), (run_id, "SUCCEEDED", "draft"))
        self.assertEqual(result.outputs[0].id, duplicate.outputs[0].id)
        self.assertEqual(result.budgets, {"steps": 5, "model_requests": 0, "tool_calls": 0})
        self.assertEqual(self.executions(), ["extract", "check", "release"])
        self.assertEqual(store.get_info(run_id, waiting.approval.info.id).to_dict(), waiting.approval.info.to_dict())
        for event_type in ("ApprovalResolved", "GraphRunStarted", "InfoPublished"):
            self.assertEqual(len(store.logs(run_id=run_id, event_type=event_type)), 1)
        routes = [event["data"]["target"] for event in store.logs(run_id=run_id, event_type="RouteSelected")]
        self.assertEqual(routes, ["node_3", "node_4"])

    def test_process_exit_between_nodes_resumes_from_committed_output(self):
        flow = _approval_flow(self.directory)
        run_id = flow.start_run([Info({"title": "draft", "risk": "low"})], store=self.store)
        self.stop_child_at(run_id, "between_nodes")
        self.assertEqual(self.executions(), ["extract"])
        self.assertEqual(self.store.get_run(run_id).budgets["steps"], 1)
        with closing(sqlite3.connect(self.store.path)) as connection, connection:
            connection.execute("DROP TRIGGER stop_next_claim")
        result = _approval_flow(self.directory).resume_run(run_id, store=RunStore(self.store.path))
        self.assertEqual((result.status, result.outputs[0].text), ("SUCCEEDED", "automatic"))
        self.assertEqual(self.executions(), ["extract", "check", "auto"])

    def test_process_exit_after_batch_preserves_the_boundary_before_the_next_claim(self):
        flow = _approval_flow(self.directory)
        run_id = flow.start_run([Info({"title": "draft", "risk": "low"})], store=self.store)
        self.stop_child_at(run_id, "batched_claim")
        self.assertEqual(self.executions(), ["extract"])
        interrupted = flow.resume_run(run_id, store=self.store)
        self.assertEqual((interrupted.status, interrupted.budgets["steps"]), ("INTERRUPTED", 2))
        safe = next(point for point in self.store.history(run_id) if point.budgets["steps"] == 1)
        branch_id = flow.fork_run(run_id, safe.checkpoint_id, store=self.store)
        result = flow.resume_run(branch_id, store=self.store)
        self.assertEqual((result.status, result.outputs[0].text), ("SUCCEEDED", "automatic"))
        self.assertEqual(self.executions(), ["extract", "check", "auto"])
        self.assertEqual(result.budgets["steps"], 4)

    def test_process_exit_mid_attempt_keeps_usage_and_does_not_replay(self):
        flow = _blocked_flow(self.directory)
        run_id = flow.start_run([self.input], store=self.store)
        self.stop_child_at(run_id, "in_flight")
        result = _blocked_flow(self.directory).resume_run(run_id, store=RunStore(self.store.path))
        self.assertEqual((result.status, result.active_node, result.budgets["steps"]), ("INTERRUPTED", "block", 1))
        self.assertEqual(result.outputs, ())
        self.assertEqual(len(self.store.logs(run_id=run_id, event_type="GraphRunInterrupted")), 1)
        history = self.store.history(run_id)
        self.assertEqual((history[0].status, history[0].next_nodes), ("INTERRUPTED", ()))
        self.assertFalse(any(point.budgets["steps"] == 1 for point in history[1:]))

    def test_parallel_checkpoints_keep_completed_output_and_identify_all_interrupted_attempts(self):
        flow = _parallel_crash_flow(self.directory)
        run_id = flow.start_run([self.input] * 3, store=self.store)
        self.stop_child_at(run_id, "parallel")
        stored = RunStore(self.store.path)
        result = flow.resume_run(run_id, store=stored)
        self.assertEqual((result.status, result.budgets["steps"]), ("INTERRUPTED", 3))
        events = stored.logs(run_id=run_id, event_type="GraphRunInterrupted")
        self.assertEqual({event["data"]["node_path"] for event in events}, {"second", "third"})
        produced, = stored.logs(run_id=run_id, event_type="InfoProduced")
        self.assertEqual(stored.get_info(run_id, produced["info_ids"][0]).text, "completed")

    def test_three_steps_share_transactions_without_losing_history(self):
        graph = self.graph(name="batch_history", revision="1")
        graph.first = _LocalNode(lambda info: info)
        graph.second = _LocalNode(lambda info: info)
        graph.third = _LocalNode(lambda info: info)
        graph.first.send_to(graph.second)
        graph.second.send_to(graph.third)
        with patch.object(self.store, "_save", wraps=self.store._save) as save:
            run_id = graph.start_run([self.input], store=self.store)
            result = graph.resume_run(run_id, store=self.store)
        self.assertEqual(result.status, "SUCCEEDED")
        self.assertEqual(save.call_count, 5)
        history = self.store.history(run_id)
        self.assertEqual([(point.status, point.next_nodes) for point in history], [
            ("SUCCEEDED", ()), ("RUNNING", ()), ("RUNNING", ("third",)),
            ("RUNNING", ("second",)), ("RUNNING", ("first",)), ("READY", ("first",)),
        ])

    def test_wide_replay_restores_incremental_history_and_batches_info_reads(self):
        graph = self.graph(name="wide_history", revision="1")
        nodes = [_LocalNode(lambda info: info, replay_safe=True) for _ in range(64)]
        graph.involve(nodes=nodes, relations=[], start=nodes, end=nodes)
        inputs = [Info(i) for i in range(len(nodes))]

        with self.store.session():
            with self.store._connect() as connection:
                statements = []
                connection.set_trace_callback(statements.append)
            result = graph.run(inputs, store=self.store)
            histories = sum("ORDER BY checkpoint_id DESC LIMIT 1" in sql for sql in statements)
            self.assertEqual(histories, sum(sql == "COMMIT" for sql in statements))
            with self.store._connect() as connection:
                rows = connection.execute(
                    "SELECT checkpoint_id FROM easy_agent_run_checkpoints "
                    "WHERE run_id = ? AND json_extract(snapshot, '$.format') = 2 ORDER BY checkpoint_id",
                    (result.run_id,),
                ).fetchall()
            self.assertGreater(len(rows), 32)
            checkpoint_id = rows[5][0]
            history = self.store.history(result.run_id)
            point = next(point for point in history if point.checkpoint_id == checkpoint_id)
            self.assertEqual(len(point.next_nodes), len(inputs) - point.budgets["steps"])
            branch_id = graph.fork_run(result.run_id, checkpoint_id, store=self.store)
            branch = graph.resume_run(branch_id, store=self.store)
            statements.clear()
            self.assertEqual(self.store.get_run(branch_id).status, "SUCCEEDED")
            self.assertEqual(sum(sql.startswith("SELECT info_id, data") for sql in statements), 1)

        self.assertEqual([item.data for item in branch.outputs], list(range(len(inputs))))
        self.assertEqual(self.store.history(result.run_id), history)

    def test_run_logs_expand_config_and_read_old_events(self):
        graph = self.graph(name="compact_audit", revision="1")
        graph.step = _LocalNode(lambda info: info, replay_safe=True)
        runs = [graph.run([self.input], store=self.store).run_id for _ in range(2)]
        events = [self.store.logs(run_id=run_id, event_type="GraphRunStarted")[0] for run_id in runs]
        self.assertEqual(events[0]["data"]["config"], events[1]["data"]["config"])
        with self.store._connect() as connection:
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM easy_agent_event_configs").fetchone()[0], 1)
            connection.execute(
                "UPDATE easy_agent_events SET data = ? WHERE run_id = ? AND sequence = ?",
                (json.dumps(events[0]), runs[0], events[0]["commit_sequence"]),
            )
        run = self.store.logs(run_id=runs[0], event_type="GraphRunStarted")[0]
        self.assertEqual(run, events[0])
        self.assertEqual((run["run_id"], run["trace_id"], run["worker_id"]), (runs[0], runs[0], "coordinator"))
        self.assertIsNone(run["attempt"])

    def test_msgpack_and_json_records_share_one_database(self):
        if find_spec("ormsgpack") is None:
            with self.assertRaises(ConfigurationError):
                RunStore(self.store.path, codec="msgpack")
            return
        graph = self.graph(name="mixed_codec", revision="1")
        graph.step = _LocalNode(lambda info: info, replay_safe=True)
        fast_store = RunStore(self.store.path, codec="msgpack")
        large = 1 << 100
        with fast_store.session():
            results = [graph.run([Info(data)], store=store) for data, store in (
                ({"number": 123, "text": "工单"}, fast_store), (large, fast_store), (0, self.store),
            )]
        for result in results:
            self.assertEqual(
                self.store.get_run(result.run_id).outputs[0].to_dict(), result.outputs[0].to_dict(),
            )
            logs = self.store.logs(run_id=result.run_id, event_type="GraphRunSucceeded")
            self.assertEqual(logs[0]["data"], result.budgets)
        with self.store._connect() as connection:
            stored_types = [
                connection.execute("SELECT typeof(data) FROM easy_agent_run_infos WHERE run_id = ? AND info_id = ?",
                                   (result.run_id, result.outputs[0].id)).fetchone()[0]
                for result in results
            ]
        self.assertEqual(stored_types, ["blob", "text", "text"])

    def test_local_default_reuses_loop_and_writes_without_async_store_thread(self):
        graph = self.graph(name="local_kernel", revision="1")
        graph.step = _LocalNode(lambda info: info)
        graph.run([self.input])
        run_id = graph.start_run([self.input], store=self.store)
        with (
            patch("easy_agent._runtime.asyncio.new_event_loop", side_effect=AssertionError("new event loop")),
            patch.object(self.store, "_write_session", side_effect=AssertionError("writer thread")),
        ):
            self.assertEqual(graph.run([self.input])[0].data, self.input.data)
            result = graph.resume_run(run_id, store=self.store)
        self.assertEqual((result.status, result.outputs[0].data), ("SUCCEEDED", self.input.data))

    def test_replay_safe_chain_flushes_once_and_recovers_before_the_batch(self):
        class WorkerExit(BaseException):
            pass

        graph = self.graph(name="pure_chain", revision="1")
        inputs = []

        def increment(info):
            inputs.append(info.data)
            return Info(info.data + 1)

        graph.first = _LocalNode(increment, replay_safe=True)
        graph.second = _LocalNode(increment, replay_safe=True)
        graph.third = _LocalNode(increment, replay_safe=True)
        graph.first.send_to(graph.second)
        graph.second.send_to(graph.third)
        run_id = graph.start_run([Info(0)], store=self.store, max_steps=3)
        with patch.object(self.store, "_save", side_effect=WorkerExit), self.assertRaises(WorkerExit):
            graph.resume_run(run_id, store=self.store)
        self.assertEqual(inputs, [0, 1, 2])
        saved = self.store.get_run(run_id)
        self.assertEqual((saved.status, saved.budgets["steps"]), ("READY", 0))
        with patch.object(self.store, "_save", wraps=self.store._save) as save:
            result = graph.resume_run(run_id, store=self.store)
        self.assertEqual((result.status, result.outputs[0].data), ("SUCCEEDED", 3))
        self.assertEqual(save.call_count, 1)
        self.assertEqual(inputs, [0, 1, 2, 0, 1, 2])
        self.assertEqual(len(self.store.history(run_id)), 6)

        with (
            patch.object(self.store, "_save", wraps=self.store._save) as save,
            patch.object(self.store, "_claim", side_effect=AssertionError("unneeded run lock")),
        ):
            direct = graph.run([Info(0)], store=self.store, max_steps=3)
        self.assertEqual((direct.status, direct.outputs[0].data), ("SUCCEEDED", 3))
        self.assertEqual(save.call_count, 1)
        self.assertEqual(len(self.store.history(direct.run_id)), 6)

    def test_cancel_at_first_direct_commit_keeps_a_single_run_record(self):
        async def scenario():
            entered, release = asyncio.Event(), Event()
            loop = asyncio.get_running_loop()
            graph = self.graph(name="direct_cancel", revision="1")
            graph.step = _LocalNode(lambda info: info)
            written_ids = []
            save = self.store._save

            def after_first_commit(write):
                save(write)
                if write.create is not None:
                    written_ids.append(write.run_id)
                    loop.call_soon_threadsafe(entered.set)
                    release.wait(3)

            with patch.object(self.store, "_save", after_first_commit):
                task = asyncio.create_task(graph.arun([self.input], store=self.store))
                try:
                    await asyncio.wait_for(entered.wait(), 2)
                    run_id, = written_ids
                    with self.assertRaises(GraphValidationError):
                        await graph.aresume_run(run_id, store=self.store)
                    task.cancel()
                finally:
                    release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            self.assertEqual(self.store.get_run(run_id).status, "CANCELLED")
            self.assertEqual(len(self.store.logs(run_id=run_id, event_type="GraphRunStarted")), 1)

        asyncio.run(scenario())

    def test_failed_direct_publication_can_recover_from_the_created_prefix(self):
        graph = self.graph(name="direct_publish", revision="1")
        graph.step = _LocalNode(lambda info: info, replay_safe=True)
        with closing(sqlite3.connect(self.store.path)) as connection, connection:
            connection.execute("""
                CREATE TRIGGER reject_direct_publication BEFORE INSERT ON easy_agent_events
                WHEN instr(new.data, '"event_type":"GraphRunSucceeded"') > 0
                BEGIN SELECT RAISE(ABORT, 'test failed publication'); END
            """)
        with self.assertRaises(LoggingError) as caught:
            graph.run([self.input], store=self.store)
        run_id = caught.exception.run_id
        self.assertEqual(self.store.get_run(run_id).status, "RUNNING")
        self.assertFalse(self.store.logs(run_id=run_id, event_type="InfoPublished"))
        with closing(sqlite3.connect(self.store.path)) as connection, connection:
            connection.execute("DROP TRIGGER reject_direct_publication")
        finished = graph.resume_run(run_id, store=self.store)
        self.assertEqual((finished.status, finished.budgets["steps"]), ("SUCCEEDED", 1))

    def test_model_cannot_be_declared_replay_safe(self):
        graph = self.graph()
        graph.model_node = Node("生成草稿", replay_safe=True)
        with self.assertRaisesRegex(GraphValidationError, "replay_safe"):
            graph.validate()

    def test_parallel_claim_batch_confirms_usage_before_dispatch(self):
        observed = []

        async def process(info):
            observed.append(self.store.get_run(run_id).budgets["steps"])
            return info

        graph = self.graph(name="batch_claims", revision="1", execution="async", max_concurrency=3)
        nodes = [_LocalNode(process) for _ in range(3)]
        graph.involve(nodes=nodes, relations=[], start=nodes, end=nodes)
        run_id = graph.start_run([self.input] * 3, store=self.store, max_steps=3)
        self.assertEqual(graph.resume_run(run_id, store=self.store).status, "SUCCEEDED")
        self.assertEqual(observed, [3, 3, 3])

        observed.clear()
        run_id = graph.start_run([self.input] * 3, store=self.store, max_steps=2)
        result = graph.resume_run(run_id, store=self.store)
        self.assertEqual((result.status, result.error_type), ("FAILED", "ExecutionLimitError"))
        stored = self.store.get_run(run_id)
        self.assertEqual((stored.budgets["steps"], stored.active_node, observed), (2, None, []))

    def test_parallel_approval_pauses_after_work_already_started_has_committed(self):
        async def scenario():
            slow_started, release, fast_done = (asyncio.Event() for _ in range(3))

            async def fast(info):
                await slow_started.wait()
                fast_done.set()
                return info

            async def slow(info):
                slow_started.set()
                await release.wait()
                return Info("checked")

            graph = self.graph(name="parallel_approval", revision="1", execution="async", max_concurrency=2)
            graph.fast = _LocalNode(fast)
            graph.slow = _LocalNode(slow)
            graph.review = Node(approval_permission="review")
            graph.finish = _LocalNode(lambda info: info)
            graph.fast.send_to(graph.review)
            graph.slow.send_to(graph.finish)
            graph.review.route(
                field="decision", cases=dict.fromkeys(("approved", "rejected", "expired"), graph.finish),
            )
            graph.start = [graph.fast, graph.slow]
            graph.end = [graph.finish]
            run_id = graph.start_run([self.input, self.input], store=self.store)
            task = asyncio.create_task(graph.aresume_run(run_id, store=self.store))
            try:
                await asyncio.wait_for(fast_done.wait(), 3)
                self.assertEqual(self.store.get_run(run_id).status, "RUNNING")
                self.assertFalse(task.done())
            finally:
                release.set()
            pending = await asyncio.wait_for(task, 3)
            self.assertEqual(pending.status, "WAITING_APPROVAL")
            self.assertEqual(pending.budgets["steps"], 2)
            output = await graph.aresume_run(run_id, store=self.store, decision=self.decision(pending))
            self.assertEqual(output.outputs[0].get("slow"), "checked")
            self.assertEqual(output.outputs[0].get("review")["decision"], "approved")

        asyncio.run(scenario())

    def test_async_writer_does_not_block_event_loop_and_finishes_commit_on_cancellation(self):
        async def scenario():
            entered = asyncio.Event()
            release = Event()
            loop = asyncio.get_running_loop()
            graph = self.graph(name="writer", revision="1")
            graph.step = _LocalNode(lambda info: info)
            run_id = graph.start_run([self.input], store=self.store)
            save = self.store._save

            def held_write(write):
                if write.status == "RUNNING":
                    loop.call_soon_threadsafe(entered.set)
                    release.wait(2)
                save(write)

            with patch.object(self.store, "_save", held_write):
                task = asyncio.create_task(graph.aresume_run(run_id, store=self.store))
                try:
                    await asyncio.wait_for(entered.wait(), 1)
                    task.cancel()
                    await asyncio.sleep(0)
                    self.assertFalse(task.done())
                finally:
                    release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            self.assertEqual(self.store.get_run(run_id).status, "CANCELLED")
            self.assertEqual(len(self.store.logs(run_id=run_id, event_type="GraphRunStarted")), 1)
            self.assertEqual(len(self.store.logs(run_id=run_id, event_type="GraphRunCancelled")), 1)

        asyncio.run(scenario())

    def test_critical_path_reuses_topology_and_reorders_ready_nodes(self):
        from easy_agent._compiler import _topological_order

        started = []

        async def remember(info):
            started.append(info.text)
            return info

        graph = self.graph(name="priority", revision="1", execution="async", schedule="critical_path")
        graph.short = _LocalNode(remember)
        graph.long = _LocalNode(remember)
        graph.tail = _LocalNode(remember)
        graph.long.send_to(graph.tail)
        graph.start = [graph.short, graph.long]
        graph.end = [graph.short, graph.tail]
        with patch("easy_agent._compiler._topological_order", wraps=_topological_order) as order:
            graph.validate()
            run = graph.resume_run(graph.start_run([Info("short"), Info("long")], store=self.store), store=self.store)
            self.assertEqual(started, ["long", "short", "long"])
            self.assertEqual([info.text for info in run.outputs], ["short", "long"])
            self.assertEqual(order.call_count, 1)
            graph.tail.timeout = 2
            graph.validate()
            self.assertEqual(order.call_count, 2)

    def test_store_session_reuses_connection_until_scope_exits(self):
        graph = self.graph(name="storage_session", revision="1")
        graph.step = _LocalNode(lambda info: info)
        with patch("sqlite3.connect", wraps=sqlite3.connect) as connect:
            with self.store.session() as store:
                run_id = graph.start_run([self.input], store=store)
                self.assertEqual(store.get_run(run_id).status, "READY")
                self.assertEqual(store.history(run_id)[0].status, "READY")
                self.assertEqual(connect.call_count, 1)
            status = self.store.get_run(run_id)
            self.assertEqual(status.status, "READY")
            self.assertEqual(connect.call_count, 2)

    def test_session_reuses_sync_loop_and_writer_and_cancels_detached_tasks(self):
        request = ContextVar("test_request")
        loops, cleaned = [], []

        async def process(info):
            loops.append(asyncio.get_running_loop())
            entered = asyncio.Event()

            async def detached():
                entered.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cleaned.append(request.get())

            asyncio.create_task(detached())
            await entered.wait()
            return Info(request.get())

        graph = self.graph(name="scoped_resume", revision="1")
        graph.step = _LocalNode(process)
        with self.store.session():
            for value in ("first", "second"):
                token = request.set(value)
                try:
                    run_id = graph.start_run([self.input], store=self.store)
                    result = graph.resume_run(run_id, store=self.store)
                finally:
                    request.reset(token)
                self.assertEqual(result.outputs[0].text, value)
                self.assertEqual(cleaned[-1], value)
                if value == "first":
                    writer = self.store._writer
                self.assertIs(self.store._writer, writer)
            self.assertIs(loops[0], loops[1])
        self.assertTrue(loops[0].is_closed())
        self.assertIsNone(self.store._writer)

    def test_graph_tool_commits_step_and_call_before_dispatch(self):
        store = self.store
        observed = []

        class Check(Tool):
            def process(self, info):
                observed.append(store.get_run(run_id).budgets)
                return info

        graph = self.graph(name="tool_batch", revision="1", allowed_tools={"Check"})
        graph.check = Check()
        with patch.object(store, "_save", wraps=store._save) as save:
            run_id = graph.start_run([self.input], store=store, max_tool_calls=1)
            result = graph.resume_run(run_id, store=store)
        self.assertEqual(result.status, "SUCCEEDED")
        self.assertEqual(observed, [{"steps": 1, "model_requests": 0, "tool_calls": 1}])
        self.assertEqual(save.call_count, 3)

    def test_cached_definition_still_checks_effective_account_changes(self):
        account = self.directory / "account.env"
        account.write_text("LLM_MODEL_ID=original\n", encoding="utf8")
        graph = self.graph(name="account_change", revision="1", env_file=account)
        graph.step = _LocalNode(lambda info: info)
        run_id = graph.start_run([self.input], store=self.store)
        account.write_text("LLM_MODEL_ID=replaced\n", encoding="utf8")
        with self.assertRaisesRegex(ConfigurationError, "有效配置发生变化"):
            graph.resume_run(run_id, store=self.store)
        self.assertEqual(self.store.get_run(run_id).status, "READY")

    def test_replay_failed_suffix_retains_completed_approval_and_lineage(self):
        broken = _approval_flow(self.directory, fail_release=True)
        run_id = broken.start_run([self.input], store=self.store, max_steps=5)
        pending = broken.resume_run(run_id, store=self.store)
        failed = broken.resume_run(run_id, store=self.store, decision=self.decision(pending))
        self.assertEqual((failed.status, failed.error_type, failed.budgets["steps"]),
                         ("FAILED", "NodeExecutionError", 4))
        store = RunStore(self.store.path)
        history = store.history(run_id)
        self.assertEqual((history[0].status, history[0].next_nodes), ("FAILED", ()))
        point = next(item for item in history if item.next_nodes == ("node_4",))
        self.assertEqual(point.budgets["steps"], 3)

        rebuilt = _approval_flow(self.directory)
        for invalid in (history[0].checkpoint_id, history[0].checkpoint_id + 1):
            with self.assertRaises(ResultError):
                rebuilt.fork_run(run_id, invalid, store=store)
        with self.assertRaises(ResultError):
            rebuilt.fork_run(run_id, point.checkpoint_id, store=store, new_input=Info("edited"))
        with self.assertRaises(ConfigurationError):
            _approval_flow(self.directory, revision="2").fork_run(run_id, point.checkpoint_id, store=store)

        replay_id = rebuilt.fork_run(run_id, point.checkpoint_id, store=store)
        self.assertNotEqual(replay_id, run_id)
        self.assertEqual(store.get_run(replay_id).budgets, point.budgets)
        result = rebuilt.resume_run(replay_id, store=store)
        self.assertEqual((result.status, result.outputs[0].text, result.budgets["steps"]),
                         ("SUCCEEDED", "draft", 5))
        self.assertEqual(self.executions(), ["extract", "check", "release", "release"])
        original = store.get_info(replay_id, pending.approval.info.id)
        self.assertEqual(original.to_dict(), pending.approval.info.to_dict())
        self.assertEqual(store.get_run(run_id), failed)
        self.assertEqual(store.history(run_id), history)
        self.assertFalse(store.logs(run_id=replay_id, event_type="ApprovalRequested"))
        event, = store.logs(run_id=replay_id, event_type="RunForked")
        self.assertEqual(event["data"], {
            "source_run_id": run_id, "source_checkpoint_id": point.checkpoint_id, "input_replaced": False,
        })

    def test_immediate_fork_registers_and_runs_in_one_commit(self):
        graph = self.graph(name="immediate_fork", revision="1")
        graph.step = _LocalNode(lambda info: Info(info.data + 1), replay_safe=True)
        original = Info(0)
        source = graph.run([original], store=self.store)
        point = self.store.history(source.run_id)[-1]
        with (
            patch.object(self.store, "_claim", side_effect=AssertionError("unneeded run lock")),
            patch.object(self.store, "_save", wraps=self.store._save) as save,
        ):
            result = graph.fork_run(source.run_id, point.checkpoint_id, store=self.store, advance=True)
        self.assertEqual(save.call_count, 1)
        self.assertEqual((result.status, result.outputs[0].data), ("SUCCEEDED", 1))
        self.assertNotEqual(result.run_id, source.run_id)
        self.assertEqual(self.store.get_run(result.run_id).outputs[0].id, result.outputs[0].id)
        self.assertEqual(self.store.get_info(result.run_id, original.id).content_hash, original.content_hash)
        self.assertEqual(self.store.history(result.run_id)[-1].status, "READY")
        self.assertEqual(len(self.store.logs(run_id=result.run_id, event_type="RunForked")), 1)

    def test_immediate_fork_keeps_its_recoverable_prefix_if_publication_fails(self):
        graph = self.graph(name="failed_fork", revision="1")
        graph.step = _LocalNode(lambda info: info, replay_safe=True)
        source = graph.run([self.input], store=self.store)
        history = self.store.history(source.run_id)
        with self.store._connect() as connection:
            connection.execute("""
                CREATE TRIGGER reject_fork_publication BEFORE INSERT ON easy_agent_events
                WHEN instr(new.data, '"event_type":"GraphRunSucceeded"') > 0
                BEGIN SELECT RAISE(ABORT, 'test failed fork publication'); END
            """)
        with self.assertRaises(LoggingError) as caught:
            graph.fork_run(source.run_id, history[-1].checkpoint_id, store=self.store, advance=True)
        fork_id = caught.exception.run_id
        self.assertEqual(self.store.get_run(fork_id).status, "RUNNING")
        self.assertEqual(len(self.store.logs(run_id=fork_id, event_type="RunForked")), 1)
        self.assertFalse(self.store.logs(run_id=fork_id, event_type="InfoPublished"))
        self.assertEqual(self.store.history(source.run_id), history)
        with self.store._connect() as connection:
            connection.execute("DROP TRIGGER reject_fork_publication")
        resumed = graph.resume_run(fork_id, store=self.store)
        self.assertEqual((resumed.status, resumed.outputs[0].data), ("SUCCEEDED", self.input.data))

    def test_concurrent_forks_replace_pending_input_and_request_new_approvals(self):
        flow = _approval_flow(self.directory)
        run_id = flow.start_run([self.input], store=self.store)
        pending = flow.resume_run(run_id, store=self.store)
        point = self.store.history(run_id)[0]

        def create(title):
            branch_flow = _approval_flow(self.directory)
            return branch_flow.fork_run(
                run_id, point.checkpoint_id, store=RunStore(self.store.path),
                new_input=Info({"title": title, "risk": "high"}),
            )

        with ThreadPoolExecutor(max_workers=2) as workers:
            branches = tuple(workers.map(create, ("alternate A", "alternate B")))
        self.assertEqual(len(set(branches)), 2)
        requests = []
        for branch, title in zip(branches, ("alternate A", "alternate B")):
            waiting = flow.resume_run(branch, store=self.store)
            requests.append(waiting.approval.approval_id)
            self.assertEqual(waiting.status, "WAITING_APPROVAL")
            self.assertEqual(waiting.approval.info.parent_ids, (pending.approval.info.id,))
            self.assertNotEqual(waiting.approval.digest, pending.approval.digest)
            with self.assertRaises(ResultError):
                flow.resume_run(branch, store=self.store, decision=self.decision(pending))
            result = flow.resume_run(branch, store=self.store, decision=self.decision(waiting))
            self.assertEqual(result.outputs[0].text, title)
        self.assertEqual(len(set([pending.approval.approval_id, *requests])), 3)
        self.assertEqual(self.executions(), ["extract", "check", "release", "release"])
        self.assertEqual(self.store.get_run(run_id).approval.approval_id, pending.approval.approval_id)

    def test_old_sqlite_can_resume_without_existing_history(self):
        flow = _approval_flow(self.directory)
        external = self.graph()
        external.step = _LocalNode(lambda info: info)
        original = external.run([self.input])[0]
        run_id = flow.start_run([original], store=self.store)
        with closing(sqlite3.connect(self.store.path)) as connection, connection:
            row, = connection.execute("SELECT snapshot FROM easy_agent_runs WHERE run_id = ?", (run_id,)).fetchone()
            snapshot = json.loads(row)
            del snapshot["next_nodes"]
            del snapshot["automatic_join_group"]
            connection.execute("UPDATE easy_agent_runs SET snapshot = ? WHERE run_id = ?",
                               (json.dumps(snapshot), run_id))
            connection.execute("DROP TABLE easy_agent_run_checkpoints")
        store = RunStore(self.store.path)
        self.assertEqual(store.history(run_id), ())
        pending = flow.resume_run(run_id, store=store)
        self.assertEqual(pending.status, "WAITING_APPROVAL")
        point = store.history(run_id)[0]
        branch = flow.fork_run(run_id, point.checkpoint_id, store=store)
        waiting = flow.resume_run(branch, store=store)
        self.assertEqual(waiting.approval.digest, pending.approval.digest)
        self.assertNotEqual(waiting.approval.approval_id, pending.approval.approval_id)
        self.assertEqual(store.get_info(branch, original.id).run_id, original.run_id)

    def test_approval_auth_content_and_definition_are_checked_before_resume(self):
        flow = _approval_flow(self.directory)
        run_id = flow.start_run([self.input], store=self.store)
        waiting = flow.resume_run(run_id, store=self.store)
        for change, error in (
            ({"digest": "different"}, ResultError),
            ({"approval_id": "different"}, ResultError),
            ({"permissions": {"read"}}, PermissionDeniedError),
        ):
            with self.subTest(change=change), self.assertRaises(error):
                flow.resume_run(run_id, store=self.store, decision=self.decision(waiting, **change))
            self.assertEqual(self.store.get_run(run_id).status, "WAITING_APPROVAL")
        for drift in ({"revision": "2"}, {"expires": 20}):
            with self.subTest(drift=drift), self.assertRaises(ConfigurationError):
                _approval_flow(self.directory, **drift).resume_run(run_id, store=self.store)
        rejected = flow.resume_run(run_id, store=self.store, decision=self.decision(waiting, "rejected"))
        self.assertEqual(rejected.outputs[0].text, "rejected")
        with self.assertRaises(ResultError):
            flow.resume_run(run_id, store=self.store, decision=self.decision(waiting))

    def test_expired_approval_takes_its_declared_route(self):
        flow = _approval_flow(self.directory, expires=5)
        run_id = flow.start_run([self.input], store=self.store)
        with patch("easy_agent.graph.time", return_value=100):
            waiting = flow.resume_run(run_id, store=self.store)
        self.assertEqual(waiting.approval.expires_at, 105)
        with patch("easy_agent._durable.time", return_value=105):
            with self.assertRaisesRegex(ResultError, "到期"):
                flow.resume_run(run_id, store=self.store, decision=self.decision(waiting))
            result = flow.resume_run(run_id, store=self.store)
        self.assertEqual((result.status, result.outputs[0].text), ("SUCCEEDED", "expired"))
        self.assertEqual(self.executions(), ["extract", "check", "reject"])

    def test_approval_contract_is_checked_before_other_nodes_run(self):
        entered = []

        def record(info):
            entered.append(info)
            return info

        flow = self.graph()
        flow.input = _LocalNode(record)
        flow.gate = Node(approval_permission="review")
        flow.input.send_to(flow.gate)
        with self.assertRaisesRegex(GraphValidationError, "decision"):
            flow.run([self.input])
        self.assertEqual(entered, [])

    def test_concurrent_resume_is_excluded_and_cancelled_run_stays_terminal(self):
        async def scenario():
            entered = asyncio.Event()

            async def block(info):
                entered.set()
                await asyncio.Event().wait()

            flow = self.graph(name="block", revision="1")
            flow.block = _LocalNode(block)
            run_id = flow.start_run([self.input], store=self.store)
            task = asyncio.create_task(flow.aresume_run(run_id, store=self.store))
            try:
                await asyncio.wait_for(entered.wait(), 2)
                with self.assertRaises(GraphValidationError):
                    await flow.aresume_run(run_id, store=RunStore(self.store.path))
                self.assertEqual(self.store.get_run(run_id).active_node, "block")
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            self.assertEqual((await flow.aresume_run(run_id, store=self.store)).status, "CANCELLED")

        asyncio.run(scenario())

    def test_same_graph_routes_in_memory_and_sqlite_events_to_their_own_runs(self):
        async def scenario():
            entered, release = asyncio.Event(), asyncio.Event()

            async def process(info):
                if info.text == "stored":
                    entered.set()
                    await release.wait()
                return info

            graph = self.graph(name="combined", revision="1")
            graph.step = _LocalNode(process)
            run_id = graph.start_run([Info("stored")], store=self.store)
            task = asyncio.create_task(graph.aresume_run(run_id, store=self.store))
            try:
                await asyncio.wait_for(entered.wait(), 2)
                memory = (await graph.arun([Info("memory")]))[0]
            finally:
                release.set()
                stored = await task
            self.assertEqual((memory.text, stored.outputs[0].text), ("memory", "stored"))
            self.assertEqual(len(graph.logs(run_id=memory.run_id, event_type="GraphRunSucceeded")), 1)
            self.assertEqual(len(self.store.logs(run_id=run_id, event_type="GraphRunSucceeded")), 1)
            self.assertEqual(graph.logs(run_id=run_id), [])
            self.assertEqual(self.store.logs(run_id=memory.run_id), [])

        asyncio.run(scenario())

    def test_final_commit_failure_does_not_publish_and_can_recover(self):
        flow = self.graph(name="leaf", revision="1")
        flow.step = _LocalNode(lambda info: info)
        run_id = flow.start_run([self.input], store=self.store)
        with closing(sqlite3.connect(self.store.path)) as connection, connection:
            connection.execute("""
                CREATE TRIGGER reject_publication BEFORE INSERT ON easy_agent_events
                WHEN instr(new.data, '"event_type":"GraphRunSucceeded"') > 0
                BEGIN SELECT RAISE(ABORT, 'test failed publication'); END
            """)
        with self.assertRaises(LoggingError):
            flow.resume_run(run_id, store=self.store)
        self.assertEqual(self.store.get_run(run_id).outputs, ())
        self.assertFalse(self.store.logs(run_id=run_id, event_type="InfoPublished"))
        with closing(sqlite3.connect(self.store.path)) as connection, connection:
            connection.execute("DROP TRIGGER reject_publication")
        result = flow.resume_run(run_id, store=self.store)
        self.assertEqual((result.status, result.budgets["steps"]), ("SUCCEEDED", 1))
        self.assertEqual(len(self.store.logs(run_id=run_id, event_type="InfoPublished")), 1)
        self.assertEqual(len(self.store.logs(run_id=run_id, category="node", event_type="NodeAttemptStarted")), 1)

    def test_history_write_failure_rolls_back_output_and_events(self):
        flow = self.graph(name="leaf", revision="1")
        flow.step = _LocalNode(lambda info: info)
        run_id = flow.start_run([self.input], store=self.store)
        with closing(sqlite3.connect(self.store.path)) as connection, connection:
            connection.execute("""
                CREATE TRIGGER reject_history BEFORE INSERT ON easy_agent_run_checkpoints
                WHEN NEW.status = 'SUCCEEDED'
                BEGIN SELECT RAISE(ABORT, 'test failed history'); END
            """)
        with self.assertRaises(LoggingError):
            flow.resume_run(run_id, store=self.store)
        self.assertEqual(self.store.get_run(run_id).outputs, ())
        self.assertEqual(self.store.history(run_id)[0].status, "RUNNING")
        self.assertFalse(self.store.logs(run_id=run_id, event_type="InfoPublished"))
        with closing(sqlite3.connect(self.store.path)) as connection, connection:
            connection.execute("DROP TRIGGER reject_history")
        result = flow.resume_run(run_id, store=self.store)
        self.assertEqual((result.status, result.budgets["steps"]), ("SUCCEEDED", 1))
        self.assertEqual(self.store.history(run_id)[0].status, "SUCCEEDED")

    def test_model_budget_is_preserved_on_resume(self):
        account = self.directory / "fixture.env"
        account.write_text(
            "LLM_MODEL_ID=model\nLLM_BASE_URL=https://unit.invalid\nLLM_API_KEY=test-durable-key\n",
            encoding="utf8",
        )

        def flow():
            root = self.graph(name="quota", revision="1", env_file=account, max_attempts=1)
            root.model = Node("生成待审批草稿")
            root.gate = Node(approval_permission="review")
            root.finish = Node("汇总审批结果")
            root.model.send_to(root.gate)
            root.gate.route(
                field="decision", cases=dict.fromkeys(("approved", "rejected", "expired"), root.finish),
            )
            root.end = [root.finish]
            return root

        requests = []

        async def handler(request):
            self.assertEqual(self.store.get_run(run_id).budgets, {"steps": 1, "model_requests": 1, "tool_calls": 0})
            requests.append(request)
            return httpx.Response(200, json=response("draft"))

        root = flow()
        run_id = root.start_run([self.input], store=self.store, max_model_requests=1)
        with self.transport(handler):
            pending = root.resume_run(run_id, store=self.store)
            result = flow().resume_run(run_id, store=self.store, decision=self.decision(pending))
        self.assertEqual(len(requests), 1)
        self.assertEqual(result.budgets["model_requests"], 1)
        self.assertEqual((result.status, result.error_type), ("FAILED", "ExecutionLimitError"))
        self.assertFalse(b"test-durable-key" in self.store.path.read_bytes())

    def test_saved_retry_keeps_the_execution_id_and_attempt_counts(self):
        class WorkerExit(BaseException):
            pass

        account = self.directory / "retry.env"
        account.write_text(
            "LLM_MODEL_ID=model\nLLM_BASE_URL=https://unit.invalid\nLLM_API_KEY=test-retry-key\n",
            encoding="utf8",
        )
        flow = self.graph(name="retry", revision="1", env_file=account, max_attempts=2)
        flow.model = Node()
        run_id = flow.start_run([self.input], store=self.store, max_steps=2, max_model_requests=2)
        requests = []

        async def handler(request):
            requests.append(request)
            return httpx.Response(503) if len(requests) == 1 else httpx.Response(200, json=response())

        save = self.store._save

        def stop_after_retry(write):
            save(write)
            if json.loads(write.snapshot)["delayed"]:
                raise WorkerExit

        with self.transport(handler), patch.object(Graph, "_backoff_delay", return_value=0):
            with patch.object(self.store, "_save", stop_after_retry), self.assertRaises(WorkerExit):
                flow.resume_run(run_id, store=self.store)
            result = flow.resume_run(run_id, store=RunStore(self.store.path))
        self.assertEqual(len(requests), 2)
        self.assertEqual((result.status, result.budgets["steps"], result.budgets["model_requests"]),
                         ("SUCCEEDED", 2, 2))
        attempts = self.store.logs(run_id=run_id, category="node", event_type="NodeAttemptStarted")
        self.assertEqual([event["attempt"] for event in attempts], [1, 2])
        self.assertEqual(len({event["node_execution_id"] for event in attempts}), 1)
