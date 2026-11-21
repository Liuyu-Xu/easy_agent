"""Run-wide budgets at the scheduler, adapter and tool boundaries."""

import asyncio
import json
from unittest.mock import patch

import httpx

from easy_agent import (
    ConfigurationError, ExecutionLimitError, Graph, Info, LoggingError, Node,
    RunStore, Tool, UnsupportedFeatureError,
)
from test_execution_fixes import FixTestCase, response, tool_response


class RunBudgetTests(FixTestCase):
    def assert_budget_failure(self, graph, error, reason, limit, *, node, attempt=1):
        self.assertIs(type(error), ExecutionLimitError)
        events = self.events(graph, error.run_id)
        failures = [event for event in events if event["event_type"] == "NodeFailed"]
        self.assertEqual(len(failures), 1)
        event = failures[0]
        self.assertEqual((event["node_id"], event["attempt"]), (node.id, attempt))
        self.assertEqual(
            {key: event["data"][key] for key in ("reason", "limit", "used")},
            {"reason": reason, "limit": limit, "used": limit},
        )
        self.assertTrue(event["node_execution_id"])
        self.assertFalse(any(event["event_type"] == "InfoPublished" for event in events))
        terminals = [event for event in events if event["event_type"] == "GraphRunFailed"]
        self.assertEqual(len(terminals), 1)
        return terminals[0]["data"]

    def test_retry_and_tool_continuation_share_the_request_budget(self):
        requests, called = [], []

        def add(a: int, b: int) -> int:
            called.append((a, b))
            return a + b

        async def handler(request):
            requests.append(request)
            if len(requests) == 1:
                return httpx.Response(503)
            return httpx.Response(200, json=tool_response())

        graph = self.api_graph(allowed_tools={"add"}, max_attempts=2)
        graph.llm = Node(tools=[add])
        with (
            self.transport(handler),
            patch.object(Graph, "_backoff_delay", staticmethod(lambda attempt: 0)),
            self.assertRaises(ExecutionLimitError) as raised,
        ):
            graph.run([Info("calculate")], max_model_requests=2, max_tool_calls=1)
        self.assertEqual(len(requests), 2)
        self.assertEqual(called, [(1, 2)])
        counts = self.assert_budget_failure(
            graph, raised.exception, "max_model_requests", 2, node=graph.llm, attempt=2,
        )
        self.assertEqual((counts["steps"], counts["model_requests"], counts["tool_calls"]), (2, 2, 1))
        sent = graph.logs(run_id=raised.exception.run_id, category="model", event_type="ModelRequestStarted")
        self.assertEqual([event["attempt"] for event in sent], [1, 2])
        self.assertEqual([event["data"]["round"] for event in sent], [1, 1])

    def test_parallel_branches_reserve_from_one_request_budget(self):
        async def scenario():
            entered, exited = [], []

            async def handler(request):
                entered.append(request)
                try:
                    await asyncio.Event().wait()
                finally:
                    exited.append(request)

            graph = self.api_graph(max_concurrency=3)
            nodes = [Node(), Node(), Node()]
            graph.involve(nodes=nodes, relations=[], start=nodes, end=nodes)
            with self.transport(handler), self.assertRaises(ExecutionLimitError) as raised:
                await graph.arun([Info("a"), Info("b"), Info("c")], max_model_requests=2)
            self.assertEqual(len(entered), 2)
            self.assertCountEqual(entered, exited)
            counts = self.assert_budget_failure(
                graph, raised.exception, "max_model_requests", 2, node=nodes[2],
            )
            self.assertEqual(counts["model_requests"], 2)
            self.assertFalse(graph._cleanups)

        asyncio.run(scenario())

    def test_tool_batch_charges_only_valid_dispatches_and_counts_each_one(self):
        called = []

        def add(a: int, b: int) -> int:
            called.append((a, b))
            return a + b

        payload = tool_response(name="unknown")
        calls = payload["choices"][0]["message"]["tool_calls"]
        for options in (
            {"arguments": '{"a":"wrong","b":2}', "call_id": "bad"},
            {"call_id": "first"},
            {"call_id": "second"},
        ):
            calls.extend(tool_response(**options)["choices"][0]["message"]["tool_calls"])

        async def handler(request):
            return httpx.Response(200, json=payload)

        graph = self.api_graph(allowed_tools={"add"})
        graph.llm = Node(tools=[add])
        with self.transport(handler), self.assertRaises(ExecutionLimitError) as raised:
            graph.run([Info("calculate")], max_tool_calls=1)
        self.assertEqual(called, [(1, 2)])
        counts = self.assert_budget_failure(
            graph, raised.exception, "max_tool_calls", 1, node=graph.llm,
        )
        self.assertEqual((counts["model_requests"], counts["tool_calls"]), (1, 1))

    def test_graph_tools_and_internal_tools_share_the_tool_budget(self):
        called = []

        class Prepare(Tool):
            def process(self, info):
                called.append("prepare")
                return info

        def add(a: int, b: int) -> int:
            called.append("add")
            return a + b

        async def handler(request):
            return httpx.Response(200, json=tool_response())

        graph = self.api_graph(allowed_tools={"Prepare", "add"})
        graph.prepare, graph.llm = Prepare(), Node(tools=[add])
        graph.prepare.send_to(graph.llm)
        with self.transport(handler), self.assertRaises(ExecutionLimitError) as raised:
            graph.run([Info("calculate")], max_tool_calls=1)
        self.assertEqual(called, ["prepare"])
        counts = self.assert_budget_failure(graph, raised.exception, "max_tool_calls", 1, node=graph.llm)
        self.assertEqual((counts["steps"], counts["tool_calls"]), (2, 1))

    def test_limits_are_per_run_and_visible_in_the_terminal_event(self):
        async def scenario():
            requests = []
            both_entered = asyncio.Event()

            async def handler(request):
                text = json.loads(request.content)["messages"][-1]["content"]
                requests.append(text)
                if len(requests) == 2:
                    both_entered.set()
                await both_entered.wait()
                return httpx.Response(200, json=response(text))

            graph = self.api_graph()
            graph.llm = Node()
            with self.transport(handler):
                outputs = await asyncio.gather(*(
                    graph.arun([Info(text)], max_model_requests=1, max_tool_calls=0)
                    for text in ("a", "b")
                ))
            self.assertCountEqual(requests, ["a", "b"])
            self.assertEqual([result[0].text for result in outputs], ["a", "b"])
            self.assertNotEqual(outputs[0][0].run_id, outputs[1][0].run_id)
            for (result,) in outputs:
                started = graph.logs(run_id=result.run_id, event_type="GraphRunStarted")[0]
                self.assertEqual(started["data"]["config"]["max_model_requests"], 1)
                succeeded = graph.logs(run_id=result.run_id, event_type="GraphRunSucceeded")[0]
                self.assertEqual(succeeded["data"], {"steps": 1, "model_requests": 1, "tool_calls": 0})

        asyncio.run(scenario())

    def test_zero_and_invalid_request_or_tool_limits_send_nothing(self):
        graph = self.api_graph()
        graph.llm = Node()
        with patch("easy_agent._api._post") as post:
            for name in ("max_model_requests", "max_tool_calls"):
                for value in (True, -1, 1.0, "1"):
                    with self.subTest(name=name, value=value), self.assertRaises(ConfigurationError):
                        graph.run([Info("x")], **{name: value})
            with self.assertRaises(ExecutionLimitError) as raised:
                graph.run([Info("x")], max_model_requests=0)
            post.assert_not_called()
        self.assert_budget_failure(graph, raised.exception, "max_model_requests", 0, node=graph.llm)

    def test_logging_failure_before_model_start_cannot_send_a_request(self):
        graph = self.api_graph()
        graph.llm = Node()
        append = graph._event_store.append

        def fail_start(run_id, event_type, **kwargs):
            if event_type == "ModelRequestStarted":
                raise LoggingError("simulated log failure")
            return append(run_id, event_type, **kwargs)

        with (
            patch.object(graph._event_store, "append", fail_start),
            patch("easy_agent._api._post") as post,
            self.assertRaises(LoggingError) as raised,
        ):
            graph.run([Info("x")], max_model_requests=1)
        post.assert_not_called()
        failed = graph.logs(run_id=raised.exception.run_id, event_type="GraphRunFailed")[0]
        self.assertEqual(failed["data"]["model_requests"], 1)

    def test_durable_request_start_is_committed_with_the_budget(self):
        graph = self.api_graph(name="durable_budget", revision="1")
        graph.llm = Node()
        store = RunStore(self.directory / "budget.sqlite")
        run_id = graph.start_run([Info("x")], store=store, max_model_requests=1)

        async def handler(request):
            self.assertEqual(store.get_run(run_id).budgets["model_requests"], 1)
            started, = store.logs(run_id=run_id, event_type="ModelRequestStarted")
            self.assertEqual(started["data"]["round"], 1)
            return httpx.Response(200, json=response("done"))

        with self.transport(handler):
            result = graph.resume_run(run_id, store=store)
        self.assertEqual((result.status, result.outputs[0].text), ("SUCCEEDED", "done"))

    def test_input_token_budget_is_rejected_on_configuration(self):
        for create in (Graph, Node):
            with self.subTest(create=create), self.assertRaisesRegex(UnsupportedFeatureError, "input_token_budget"):
                create(input_token_budget=100)
        node = Node()
        with self.assertRaisesRegex(UnsupportedFeatureError, "input_token_budget"):
            node.input_token_budget = 100
        self.assertIsNone(node.input_token_budget)
