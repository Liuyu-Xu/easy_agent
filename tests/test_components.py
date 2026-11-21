"""Component assembly shares the parent graph's execution and ownership."""

import asyncio

import httpx

from easy_agent import (
    Component, ExecutionLimitError, GraphValidationError, HubNode, Info, Node,
    OwnershipError, PermissionDeniedError, Tool,
)
from test_execution_fixes import FixTestCase, response
from test_involve import Echo


class ExtractTitle(Node):
    def process(self, info):
        return Info(info.get("title").strip())


class ValidateTitle(Node):
    def process(self, info):
        if not info.text:
            raise ValueError("title is required")
        return info


def title_component():
    extract, validate = ExtractTitle(), ValidateTitle()
    return Component(
        "prepare", nodes={"extract": extract, "validate": validate},
        relations=[(extract, validate)], start=extract, end=validate,
    )


class ComponentTests(FixTestCase):
    def test_subgraphs_expand_at_the_root_and_share_ownership_and_budget(self):
        prepare = self.graph(name="prepare")
        prepare.extract = ExtractTitle()
        prepare.check = ValidateTitle()
        prepare.extract.send_to(prepare.check)
        section = self.graph(name="section")
        section.involve(nodes=[prepare], relations=[], start=[prepare], end=[prepare])
        graph = self.graph(name="workflow", revision="1")
        graph.involve(nodes=[section], relations=[], start=[section], end=[section])

        result = graph.run([Info({"title": " draft "})], max_steps=2)[0]
        self.assertEqual(result.text, "draft")
        self.assertIs(prepare.check.owner, graph)
        self.assertEqual(prepare.check.name, "section.prepare.check")
        self.assertEqual(len(prepare.check.logs(run_id=result.run_id, event_type="NodeAttemptStarted")), 1)
        with self.assertRaises(OwnershipError):
            section.run([Info("standalone")])
        with self.assertRaises(OwnershipError):
            self.graph().involve(nodes=[section], relations=[], start=[section], end=[section])
        with self.assertRaises(ExecutionLimitError):
            graph.run([Info({"title": "draft"})], max_steps=1)

    def test_parent_rejection_rolls_back_subgraph_ownership_and_identity(self):
        class Check(Tool):
            def process(self, info):
                return info

        child = self.graph(name="review", allowed_tools={"Check"})
        child.check = Check()
        previous = child.to_dict()
        denied = self.graph(name="parent", revision="1")
        with self.assertRaises(PermissionDeniedError):
            denied.involve(nodes=[child], relations=[], start=[child], end=[child])
        self.assertEqual(child.to_dict(), previous)
        self.assertIs(child.check.owner, child)
        self.assertEqual(denied.to_dict()["nodes"], [])
        self.assertEqual(child.run([Info("draft")])[0].text, "draft")

        granted = self.graph(name="parent", revision="1", allowed_tools={"Check"})
        granted.involve(nodes=[child], relations=[], start=[child], end=[child])
        self.assertEqual(granted.run([Info("draft")], max_tool_calls=1)[0].text, "draft")

    def test_internal_subgraph_routing_is_preserved_at_the_parent(self):
        child = self.graph(name="branch")
        child.choose, child.left, child.right, child.finish = Echo(), Echo(), Echo(), Echo()
        child.choose.route(field="kind", cases={"a": child.left, "b": child.right})
        child.left.send_to(child.finish)
        child.right.send_to(child.finish)
        graph = self.graph()
        graph.involve(nodes=[child], relations=[], start=[child], end=[child])

        result = graph.run([Info({"kind": "a"})], max_steps=3)[0]
        self.assertEqual(result.get("kind"), "a")
        started = graph.logs(run_id=result.run_id, category="node", event_type="NodeAttemptStarted")
        self.assertEqual([event["data"]["node_name"] for event in started],
                         ["branch.choose", "branch.left", "branch.finish"])

    def test_reuse_with_fresh_nodes_in_two_different_parent_graphs(self):
        class AsTitle(Node):
            def process(self, info):
                return Info({"title": info.text})

        class Publish(Node):
            def process(self, info):
                return Info("Published " + info.text)

        first, second = title_component(), title_component()
        parse, publish = AsTitle(), Publish()
        first_graph, second_graph = self.graph(), self.graph()
        first_graph.involve(
            nodes=[parse, first, publish], relations=[(parse, first), (first, publish)],
            start=[parse], end=[publish],
        )
        second_graph.involve(nodes=[second], relations=[], start=[second], end=[second])

        one = first_graph.run([Info("  draft  ")], max_steps=4)[0]
        two = second_graph.run([Info({"title": "  notes  "})], max_steps=2)[0]
        self.assertEqual((one.text, two.text), ("Published draft", "notes"))
        self.assertNotEqual(one.run_id, two.run_id)
        self.assertNotEqual(first.start.id, second.start.id)
        self.assertIs(first.start.owner, first_graph)
        self.assertIs(second.start.owner, second_graph)
        self.assertEqual((second_graph.start, second_graph.end), ([second.start], [second.end]))

        for graph, component, result in ((first_graph, first, one), (second_graph, second, two)):
            paths = {item["name"] for item in graph.to_dict()["nodes"]}
            self.assertTrue({"prepare.extract", "prepare.validate"}.issubset(paths))
            self.assertIn("prepare.validate", graph.relations["prepare.extract"])
            events = component.end.logs(run_id=result.run_id, event_type="NodeAttemptStarted")
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["data"]["node_name"], "prepare.validate")
            self.assertEqual(events[0]["run_id"], result.run_id)
            self.assertEqual(len(graph.logs(run_id=result.run_id, event_type="GraphRunStarted")), 1)

    def test_component_snapshots_declarations_and_rejects_a_second_owner(self):
        extract, validate = ExtractTitle(), ValidateTitle()
        nodes = {"extract": extract, "validate": validate}
        relations = [(extract, validate)]
        component = Component("prepare", nodes=nodes, relations=relations, start=extract, end=validate)
        nodes.clear()
        relations.clear()
        graph, other = self.graph(), self.graph()
        graph.involve(nodes=[component], relations=[], start=[component], end=[component])
        with self.assertRaises(OwnershipError):
            other.involve(nodes=[component], relations=[], start=[component], end=[component])
        self.assertEqual(other.to_dict()["nodes"], [])
        self.assertIs(component.start.owner, graph)
        self.assertEqual(graph.run([Info({"title": "draft"})])[0].text, "draft")

    def test_component_to_component_relation_connects_exit_to_entry(self):
        class Add(Node):
            def __init__(self, amount):
                super().__init__()
                self.amount = amount

            def process(self, info):
                return Info(info.data + self.amount)

        def pair(name, increment, offset):
            entry, exit_node = Add(increment), Add(offset)
            return Component(
                name, nodes={"entry": entry, "exit": exit_node},
                relations=[(entry, exit_node)], start=entry, end=exit_node,
            )

        first, second = pair("first", 1, 2), pair("second", 3, 4)
        graph = self.graph()
        graph.involve(
            nodes=[first, second], relations=[(first, second)], start=[first], end=[second],
        )
        self.assertEqual(graph.run([Info(0)], max_steps=4)[0].data, 10)
        self.assertIn("second.entry", graph.relations["first.exit"])

    def test_only_component_boundaries_are_available_at_parent_assembly(self):
        component, outside = title_component(), Node()
        graph = self.graph()
        with self.assertRaises(OwnershipError):
            graph.involve(
                nodes=[component, outside], relations=[(component.end, outside)],
                start=[component], end=[outside],
            )
        self.assertIsNone(outside.owner)
        self.assertTrue(all(node.owner is None for node in component.nodes.values()))

    def test_duplicate_component_names_and_node_instances_are_rejected(self):
        first, second = title_component(), title_component()
        graph = self.graph()
        with self.assertRaises(OwnershipError):
            graph.involve(
                nodes=[first, second], relations=[(first, second)], start=[first], end=[second],
            )
        with self.assertRaises(OwnershipError):
            graph.involve(
                nodes=[first, first.start], relations=[], start=[first], end=[first],
            )
        self.assertEqual(graph.to_dict()["nodes"], [])
        self.assertTrue(all(node.owner is None for node in (*first.nodes.values(), *second.nodes.values())))

    def test_component_with_disconnected_cycle_rolls_back_parent_assembly(self):
        a, b, dangling, cycle = Node(), Node(), Node(), Node()
        component = Component(
            "invalid", nodes={"a": a, "b": b, "dangling": dangling, "cycle": cycle},
            relations=[(a, b), (dangling, cycle), (cycle, dangling)], start=a, end=b,
        )
        graph = self.graph()
        with self.assertRaises(GraphValidationError):
            graph.involve(nodes=[component], relations=[], start=[component], end=[component])
        self.assertEqual(graph.to_dict()["nodes"], [])
        for node in component.nodes.values():
            self.assertIsNone(node.owner)
            self.assertIsNone(node.name)

    def test_parent_permissions_and_tool_budget_apply_to_component_tools(self):
        called = []

        class Validate(Tool):
            def process(self, info):
                called.append(info.text)
                return info

        tool = Validate(required_permissions={"validate_title"})
        component = Component("prepare", nodes={"check": tool}, relations=[], start=tool, end=tool)
        for grant in ({}, {"allowed_tools": {"Validate"}}):
            with self.subTest(grant=grant):
                denied = self.graph(**grant)
                with self.assertRaises(PermissionDeniedError):
                    denied.involve(nodes=[component], relations=[], start=[component], end=[component])
                self.assertIsNone(tool.owner)
                self.assertEqual(denied.to_dict()["nodes"], [])

        graph = self.graph(allowed_tools={"Validate"}, allowed_permissions={"validate_title"})
        graph.involve(nodes=[component], relations=[], start=[component], end=[component])
        with self.assertRaises(ExecutionLimitError) as raised:
            graph.run([Info("draft")], max_tool_calls=0)
        failed = tool.logs(run_id=raised.exception.run_id, event_type="NodeFailed")[0]
        self.assertEqual(failed["data"]["reason"], "max_tool_calls")
        self.assertEqual(called, [])
        self.assertEqual(graph.run([Info("draft")], max_tool_calls=1)[0].text, "draft")
        self.assertEqual(called, ["draft"])

    def test_component_model_requests_share_parent_allowance(self):
        requests = []

        async def handler(request):
            requests.append(request)
            return httpx.Response(200, json=response())

        upstream, a, b = Node(), Node(), Node()
        component = Component(
            "process", nodes={"extract": a, "validate": b}, relations=[(a, b)], start=a, end=b,
        )
        graph = self.api_graph()
        graph.involve(
            nodes=[upstream, component], relations=[(upstream, component)],
            start=[upstream], end=[component],
        )
        with self.transport(handler), self.assertRaises(ExecutionLimitError) as raised:
            graph.run([Info("draft")], max_model_requests=2)
        self.assertEqual(len(requests), 2)
        run_id = raised.exception.run_id
        rejected = b.logs(run_id=run_id, event_type="NodeFailed")[0]
        self.assertEqual(rejected["data"]["reason"], "max_model_requests")
        failed = graph.logs(run_id=run_id, event_type="GraphRunFailed")[0]
        self.assertEqual(failed["data"]["model_requests"], 2)
        self.assertEqual(graph.logs(run_id=run_id, event_type="InfoPublished"), [])
        started = graph.logs(run_id=run_id, category="model", event_type="ModelRequestStarted")
        self.assertEqual([event["node_id"] for event in started], [upstream.id, a.id])

    def test_component_and_subgraph_can_contain_a_hub_port_path(self):
        async def handler(request):
            return httpx.Response(200, json=response('{"out_0":"draft"}'))

        for child_type in ("component", "subgraph"):
            with self.subTest(child_type=child_type):
                entry, exit_node = Echo(), Echo()
                hub = HubNode(input_count=1, output_count=1, input_keys=["text"], rules=["extract the title"])
                relations = [(entry, hub.inputs["text"]), (hub.outputs[0], exit_node)]
                if child_type == "component":
                    child = Component(
                        "select", nodes={"inbox": entry, "hub": hub, "outbox": exit_node},
                        relations=relations, start=entry, end=exit_node,
                    )
                else:
                    child = self.graph(name="select")
                    child.involve(nodes=[entry, hub, exit_node], relations=relations, start=[entry], end=[exit_node])
                graph = self.api_graph()
                graph.involve(nodes=[child], relations=[], start=[child], end=[child])
                with self.transport(handler):
                    output = graph.run([Info("input")], max_steps=3, max_model_requests=1)[0]
                self.assertEqual(output.text, "draft")
                self.assertEqual(graph.relations[hub.name][exit_node.name][0]["output_port"], 0)

    def test_cancelling_parent_stops_component_and_downstream(self):
        async def scenario():
            entered, cancelled = asyncio.Event(), asyncio.Event()
            downstream = []

            class Wait(Node):
                async def process(self, info):
                    entered.set()
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        cancelled.set()
                        return Info("late")

            class Record(Node):
                def process(self, info):
                    downstream.append(info.text)
                    return info

            wait, record = Wait(timeout=5), Record()
            component = Component("slow", nodes={"wait": wait}, relations=[], start=wait, end=wait)
            graph = self.graph()
            graph.involve(
                nodes=[component, record], relations=[(component, record)],
                start=[component], end=[record],
            )
            task = asyncio.create_task(graph.arun([Info("draft")]))
            try:
                await asyncio.wait_for(entered.wait(), timeout=2)
                with self.assertRaises(GraphValidationError):
                    wait.timeout = 3
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            self.assertTrue(cancelled.is_set())
            self.assertEqual(downstream, [])
            self.assertEqual(graph.logs(event_type="InfoPublished"), [])
            self.assertEqual(len(graph.logs(event_type="GraphRunCancelled")), 1)
            self.assertFalse(graph._cleanups)

        asyncio.run(scenario())
