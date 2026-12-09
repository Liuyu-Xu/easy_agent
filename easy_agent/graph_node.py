"""Freeze a graph as a port declaration and expand it into the root plan."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, replace
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Mapping
from uuid import NAMESPACE_URL, uuid5
from weakref import ref

from ._definition import DEFINITION_LOCK
from ._plan import _Edge, _NodePlan, _Slot, _Topology, _topological_order
from .config import _ACCOUNT_FIELDS, _normalize_name_set, _validate_int
from .errors import GraphValidationError, PermissionDeniedError, UnsupportedFeatureError, _safe_error
from .hub import _Ports, _keys
from .node import Node, _NO_DEFAULT
from .tools import Tool

if TYPE_CHECKING:
    from .graph import Graph
    from .run_store import RunStore


class GraphNode(Node):
    """A frozen graph registered, connected and queried as one node."""

    _managed = frozenset({
        "_graph", "_body", "_input_keys", "_output_ports",
        "input_keys", "output_keys", "input_count", "output_count", "inputs", "outputs",
        "env_file", "model", "provider", "base_url", "api_key_env", "temperature",
        "max_output_tokens", "input_token_budget", "timeout", "max_attempts", "retry",
        "prompt", "role", "tools", "required_permissions", "replay_safe", "process",
        "input_schema", "output_schema", "max_parallelism",
    })
    _declaration_fields = Node._declaration_fields | _managed

    def __init__(self, *, _graph: Graph, _body: _Topology, _input_keys: tuple[str, ...],
                 _output_keys: tuple[str, ...], name: str | None) -> None:
        super().__init__(name=name)
        object.__setattr__(self, "_graph", _graph)
        object.__setattr__(self, "_body", _body)
        object.__setattr__(self, "_input_keys", _input_keys)
        object.__setattr__(self, "_output_ports", _output_keys)

    def __setattr__(self, name, value):
        if name in self._managed and not getattr(self, "_initializing", True):
            raise AttributeError("GraphNode 通道及内部配置由源图声明")
        super().__setattr__(name, value)

    @property
    def input_keys(self) -> tuple[str, ...]:
        return self._input_keys

    @property
    def output_keys(self) -> tuple[str, ...]:
        return self._output_ports

    @property
    def input_count(self) -> int:
        return len(self.input_keys)

    @property
    def output_count(self) -> int:
        return len(self.output_keys)

    @property
    def _single_channel(self) -> bool:
        return self.input_count == self.output_count == 1

    @property
    def inputs(self) -> _Ports:
        return _Ports(self, "input")

    @property
    def outputs(self) -> _Ports:
        return _Ports(self, "output")

    def logs(self, *, run_id: str | None = None, store: RunStore | None = None,
             category: str | None = "node", node_execution_id: str | None = None,
             event_type: str | None = None, offset: int = 0, limit: int = 100) -> list[dict[str, Any]]:
        with DEFINITION_LOCK:
            owner = self._require_owner()
            while owner._graph_node_ref is not None:
                wrapper = owner._graph_node_ref()
                if wrapper is None or wrapper.owner is None:
                    break
                owner = wrapper.owner
        return owner.logs(
            run_id=run_id, node=self, category=category, node_execution_id=node_execution_id,
            event_type=event_type, offset=offset, limit=limit, store=store,
        )


def _channel_keys(graph: Graph, slots: tuple[_Slot, ...]) -> tuple[str, ...]:
    nodes = [graph._nodes_by_id[slot.node_id] for slot in slots]
    names = [node.name if slot.port is None else f"out_{slot.port}" if isinstance(slot.port, int)
             else slot.port for node, slot in zip(nodes, slots)]
    counts = Counter(names)
    return tuple(f"{node.name}.{name}" if slot.port is not None and counts[name] > 1 else name
                 for node, slot, name in zip(nodes, slots, names))


def _exposed_keys(direction, inferred, count, keys):
    if count is not None:
        _validate_int(f"{direction}_count", count)
        if count != len(inferred):
            raise ValueError(f"{direction}_count 与自动识别的通道数量不一致")
    if isinstance(keys, tuple):
        keys = list(keys)
    names = _keys(f"{direction}_keys", list(inferred) if keys is None else keys)
    if len(names) != len(inferred):
        raise ValueError(f"{direction}_keys 与自动识别的通道数量不一致")
    return names


def iter_leaf_declarations(graph: Graph):
    pending = list(reversed(graph._nodes.values()))
    while pending:
        node = pending.pop()
        if isinstance(node, GraphNode):
            pending.extend(reversed(node._graph._nodes.values()))
        else:
            yield node


def _restrict(outer, inner):
    if outer is None:
        return inner
    return outer if inner is None else outer & inner


def check_scope_admission(node: Node, path: str, tools, permissions) -> None:
    if tools is None and permissions is None:
        return
    if permissions is not None and not node.required_permissions <= permissions:
        raise _safe_error(PermissionDeniedError, f"子图节点 {path} 请求了子图未授权权限")
    for tool in (node, *node.tools) if isinstance(node, Tool) else node.tools:
        name = tool.tool_name if isinstance(tool, Tool) else getattr(tool, "__name__", None)
        if tools is not None and name not in tools:
            raise _safe_error(PermissionDeniedError, f"子图节点 {path} 使用了子图未授权工具：{name}")
        if permissions is not None and not _normalize_name_set(
            "required_permissions", getattr(tool, "required_permissions", None),
        ) <= permissions:
            raise _safe_error(PermissionDeniedError, f"子图节点 {path} 的工具请求了子图未授权权限")


def build_graph_node(graph: Graph, name=None, *, input_count=None, output_count=None,
                     input_keys=None, output_keys=None) -> GraphNode:
    with DEFINITION_LOCK:
        graph._require_root()
        graph._check_definition_access()
        if graph._edit_depth or graph._active_runs or graph._cleanups:
            raise _safe_error(GraphValidationError, "只能转换空闲且未在编辑的 Graph")
        if graph._execution not in {"sequential", "async"}:
            raise _safe_error(UnsupportedFeatureError, "Graph.as_node 仅支持 sequential 和 async")
        body = graph._compile_local_topology()
        expanded = graph._compile_topology()
        if body.has_cycle and graph._max_steps is None:
            raise _safe_error(GraphValidationError, "包含循环的子图必须显式设置 graph.max_steps")
        inferred_inputs = _channel_keys(graph, body.start_slots)
        if body.end_slots is None:
            terminals = tuple(node for node in body.nodes.values() if not node.targets or None in node.targets)
            inferred_outputs = (terminals[0].name,) if len(terminals) == 1 and not terminals[0].targets else ("output",)
        else:
            inferred_outputs = _channel_keys(graph, body.end_slots)
        inputs = _exposed_keys("input", inferred_inputs, input_count, input_keys)
        outputs = _exposed_keys("output", inferred_outputs, output_count, output_keys)
        if (len(inputs) != 1 or len(outputs) != 1) and (expanded.routed or expanded.contains_cycle):
            raise _safe_error(UnsupportedFeatureError, "多通道 GraphNode 仅支持固定无条件 DAG")
        for node_id, node in expanded.declarations.items():
            scope = expanded.scopes.get(node_id)
            check_scope_admission(
                node, expanded.nodes[node_id].name,
                _restrict(graph._declared_allowed_tools, scope.allowed_tools if scope else None),
                _restrict(graph._declared_allowed_permissions, scope.allowed_permissions if scope else None),
            )
        wrapper = GraphNode(_graph=graph, _body=body, _input_keys=inputs, _output_keys=outputs,
                            name=graph._workflow_name if name is None else name)
        object.__setattr__(graph, "_graph_node_ref", ref(wrapper))
        object.__setattr__(graph, "_attached", True)
        return wrapper


@dataclass(frozen=True)
class _NodeScope:
    path: str
    defaults: Mapping[str, Any]
    env_file: Path | None
    explicit_key: bool
    account_keys: frozenset[str] | None
    allowed_tools: frozenset[str] | None = None
    allowed_permissions: frozenset[str] | None = None
    explicit_timeout: bool = False

    def merge(self, child: Graph, path: str) -> _NodeScope:
        explicit = child._explicit_defaults
        defaults = dict(self.defaults)
        account_keys = self.account_keys
        if child._env_file is not None:
            defaults.update(dict.fromkeys(_ACCOUNT_FIELDS))
            account_keys = explicit & _ACCOUNT_FIELDS
        elif account_keys is not None:
            account_keys = account_keys | (explicit & _ACCOUNT_FIELDS)
        defaults.update({key: child._graph_defaults[key] for key in explicit})
        return _NodeScope(
            path, MappingProxyType(defaults),
            child._env_file if child._env_file is not None else self.env_file,
            child._api_key_env_explicit or (child._env_file is None and self.explicit_key),
            account_keys,
            _restrict(self.allowed_tools, child._declared_allowed_tools),
            _restrict(self.allowed_permissions, child._declared_allowed_permissions),
            explicit_timeout=self.explicit_timeout or "timeout" in explicit,
        )


def _relay(node_id: str, name: str) -> _NodePlan:
    return _NodePlan(
        node_id=node_id, name=name, outgoing=(), route_rule=None, receive_rule=None,
        effective_config=MappingProxyType({}), input_schema=None, output_schema=None,
        max_parallelism=None, process=None, tools=(), is_tool=False, deliveries=(),
        hub_contract=None, relay=True,
    )


def expand_graph_nodes(root: Graph, topology: _Topology) -> _Topology:
    """Splice each validated scope into the plan with transparent port deliveries."""
    if not any(isinstance(node, GraphNode) for node in root._nodes.values()):
        return topology
    nodes, declarations, scopes, groups = {}, {}, {}, {}
    paths = set()
    has_multi = False
    identity = root._workflow_name if root._revision is not None else root.id

    def register(plan):
        if plan.node_id in nodes:
            raise _safe_error(GraphValidationError, f"展开后的节点 ID 重复：{plan.name}")
        nodes[plan.node_id] = plan

    def visit(graph, local, scope, returns=None):
        nonlocal has_multi
        prefix = scope.path + "." if scope.path else ""
        own_paths = {node_id: prefix + node.name for node_id, node in local.nodes.items()}
        ids = {node_id: uuid5(NAMESPACE_URL, f"easy-agent:{identity}.{path}").hex if prefix else node_id
               for node_id, path in own_paths.items()}
        inputs, outputs, leaves = {}, {}, []
        for node_id, declared in graph._nodes_by_id.items():
            path = own_paths[node_id]
            if path in paths:
                raise _safe_error(GraphValidationError, f"展开后的节点路径重复：{path}")
            paths.add(path)
            if not isinstance(declared, GraphNode):
                continue
            has_multi |= not declared._single_channel
            input_ids = tuple(uuid5(NAMESPACE_URL, f"easy-agent:{identity}.{path}:input:{i}").hex
                              for i in range(declared.input_count))
            output_ids = (ids[node_id],) if declared.output_count == 1 else tuple(
                uuid5(NAMESPACE_URL, f"easy-agent:{identity}.{path}:output:{i}").hex
                for i in range(declared.output_count)
            )
            inputs[node_id] = dict(zip(declared.input_keys, input_ids))
            outputs[node_id] = dict(zip(declared.output_keys, output_ids))
            if declared._single_channel:
                inputs[node_id][None], outputs[node_id][None] = input_ids[0], output_ids[0]
            children, _, child_leaves = visit(
                declared._graph, declared._body, scope.merge(declared._graph, path), output_ids,
            )
            groups[declared] = frozenset(child_leaves)
            leaves.extend(child_leaves)
            for entry_id, target in zip(input_ids, children):
                relay = _relay(entry_id, path)
                register(relay._replace(
                    outgoing=(target.node_id,), deliveries=(_Edge(entry_id, target.node_id, input=target.port),),
                    skip_deliveries=tuple(_Edge(entry_id, output_id) for output_id in output_ids),
                ))
            for output_id in output_ids:
                register(_relay(output_id, path))

        def slot(endpoint, ports):
            if endpoint.node_id in ports:
                return _Slot(ports[endpoint.node_id][endpoint.port])
            return _Slot(ids[endpoint.node_id], endpoint.port)

        join_ports = {(edge.source, edge.target): edge.output for node in local.nodes.values()
                      for edge in node.deliveries if edge.source in outputs and edge.input is None}

        def remap_join(join, node):
            if join is None or node.hub_contract is not None:
                return join
            return replace(join, sources=tuple(
                (slot(_Slot(token, join_ports.get((token, node.node_id))), outputs).node_id, label)
                for token, label in join.sources
            ))

        entry_slots = tuple(slot(endpoint, inputs) for endpoint in local.start_slots)
        end_slots = None if local.end_slots is None else tuple(slot(endpoint, outputs) for endpoint in local.end_slots)
        forwarding = {}
        implicit_exit = None
        if returns is not None:
            if end_slots is None:
                implicit_exit = returns[0]
            else:
                for endpoint, target_id in zip(end_slots, returns):
                    forwarding.setdefault(endpoint.node_id, []).append(_Edge(endpoint.node_id, target_id, endpoint.port))

        for node_id, original in local.nodes.items():
            mapped_id, name = ids[node_id], own_paths[node_id]
            composite = node_id in inputs
            deliveries = {}
            for edge in original.deliveries:
                source = slot(_Slot(node_id, edge.output), outputs)
                target = slot(_Slot(edge.target, edge.input), inputs)
                deliveries.setdefault(source.node_id, []).append(
                    _Edge(source.node_id, target.node_id, source.port, target.port)
                )
            rule = original.route_rule
            if rule is not None:
                def target_id(target):
                    return implicit_exit if target is None else slot(_Slot(target), inputs).node_id

                rule = replace(rule, cases=tuple((value, target_id(target)) for value, target in rule.cases),
                               default_target_id=_NO_DEFAULT if rule.default_target_id is _NO_DEFAULT
                               else target_id(rule.default_target_id))
            join = remap_join(original.join, original)
            if composite and join is not None:
                # A plain receive waits at the wrapper input. Its source labels
                # remain local even though deliveries carry expanded IDs.
                entry_id = inputs[node_id][None]
                nodes[entry_id] = nodes[entry_id]._replace(join=join)
            physical = tuple(dict.fromkeys(outputs[node_id].values())) if composite else (mapped_id,)
            for out_id in physical:
                edges = (*deliveries.get(out_id, ()), *forwarding.get(out_id, ()))
                if implicit_exit is not None and not original.targets and not edges:
                    edges = (_Edge(out_id, implicit_exit),)
                plan = nodes[out_id] if composite else original
                plan = plan._replace(
                    node_id=out_id, name=name, outgoing=tuple(dict.fromkeys(edge.target for edge in edges)),
                    deliveries=edges, route_rule=rule, join=None if composite else join,
                    propagate_skips=local.conditional,
                )
                if composite:
                    nodes[out_id] = plan
                else:
                    register(plan._replace(declaration_id=node_id if mapped_id != node_id else None))
                    declarations[out_id] = graph._nodes_by_id[node_id]
                    leaves.append(out_id)
                    if prefix:
                        scopes[out_id] = scope
        return entry_slots, end_slots, leaves

    starts, ends, _ = visit(root, topology, _NodeScope(
        "", root._graph_defaults, root._env_file, root._api_key_env_explicit, None,
    ))
    successors = {node_id: tuple(target for target in plan.targets if target is not None)
                  for node_id, plan in nodes.items()}
    order = _topological_order(successors)
    contains_cycle = len(order) != len(nodes)
    routed = any(node.route_rule is not None for node in nodes.values())
    if has_multi and (routed or contains_cycle):
        raise _safe_error(UnsupportedFeatureError, "多通道 GraphNode 仅支持固定无条件 DAG")
    if contains_cycle:
        for component in root._cycle_components({node_id: plan.targets for node_id, plan in nodes.items()}):
            for node_id in component:
                plan = nodes[node_id]
                if len(plan.outgoing) > 1 or plan.join is not None:
                    raise _safe_error(UnsupportedFeatureError, "组合后循环只支持单路径，不能重复运行端口汇合")
    priority = None
    if root._schedule == "critical_path":
        if contains_cycle:
            raise _safe_error(UnsupportedFeatureError, "critical_path 适用于无环图")
        ranks = {}
        for node_id in reversed(order):
            ranks[node_id] = int(not nodes[node_id].relay) + max(
                (ranks[target] for target in successors[node_id]), default=0,
            )
        priority = MappingProxyType(ranks)
    return _Topology(
        MappingProxyType(nodes), tuple(dict.fromkeys(slot.node_id for slot in starts)),
        topology.conditional, topology.has_cycle, priority, starts, ends, MappingProxyType(declarations),
        routed, MappingProxyType(scopes), MappingProxyType(groups), contains_cycle,
    )


def export_graph_node(node: GraphNode) -> dict[str, Any]:
    source = node._graph
    definition = source._export_definition()
    del definition["graph"]["id"], definition["graph"]["log_dir"]
    for declaration in definition["nodes"]:
        del declaration["id"]
    return {
        "input_keys": list(node.input_keys), "output_keys": list(node.output_keys),
        "workflow": source._workflow_name, "revision": source._revision,
        "env_file": str(source._env_file) if source._env_file is not None else None,
        "explicit_defaults": sorted(source._explicit_defaults),
        "explicit_allowed_tools": source._declared_allowed_tools is not None,
        "explicit_allowed_permissions": source._declared_allowed_permissions is not None,
        "legacy_subgraph_revisions": dict(source._subgraph_revisions),
        "definition": definition,
    }
