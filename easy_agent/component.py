"""A named, single-input and single-output assembly for a parent Graph."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING

from .errors import GraphValidationError, OwnershipError, UnsupportedFeatureError, _safe_error
from .hub import HubNode, _Port
from .node import Node, _NO_DEFAULT

if TYPE_CHECKING:
    from .graph import Graph


@dataclass(frozen=True, eq=False, init=False)
class Component:
    """Group fresh nodes so a parent can wire them by a single Info boundary."""

    name: str
    nodes: Mapping[str, Node] = field(repr=False)
    relations: tuple[tuple[Node | _Port, Node | _Port], ...] = field(repr=False)
    start: Node = field(repr=False)
    end: Node = field(repr=False)

    def __init__(
        self,
        name: str,
        *,
        nodes: Mapping[str, Node],
        relations: Sequence[tuple[Node | _Port, Node | _Port]],
        start: Node,
        end: Node,
    ) -> None:
        if not isinstance(name, str) or not name.isidentifier() or name.startswith("_"):
            raise ValueError("组件名必须是公开标识符")
        if not isinstance(nodes, Mapping):
            raise TypeError("组件 nodes 必须是名称到 Node 的映射")
        members = dict(nodes)
        if not members or any(
            not isinstance(key, str) or not key.isidentifier() or not isinstance(node, Node)
            for key, node in members.items()
        ):
            raise _safe_error(GraphValidationError, "组件 nodes 必须包含以标识符命名的 Node")
        identities = {id(node) for node in members.values()}
        if len(identities) != len(members):
            raise _safe_error(OwnershipError, "组件不能重复包含同一个 Node 实例")
        if id(start) not in identities or id(end) not in identities:
            raise _safe_error(OwnershipError, "组件入口和出口必须属于自身的 nodes")
        if isinstance(start, HubNode) or isinstance(end, HubNode):
            raise _safe_error(GraphValidationError, "组件入口和出口必须使用普通 Info 节点")
        if not isinstance(relations, Sequence) or isinstance(relations, (str, bytes)):
            raise TypeError("组件 relations 必须是关系序列")
        edges = tuple(relations)
        roots, leaves = identities.copy(), identities.copy()
        for pair in edges:
            if not isinstance(pair, tuple) or len(pair) != 2:
                raise TypeError("组件 relations 每项必须是 (source, target) 二元组")
            source, target = pair
            source_id = id(source.node if isinstance(source, _Port) else source)
            target_id = id(target.node if isinstance(target, _Port) else target)
            if source_id not in identities or target_id not in identities:
                raise _safe_error(OwnershipError, "组件内部关系两端必须属于自身的 nodes")
            roots.discard(target_id)
            leaves.discard(source_id)
        if roots != {id(start)} or leaves != {id(end)}:
            raise _safe_error(GraphValidationError, "组件必须有唯一的入口和出口")

        object.__setattr__(self, "name", name)
        object.__setattr__(self, "nodes", MappingProxyType(members))
        object.__setattr__(self, "relations", edges)
        object.__setattr__(self, "start", start)
        object.__setattr__(self, "end", end)


@dataclass(frozen=True)
class _Subgraph:
    nodes: Mapping[str, Node]
    relations: list[tuple[Node | _Port, Node | _Port]]
    start: Node
    end: Node
    routes: dict[Node, dict]
    receives: dict[Node, list[Node]]


def _subgraph(graph: Graph) -> _Subgraph:
    graph._ensure_definition_mutable()
    if graph._edit_depth:
        raise _safe_error(GraphValidationError, "编辑中的图不能作为子图装配")
    if any(slot.port is not None for slot in (*(graph._start_slots or ()), *(graph._end_slots or ()))):
        raise _safe_error(UnsupportedFeatureError, "端口边界通过 Graph.as_node() 装配")
    nodes = graph._nodes_by_id
    roots, leaves = set(nodes), set(nodes)
    relations, routes, receives = [], {}, {}

    def connect(source: Node, target_id: str) -> Node:
        if target_id not in nodes:
            raise _safe_error(GraphValidationError, "子图包含未注册的端点")
        leaves.discard(source.id)
        roots.discard(target_id)
        return nodes[target_id]

    for source in nodes.values():
        relations.extend((source, connect(source, target)) for target in source._outgoing)
        rule = source._route_rule
        if rule is not None:
            if any(target is None for _, target in rule.cases) or rule.default_target_id is None:
                raise _safe_error(UnsupportedFeatureError, "子图路由须汇入显式出口，不能指向 Graph.END")
            cases = {value: connect(source, target) for value, target in rule.cases}
            options = {"field": rule.field, "cases": cases}
            if rule.default_target_id is not _NO_DEFAULT:
                options["default"] = connect(source, rule.default_target_id)
            routes[source] = options
        if source._receive_rule is not None:
            sources = source._receive_rule.source_ids
            if any(node_id not in nodes for node_id in sources):
                raise _safe_error(GraphValidationError, "子图的接收来源必须属于子图")
            receives[source] = [nodes[node_id] for node_id in sources]
    for edge in graph._port_edges:
        source = nodes.get(edge.source)
        if source is None:
            raise _safe_error(GraphValidationError, "子图包含未注册的输出端点")
        target = connect(source, edge.target)
        relations.append((
            source if edge.output is None else _Port(source, "output", edge.output),
            target if edge.input is None else _Port(target, "input", edge.input),
        ))
    if (len(roots) != 1 or len(leaves) != 1
            or (graph._start_ids is not None and roots != set(graph._start_ids))
            or (graph._end_ids is not None and leaves != set(graph._end_ids))):
        raise _safe_error(GraphValidationError, "子图须有唯一入口和出口")
    start, end = nodes[next(iter(roots))], nodes[next(iter(leaves))]
    return _Subgraph(graph._nodes, relations, start, end, routes, receives)
