"""Graph ownership, editing, assembly and declaration export."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from hashlib import sha256
import inspect
from types import MappingProxyType
from typing import Any, TYPE_CHECKING
from uuid import NAMESPACE_URL, uuid4, uuid5

from .component import Component, _subgraph
from .config import _UNSET, _validate_int
from .errors import GraphValidationError, OwnershipError, UnsupportedFeatureError, _safe_error
from .graph_node import GraphNode, export_graph_node, iter_leaf_declarations
from .hub import HubNode, _Port
from .map_node import MapNode
from .node import Node, _NO_DEFAULT, _ReceiveRule, _RouteRule, _route_value_type
from .tools import Tool
from ._definition import DEFINITION_LOCK, definition_locked, definition_view, editor_identity
from ._plan import _Edge, _EndRef, _Slot

if TYPE_CHECKING:
    from .graph import Graph


def _remap_ids(ids: Iterable[str], old_id: str, new_id: str) -> list[str]:
    return [new_id if item == old_id else item for item in ids]


def _remap_route(rule: _RouteRule, old_id: str, new_id: str) -> _RouteRule:
    return replace(
        rule,
        cases=tuple((value, new_id if target == old_id else target) for value, target in rule.cases),
        default_target_id=new_id if rule.default_target_id == old_id else rule.default_target_id,
    )


def _remap_receive(rule: _ReceiveRule, old_id: str, new_id: str) -> _ReceiveRule:
    return replace(rule, source_ids=tuple(_remap_ids(rule.source_ids, old_id, new_id)))


def _map_routes(
    routes: Mapping[Any, Mapping[str, Any]] | None,
    entries: Mapping[int, Node],
    exits: Mapping[int, Node],
) -> dict[Node, dict[str, Any]]:
    if routes is None:
        return {}
    if not isinstance(routes, Mapping):
        raise TypeError("routes 必须是来源到路由声明的映射")
    mapped = {}
    for source, rule in routes.items():
        if not isinstance(rule, Mapping) or set(rule) not in ({"field", "cases"}, {"field", "cases", "default"}):
            raise TypeError("路由必须提供 field、cases，可选 default")
        if not isinstance(rule["cases"], Mapping):
            raise TypeError("路由 cases 必须是映射")
        _route_value_type(rule["field"], rule["cases"])
        try:
            options = {
                "field": rule["field"],
                "cases": {label: entries[id(target)] for label, target in rule["cases"].items()},
            }
            if "default" in rule:
                options["default"] = entries[id(rule["default"])]
            mapped[exits[id(source)]] = options
        except KeyError:
            raise _safe_error(OwnershipError, "条件关系两端必须属于 nodes") from None
    return mapped


class _GraphDefinitionMixin:
    @definition_locked
    def __setattr__(self, name: str, value: Any) -> None:
        if name.startswith("_"):
            object.__setattr__(self, name, value)
            return
        self._ensure_definition_mutable()
        if name == "entry":
            raise AttributeError("entry 已移除；请使用 start 和 end 节点列表")
        if name in {"start", "end"}:
            self._set_boundary(name, value)
            return
        if name == "max_steps":
            self._set_max_steps(value)
            return
        descriptor = inspect.getattr_static(type(self), name, _UNSET)
        if isinstance(descriptor, property) and descriptor.fset is None:
            raise AttributeError(f"property '{name}' has no setter")
        if descriptor is not _UNSET:
            raise _safe_error(OwnershipError, f"Graph.{name} 是保留属性，不能被实例属性或节点覆盖")
        if isinstance(value, Node):
            self._register_node(name, value)
            object.__setattr__(self, name, value)
            return
        if name in self._nodes:
            self._remove_registration(name)
        object.__setattr__(self, name, value)

    @definition_locked
    def __delattr__(self, name: str) -> None:
        if not name.startswith("_"):
            self._ensure_definition_mutable()
        if name in self._nodes:
            self._remove_registration(name)
        object.__delattr__(self, name)

    def _check_definition_access(self) -> None:
        if self._edit_depth and self._edit_owner != editor_identity():
            raise _safe_error(GraphValidationError, "Graph 正由另一执行上下文编辑")
        for tool in self._tool_declarations():
            editor = tool._definition_editor
            if editor is not None and editor != (self.id, editor_identity()):
                raise _safe_error(GraphValidationError, "共享工具声明正由另一事务编辑")

    def _ensure_definition_mutable(self) -> None:
        self._require_root()
        self._check_definition_access()
        if self._active_runs or self._cleanups:
            raise _safe_error(GraphValidationError,
                "Graph 正在运行；运行期间只能查询日志，不能修改图或节点定义"
            )
        self._invalidate_plan()

    def _invalidate_plan(self) -> None:
        self._plan_cache.clear()
        object.__setattr__(self, "_plan_cache_stamp", None)
        object.__setattr__(self, "_tool_declarations_cache", None)
        object.__setattr__(self, "_native_support_cache", None)
        object.__setattr__(self, "_plan_inputs", None)
        self._env_cache.clear()
        object.__setattr__(self, "_definition_generation", object())
        object.__setattr__(self, "_topology_cache", None)
        object.__setattr__(self, "_local_topology_cache", None)
        object.__setattr__(self, "_fingerprint_cache", None)
        object.__setattr__(self, "_definition_digest", None)

    @contextmanager
    def _run_scope(self):
        with DEFINITION_LOCK:
            self._require_root()
            if self._edit_depth:
                raise _safe_error(GraphValidationError, "Graph 正在编辑，不能开始运行")
            if self._cleanups:
                raise _safe_error(GraphValidationError, "Graph 仍有未退出的清理资源，不能开始新运行")
            tools = self._tool_declarations()
            if any(tool._definition_editor is not None for tool in tools):
                raise _safe_error(GraphValidationError, "共享工具仍在编辑事务中，不能开始运行")
            for tool in tools:
                object.__setattr__(tool, "_definition_leases", tool._definition_leases + 1)
            object.__setattr__(self, "_active_runs", self._active_runs + 1)
        try:
            yield
        finally:
            with DEFINITION_LOCK:
                object.__setattr__(self, "_active_runs", self._active_runs - 1)
                for tool in tools:
                    object.__setattr__(tool, "_definition_leases", tool._definition_leases - 1)

    def _require_root(self) -> None:
        if self._attached:
            raise _safe_error(OwnershipError, "子图已归属父图，请通过根 Graph 操作")

    def _tool_declarations(self) -> tuple[Tool, ...]:
        cached = self._tool_declarations_cache
        if cached is not None:
            return cached
        found: list[Tool] = []
        pending = list(iter_leaf_declarations(self))
        seen: set[int] = set()
        while pending:
            node = pending.pop()
            if id(node) in seen:
                continue
            seen.add(id(node))
            if isinstance(node, Tool):
                found.append(node)
            pending.extend(tool for tool in node.tools if isinstance(tool, Tool))
        result = tuple(found)
        # Shared, editable tools can change their dependencies outside this graph.
        if all(tool.owner is self or (tool.owner is not None and tool.owner._attached) for tool in result):
            object.__setattr__(self, "_tool_declarations_cache", result)
        return result

    @property
    def id(self) -> str:
        return self._graph_id

    @property
    def END(self) -> _EndRef:
        return self._end_ref

    @property
    @definition_view
    def start(self) -> list[Node | _Port] | None:
        return self._boundary_values(self._start_slots, "input")

    @property
    @definition_view
    def end(self) -> list[Node | _Port] | None:
        return self._boundary_values(self._end_slots, "output")

    @property
    def _start_ids(self) -> tuple[str, ...] | None:
        return None if self._start_slots is None else tuple(dict.fromkeys(slot.node_id for slot in self._start_slots))

    @property
    def _end_ids(self) -> tuple[str, ...] | None:
        return None if self._end_slots is None else tuple(dict.fromkeys(slot.node_id for slot in self._end_slots))

    def _boundary_values(self, slots, direction):
        if slots is None:
            return None
        return [self._nodes_by_id[slot.node_id] if slot.port is None else
                _Port(self._nodes_by_id[slot.node_id], direction, slot.port) for slot in slots]

    @property
    @definition_view
    def max_steps(self) -> int | None:
        return self._max_steps

    def _downstream_specs(self, node: Node) -> list[dict[str, Any]]:
        """Every outgoing relation of one node, in declaration order.

        A node declares either port edges, plain targets, or a route — never a
        mix — so the grouped view below cannot reorder like-for-like entries.
        """

        specs: list[dict[str, Any]] = [
            {
                "target_id": edge.target,
                "target_name": self._target_name(edge.target),
                "kind": "port",
                "output_port": edge.output,
                "input_port": edge.input,
            }
            for edge in self._port_edges
            if edge.source == node.id
        ]
        specs.extend(
            {
                "target_id": target_id,
                "target_name": self._target_name(target_id),
                "kind": "send",
            }
            for target_id in node._outgoing
        )
        rule = node._route_rule
        if rule is not None:
            specs.extend(
                {
                    "target_id": target_id,
                    "target_name": self._target_name(target_id),
                    "kind": "route",
                    "field": rule.field,
                    "case": value,
                }
                for value, target_id in rule.cases
            )
            if rule.default_target_id is not _NO_DEFAULT:
                specs.append(
                    {
                        "target_id": rule.default_target_id,
                        "target_name": self._target_name(rule.default_target_id),
                        "kind": "route_default",
                        "field": rule.field,
                    }
                )
        return specs

    @property
    @definition_view
    def relations(self) -> Mapping[str, Mapping[str, tuple[Mapping[str, Any], ...]]]:
        self._require_root()
        result: dict[str, Mapping[str, tuple[Mapping[str, Any], ...]]] = {}
        for source_name, source in self._nodes.items():
            grouped: dict[str, list[Mapping[str, Any]]] = {}
            for spec in self._downstream_specs(source):
                detail = {
                    key: spec[key]
                    for key in ("kind", "output_port", "input_port", "field", "case")
                    if key in spec
                }
                grouped.setdefault(spec["target_name"], []).append(
                    MappingProxyType(detail)
                )
            result[source_name] = MappingProxyType(
                {key: tuple(items) for key, items in grouped.items()}
            )
        return MappingProxyType(result)

    def _target_name(self, target_id: str | None) -> str:
        if target_id is None:
            return "__END__"
        target = self._nodes_by_id.get(target_id)
        return target.name if target is not None and target.name else f"<missing:{target_id}>"

    def _is_end(self, target: object) -> bool:
        return isinstance(target, _EndRef) and target.graph_id == self.id

    def _set_boundary(self, name: str, value: list[Node | _Port] | None) -> None:
        if value is None:
            object.__setattr__(self, f"_{name}_slots", None)
            return
        if not isinstance(value, list):
            raise TypeError(f"{name} 必须是节点或端口的列表")
        direction = "input" if name == "start" else "output"
        slots = []
        for entry in value:
            node = entry.node if isinstance(entry, _Port) else entry
            if not isinstance(node, Node) or node.owner is not self or self._nodes_by_id.get(node.id) is not node:
                raise _safe_error(OwnershipError, f"{name} 必须引用当前 Graph 中已注册的 Node")
            if isinstance(entry, _Port):
                if entry.direction != direction:
                    raise _safe_error(GraphValidationError, f"{name} 端口方向须为 {direction}")
                slots.append(_Slot(node.id, entry.key))
            else:
                slots.append(_Slot(node.id))
        if not slots or len(set(slots)) != len(slots):
            raise _safe_error(GraphValidationError, f"{name} 不能为空或包含重复节点或端口")
        object.__setattr__(self, f"_{name}_slots", tuple(slots))

    def _set_max_steps(self, value: int | None) -> None:
        if value is not None:
            _validate_int("max_steps", value)
        object.__setattr__(self, "_max_steps", value)

    def _register_node(self, name: str, node: Node) -> None:
        if not name or name.startswith("_"):
            raise _safe_error(OwnershipError, "节点属性名必须是公开的非空名称")
        if name == "entry" or inspect.getattr_static(type(self), name, _UNSET) is not _UNSET:
            raise _safe_error(OwnershipError, f"Graph.{name} 是保留属性，不能作为节点名称")
        old = self._nodes.get(name)
        if old is node:
            return
        node._check_binding(self, name)
        if old is not None and self._has_wiring(old):
            raise _safe_error(GraphValidationError,
                f"节点 {name} 存在连接或入口引用；请使用 "
                "graph.replace_node(..., migrate_edges=True)"
            )
        self._bind_node(name, node)
        if old is not None:
            self._nodes_by_id.pop(old.id, None)
        self._nodes[name] = node
        self._nodes_by_id[node.id] = node

    def _bind_node(self, name: str, node: Node) -> None:
        node._ensure_mutable()
        node_id = node.id
        if self._revision is not None:
            node_id = uuid5(NAMESPACE_URL, f"easy-agent:{self._workflow_name}.{name}").hex
        bound = self._nodes_by_id.get(node_id)
        if bound is not None and bound is not self._nodes.get(name):
            raise _safe_error(OwnershipError, "Graph 中的节点标识必须唯一")
        self._touch_nodes(node)
        object.__setattr__(node, "_node_id", node_id)
        node._bind(self, name)

    def _remove_registration(self, name: str) -> None:
        node = self._nodes[name]
        if self._edit_depth == 0:
            references = self._references_to(node.id, excluding=node.id)
            if references:
                raise _safe_error(GraphValidationError,
                    f"节点 {name} 仍被引用，不能删除：{references}"
                )
        self._nodes.pop(name)
        self._nodes_by_id.pop(node.id, None)
        for boundary in ("start", "end"):
            slots = getattr(self, f"_{boundary}_slots")
            if slots is not None:
                object.__setattr__(self, f"_{boundary}_slots", tuple(slot for slot in slots if slot.node_id != node.id))

    def _references_to(self, target_id: str, *, excluding: str | None = None) -> list[str]:
        references = [name for name in ("start", "end")
                      if target_id in (getattr(self, f"_{name}_ids") or ())]
        references.extend("端口连接" for edge in self._port_edges
                          if target_id in (edge.source, edge.target))
        for source_name, source in self._nodes.items():
            if source.id == excluding:
                continue
            if target_id in source._outgoing:
                references.append(f"{source_name}.send_to")
            if source._route_rule is not None:
                if any(item == target_id for _, item in source._route_rule.cases):
                    references.append(f"{source_name}.route")
                if source._route_rule.default_target_id == target_id:
                    references.append(f"{source_name}.route.default")
            if (
                source._receive_rule is not None
                and target_id in source._receive_rule.source_ids
            ):
                references.append(f"{source_name}.receive")
        return references

    def _has_wiring(self, node: Node) -> bool:
        return bool(
            node._outgoing or node._route_rule is not None or node._receive_rule is not None
            or self._references_to(node.id, excluding=node.id)
        )

    def _validate_edge_removal(self, source_id: str, target_id: str) -> None:
        if self._edit_depth:
            return
        target = self._nodes_by_id.get(target_id)
        if (
            target is not None
            and target._receive_rule is not None
            and source_id in target._receive_rule.source_ids
        ):
            source_name = self._target_name(source_id)
            target_name = self._target_name(target_id)
            raise _safe_error(GraphValidationError,
                f"不能删除 {source_name} -> {target_name}；目标 receive 仍依赖该连接"
            )

    @contextmanager
    def edit(self):
        """Atomically edit a graph definition and validate it on commit."""

        with DEFINITION_LOCK:
            self._ensure_definition_mutable()
            if self._edit_depth:
                raise _safe_error(GraphValidationError, "graph.edit() 不支持嵌套使用")
            snapshot = self._definition_snapshot()
            object.__setattr__(self, "_edit_journal", {})
            object.__setattr__(self, "_edit_owner", editor_identity())
            try:
                self._touch_nodes(*self._nodes.values())
            except BaseException:
                object.__setattr__(self, "_edit_journal", None)
                object.__setattr__(self, "_edit_owner", None)
                raise
            object.__setattr__(self, "_edit_depth", 1)
        try:
            yield self
            with DEFINITION_LOCK:
                self.validate()
        except BaseException:
            with DEFINITION_LOCK:
                self._restore_definition(snapshot)
                self._invalidate_plan()
            raise
        finally:
            with DEFINITION_LOCK:
                for node, _ in self._edit_journal.values():
                    object.__setattr__(node, "_definition_editor", None)
                object.__setattr__(self, "_edit_depth", 0)
                object.__setattr__(self, "_edit_journal", None)
                object.__setattr__(self, "_edit_owner", None)

    def involve(
        self,
        *,
        nodes: list[Node | Graph | Component] | Mapping[str, Node | Graph | Component],
        relations: list[tuple[Node | Graph | Component | _Port, Node | Graph | Component | _Port]],
        start: list[Node | Graph | Component | _Port],
        end: list[Node | Graph | Component | _Port],
        routes: Mapping[Any, Mapping[str, Any]] | None = None,
    ) -> None:
        """Assemble atomically; start/end order defines the input/output positions."""
        from .graph import Graph

        if not isinstance(nodes, (list, Mapping)) or any(not isinstance(value, list) for value in (relations, start, end)):
            raise TypeError("nodes 必须是列表或名称映射，relations、start 和 end 必须是列表")
        if isinstance(nodes, Mapping):
            named = tuple(nodes.items())
            if any(not isinstance(name, str) or not name.isidentifier() or name.startswith("_") for name, _ in named):
                raise ValueError("nodes 映射中的名称必须是公开标识符")
        else:
            named = tuple((None, member) for member in nodes)
        members = tuple(member for _, member in named)
        starts, ends = tuple(start), tuple(end)
        pairs = tuple(relations)
        if any(not isinstance(pair, tuple) or len(pair) != 2 for pair in pairs):
            raise TypeError("relations 每项必须是 (source, target) 二元组")
        with DEFINITION_LOCK:
            self._ensure_definition_mutable()
            if self._nodes or self._involved:
                raise _safe_error(GraphValidationError, "involve 仅用于空 Graph 的一次完整装配")
            if not members or any(not isinstance(member, (Node, Graph, Component)) for member in members):
                raise _safe_error(GraphValidationError, "nodes 必须包含 Node、Graph 或 Component")
            identities = {id(member) for member in members}
            if len(identities) != len(members):
                raise _safe_error(OwnershipError, "nodes 不能重复包含同一个节点或组件")
            for boundary in (starts, ends):
                if not boundary or len({id(node) for node in boundary}) != len(boundary):
                    raise _safe_error(GraphValidationError, "start 与 end 不能为空或包含重复节点")
                if any(id(item.node if isinstance(item, _Port) else item) not in identities for item in boundary):
                    raise _safe_error(OwnershipError, "start 与 end 必须属于 nodes")
            registrations, edges = [], []
            entries, exits, rules, receives, revisions = {}, {}, {}, {}, {}
            scopes, children = set(), []
            for position, (explicit_name, member) in enumerate(named, 1):
                if isinstance(member, Node):
                    automatic = f"node_{position}" if self._workflow_name is not None else f"node_{member.id}"
                    name = explicit_name or member.name or automatic
                    registrations.append((name, member))
                    entries[id(member)] = exits[id(member)] = member
                    continue
                if isinstance(member, Graph):
                    if member is self:
                        raise _safe_error(OwnershipError, "Graph 不能包含自身")
                    name = explicit_name or member._workflow_name or f"graph_{position}"
                    body = _subgraph(member)
                    rules.update(body.routes)
                    receives.update(body.receives)
                    children.append(member)
                    revisions[name] = member._revision
                    revisions.update({f"{name}.{key}": value for key, value in member._subgraph_revisions.items()})
                else:
                    name, body = explicit_name or member.name, member
                if name in scopes:
                    raise _safe_error(OwnershipError, "同层子图和组件的名称必须唯一")
                scopes.add(name)
                registrations.extend((f"{name}.{key}", node) for key, node in body.nodes.items())
                edges.extend(body.relations)
                entries[id(member)], exits[id(member)] = body.start, body.end
            for source, target in pairs:
                source_node = source.node if isinstance(source, _Port) else source
                target_node = target.node if isinstance(target, _Port) else target
                if id(source_node) not in identities or id(target_node) not in identities:
                    raise _safe_error(OwnershipError, "关系两端必须属于 nodes")
                edges.append((
                    source if isinstance(source, _Port) else exits[id(source)],
                    target if isinstance(target, _Port) else entries[id(target)],
                ))
            parent_routes = _map_routes(routes, entries, exits)
            if rules.keys() & parent_routes.keys():
                raise _safe_error(GraphValidationError, "子图内部路由与外部路由冲突")
            rules.update(parent_routes)
            self._assemble(
                registrations, edges,
                [item if isinstance(item, _Port) else entries[id(item)] for item in starts],
                [item if isinstance(item, _Port) else exits[id(item)] for item in ends],
                rules, children=children, receives=receives,
            )
            self._subgraph_revisions.update(revisions)

    @classmethod
    def chain(cls, *nodes, **options):
        """Build a linear graph in the supplied node order."""
        if not nodes:
            raise ValueError("chain 至少需要一个节点或组件")
        graph = cls(**options)
        graph.involve(nodes=list(nodes), relations=list(zip(nodes, nodes[1:])),
                      start=[nodes[0]], end=[nodes[-1]])
        return graph

    def _assemble(
        self, registrations: list[tuple[str, Node]],
        edges: list[tuple[Node | _Port, Node | _Port]],
        start: list[Node | _Port], end: list[Node | _Port], routes: Mapping[Node, Mapping[str, Any]],
        *, children: list[Graph], receives: Mapping[Node, list[Node]],
    ) -> None:
        owners = {id(child) for child in children}
        if (len({id(node) for _, node in registrations}) != len(registrations)
                or len({name for name, _ in registrations}) != len(registrations)):
            raise _safe_error(OwnershipError, "装配的节点实例和名称必须唯一")
        for _, node in registrations:
            if id(node.owner) in owners:
                continue
            if node._owner_identity is not None:
                raise _safe_error(OwnershipError, "involve 节点必须尚未注册到 Graph")
            if node._outgoing or node._route_rule is not None or node._receive_rule is not None:
                raise _safe_error(GraphValidationError, "involve 不接收已有连线、route 或 receive 的节点")
        with self.edit():
            self._touch_nodes(*(node for _, node in registrations), owners=owners)
            for name, node in registrations:
                if id(node.owner) in owners:
                    object.__setattr__(node, "_owner_identity", None)
                    object.__setattr__(node, "_owner_ref", None)
                    object.__setattr__(node, "_outgoing", [])
                    object.__setattr__(node, "_route_rule", None)
                    object.__setattr__(node, "_receive_rule", None)
                    if self._revision is None:
                        object.__setattr__(node, "_node_id", uuid4().hex)
                self._register_node(name, node)
            seen, port_edges = set(), []
            for source, target in edges:
                source_node = source.node if isinstance(source, _Port) else source
                target_node = target.node if isinstance(target, _Port) else target
                if (isinstance(source, HubNode) or isinstance(target, HubNode)
                        or (isinstance(source, _Port) and source.direction != "output")
                        or (isinstance(target, _Port) and target.direction != "input")):
                    raise _safe_error(GraphValidationError, "端口关系必须按输出端到输入端连接，Hub 不能省略端口")
                if ((isinstance(source_node, GraphNode) and not source_node._single_channel and not isinstance(source, _Port))
                        or (isinstance(target_node, GraphNode) and not target_node._single_channel and not isinstance(target, _Port))):
                    raise _safe_error(GraphValidationError, "多通道 GraphNode 关系必须显式指定端口")
                edge = _Edge(source_node.id, target_node.id,
                             source.key if isinstance(source, _Port) else None,
                             target.key if isinstance(target, _Port) else None)
                if edge in seen:
                    raise _safe_error(GraphValidationError, "relations 不能包含重复边")
                seen.add(edge)
                if isinstance(source, _Port) or isinstance(target, _Port):
                    port_edges.append(edge)
                else:
                    source_node.send_to(target_node)
            object.__setattr__(self, "_port_edges", tuple(port_edges))
            for source, options in routes.items():
                source.route(**options)
            for target, sources in receives.items():
                target.receive(mode="all", sources=sources)
            if children:
                self._nested_joins = True
            self.start = start
            self.end = end
        object.__setattr__(self, "_involved", True)
        for child in children:
            child._attached = True

    def _touch_nodes(self, *nodes: Node, owners: set[int] | frozenset[int] = frozenset()) -> None:
        """Check the entire declaration set before acquiring any edit ownership."""
        journal = self._edit_journal
        if journal is None:
            return
        pending = list(nodes)
        candidates = {}
        while pending:
            node = pending.pop()
            if id(node) in journal or id(node) in candidates:
                continue
            if node._owner_identity is not None and node.owner is not self and id(node.owner) not in owners:
                raise _safe_error(OwnershipError, "不能编辑另一 Graph 所属的节点声明")
            if node._definition_leases:
                raise _safe_error(GraphValidationError, "声明仍被运行或清理资源使用，不能编辑")
            editor = node._definition_editor
            if editor is not None and editor != (self.id, self._edit_owner):
                raise _safe_error(GraphValidationError, "候选声明正由另一事务编辑")
            candidates[id(node)] = (node, node._declaration_state())
            pending.extend(tool for tool in node.tools if isinstance(tool, Tool))
        for identity, (node, state) in candidates.items():
            journal[identity] = (node, state)
            object.__setattr__(node, "_definition_editor", (self.id, self._edit_owner))

    def _definition_snapshot(self) -> dict[str, Any]:
        return {
            "nodes": dict(self._nodes),
            "nodes_by_id": dict(self._nodes_by_id),
            "port_edges": self._port_edges,
            "start_slots": self._start_slots,
            "end_slots": self._end_slots,
            "max_steps": self._max_steps,
            "nested_joins": self._nested_joins,
            "public_attrs": {key: value for key, value in self.__dict__.items()
                             if not key.startswith("_")},
        }

    def _restore_definition(self, snapshot: Mapping[str, Any]) -> None:
        for node, state in self._edit_journal.values():
            node._restore_declaration(state)
        for name in tuple(self.__dict__):
            if not name.startswith("_"):
                self.__dict__.pop(name, None)
        for name, value in snapshot["public_attrs"].items():
            object.__setattr__(self, name, value)
        object.__setattr__(self, "_nodes", snapshot["nodes"])
        object.__setattr__(self, "_nodes_by_id", snapshot["nodes_by_id"])
        object.__setattr__(self, "_port_edges", snapshot["port_edges"])
        object.__setattr__(self, "_start_slots", snapshot["start_slots"])
        object.__setattr__(self, "_end_slots", snapshot["end_slots"])
        object.__setattr__(self, "_max_steps", snapshot["max_steps"])
        object.__setattr__(self, "_nested_joins", snapshot["nested_joins"])

    @definition_locked
    def replace_node(
        self, name: str, new_node: Node, *, migrate_edges: bool = False
    ) -> None:
        if not isinstance(new_node, Node):
            raise TypeError("new_node 必须是 Node")
        self._ensure_definition_mutable()
        with (nullcontext(self) if self._edit_depth else self.edit()):
            if name not in self._nodes:
                raise _safe_error(GraphValidationError, f"节点 {name} 不存在")
            old = self._nodes[name]
            if old is new_node:
                return
            associated = any(old.id in (edge.source, edge.target) for edge in self._port_edges)
            composite = isinstance(old, GraphNode) or isinstance(new_node, GraphNode)
            if (isinstance(old, HubNode) or isinstance(new_node, HubNode)
                    or isinstance(old, GraphNode) and not old._single_channel
                    or isinstance(new_node, GraphNode) and not new_node._single_channel
                    or associated and not composite):
                raise _safe_error(UnsupportedFeatureError, "端口关联节点替换协议尚未定稿；请重新装配图，见 Hub 问题文件")
            if new_node._outgoing or new_node._route_rule or new_node._receive_rule:
                raise _safe_error(GraphValidationError, "替换候选已有拓扑声明，不能猜测合并")
            if not migrate_edges and self._has_wiring(old):
                raise _safe_error(GraphValidationError,
                    f"节点 {name} 存在连接或入口引用；迁移时必须显式设置 migrate_edges=True"
                )
            new_node._check_binding(self, name)
            self._bind_node(name, new_node)
            if migrate_edges:
                for source in self._nodes.values():
                    target = new_node if source is old else source
                    target._outgoing[:] = _remap_ids(source._outgoing, old.id, new_node.id)
                    if source._route_rule is not None:
                        object.__setattr__(target, "_route_rule",
                            _remap_route(source._route_rule, old.id, new_node.id)
                        )
                    if source._receive_rule is not None:
                        object.__setattr__(target, "_receive_rule",
                            _remap_receive(source._receive_rule, old.id, new_node.id)
                        )
                for boundary in ("start", "end"):
                    slots = getattr(self, f"_{boundary}_slots")
                    if slots is not None:
                        object.__setattr__(
                            self, f"_{boundary}_slots",
                            tuple(_Slot(new_node.id, (
                                (new_node.input_keys if boundary == "start" else new_node.output_keys)[0]
                                if slot.port is not None and isinstance(new_node, GraphNode) else None
                            )) if slot.node_id == old.id else slot
                                  for slot in slots),
                        )
                if associated:
                    edges = []
                    for edge in self._port_edges:
                        migrated = old.id in (edge.source, edge.target)
                        if edge.source == old.id:
                            edge = replace(edge, source=new_node.id, output=new_node.output_keys[0]
                                           if isinstance(new_node, GraphNode) and edge.output is not None else None)
                        if edge.target == old.id:
                            edge = replace(edge, target=new_node.id, input=new_node.input_keys[0]
                                           if isinstance(new_node, GraphNode) and edge.input is not None else None)
                        if migrated and edge.input is None and edge.output is None:
                            source = new_node if edge.source == new_node.id else self._nodes_by_id[edge.source]
                            if edge.target not in source._outgoing:
                                source._outgoing.append(edge.target)
                        else:
                            edges.append(edge)
                    object.__setattr__(self, "_port_edges", tuple(edges))
            self._nodes[name] = new_node
            self._nodes_by_id.pop(old.id, None)
            self._nodes_by_id[new_node.id] = new_node
            if name.isidentifier() and name in self.__dict__:
                object.__setattr__(self, name, new_node)

    @definition_view
    def to_dict(self) -> dict[str, Any]:
        self._require_root()
        return self._export_definition()

    def _export_definition(self) -> dict[str, Any]:
        nodes: list[dict[str, Any]] = []
        for name, node in self._nodes.items():
            route: dict[str, Any] | None = None
            if node._route_rule is not None:
                route = {
                    "field": node._route_rule.field,
                    "cases": [
                        {"value": value, "target": self._target_name(target_id)}
                        for value, target_id in node._route_rule.cases
                    ],
                    "default": (
                        None
                        if node._route_rule.default_target_id is _NO_DEFAULT
                        else self._target_name(
                            node._route_rule.default_target_id  # type: ignore[arg-type]
                        )
                    ),
                    "has_default": node._route_rule.default_target_id is not _NO_DEFAULT,
                }
            receive = None
            if node._receive_rule is not None:
                receive = {
                    "mode": node._receive_rule.mode,
                    "sources": [
                        self._target_name(item) for item in node._receive_rule.source_ids
                    ],
                }
            nodes.append(
                {
                    "name": name,
                    "id": node.id,
                    "class": f"{type(node).__module__}.{type(node).__qualname__}",
                    "config": {
                        "env_file": str(node.env_file) if node.env_file is not None else None,
                        "model": node.model,
                        "provider": node.provider,
                        "base_url": node.base_url,
                        "prompt": node.prompt,
                        "role": node.role,
                        "temperature": node.temperature,
                        "max_output_tokens": node.max_output_tokens,
                        "input_token_budget": node.input_token_budget,
                        "timeout": node.timeout,
                        "retry": node.retry,
                        "max_attempts": node.max_attempts,
                        "max_parallelism": node.max_parallelism,
                        **({"replay_safe": True} if node.replay_safe else {}),
                        "api_key_env": node.api_key_env,
                        "tools": [
                            (
                                tool.tool_name
                                if isinstance(tool, Tool)
                                else getattr(tool, "__name__", None)
                            )
                            for tool in node.tools
                        ],
                        "required_permissions": sorted(node.required_permissions),
                    },
                    "send_to": [self._target_name(item) for item in node._outgoing],
                    "route": route,
                    "receive": receive,
                    **({"map_concurrency": node._map_concurrency} if isinstance(node, MapNode) else {}),
                    **({"graph_node": export_graph_node(node)} if isinstance(node, GraphNode) else {}),
                    "hub": None if not isinstance(node, HubNode) else {
                        "input_count": node.input_count, "output_count": node.output_count,
                        "input_keys": list(node.input_keys),
                        "rules": dict(node.rules) if node._hub_contract.named_outputs else list(node.rules),
                        **({"output_keys": list(node.output_keys)} if node._hub_contract.named_outputs else {}),
                        "template_version": 1,
                        "prompt_hash": sha256(node._hub_contract.prompt.encode("utf-8")).hexdigest(),
                    },
                }
            )
        return {
            "graph": {
                "id": self.id,
                "version": self.VERSION,
                "execution": self._execution,
                **({"trust_env": True} if self._trust_env else {}),
                **({"inline_replay_safe": True} if self._inline_replay_safe else {}),
                **({"schedule": self._schedule} if self._schedule != "fifo" else {}),
                "start": self._export_boundary(self._start_slots),
                "end": self._export_boundary(self._end_slots),
                "max_steps": self._max_steps,
                "max_concurrency": self._max_concurrency,
                "log_dir": str(self._event_store.directory),
                "defaults": {
                    key: value
                    for key, value in self._graph_defaults.items()
                    if key != "api_key_env"
                },
                "api_key_env": self._graph_defaults["api_key_env"],
                "allowed_tools": sorted(self._allowed_tools),
                "allowed_permissions": sorted(self._allowed_permissions),
            },
            "nodes": nodes,
            "port_relations": [
                {"source": self._target_name(edge.source), "target": self._target_name(edge.target),
                 "output_port": edge.output, "input_port": edge.input}
                for edge in self._port_edges
            ],
        }

    def _export_boundary(self, slots):
        if slots is None:
            return None
        return [self._target_name(slot.node_id) if slot.port is None else
                {"node": self._target_name(slot.node_id), "port": slot.port} for slot in slots]
