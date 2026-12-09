"""Plan data structures and tool-declaration schema construction.

Compiled once per run and treated as immutable afterwards. Nothing here reads
graph state; the compiler builds these objects and the runtime only consumes
them.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from functools import cached_property
import inspect
from types import MappingProxyType, UnionType
from typing import Any, Mapping, NamedTuple, TYPE_CHECKING, Union, get_args, get_origin, get_type_hints

from .config import ConfigSnapshot
from .errors import _safe_error, GraphValidationError, UnsupportedFeatureError
from .hub import _HubContract
from .node import Node, _ApprovalSpec, _ReceiveRule, _RouteRule

if TYPE_CHECKING:
    from .graph_node import GraphNode, _NodeScope


_JSON_TYPES: dict[Any, str] = {
    str: "string", int: "integer", float: "number", bool: "boolean",
    dict: "object", list: "array",
}


def _topological_order(successors):
    remaining = dict.fromkeys(successors, 0)
    for targets in successors.values():
        for target in targets:
            remaining[target] += 1
    ready = deque(node for node, count in remaining.items() if count == 0)
    ordered = []
    while ready:
        node = ready.popleft()
        ordered.append(node)
        for target in successors[node]:
            remaining[target] -= 1
            if remaining[target] == 0:
                ready.append(target)
    return ordered


def _critical_path_priority(order, nodes, declarations):
    ranks = {}
    for node_id in reversed(order):
        node = nodes[node_id]
        if node.relay:
            cost = 0
        elif node.is_tool:
            cost = 3
        elif node.approval is None and getattr(declarations[node_id].process, "__func__", None) is Node.process:
            cost = 8
        else:
            cost = 1
        ranks[node_id] = cost + max((ranks[target] for target in node.targets if target is not None), default=0)
    return MappingProxyType(ranks) if len(set(ranks.values())) > 1 else None


@dataclass(frozen=True)
class _EndRef:
    graph_id: str


@dataclass(frozen=True)
class _ToolDescriptor:
    name: str
    callable: Any = field(compare=False)
    spec: dict[str, Any] = field(compare=False)
    parameters: tuple[_ToolParameter, ...] = ()
    kind: str = "function"
    input_schema: type | None = None
    output_schema: type | None = None


@dataclass(frozen=True)
class _ToolParameter:
    name: str
    value_type: type
    nullable: bool
    required: bool

    @property
    def schema(self) -> dict[str, Any]:
        kind = _JSON_TYPES[self.value_type]
        return {"type": [kind, "null"] if self.nullable else kind}

    def accepts(self, value: Any) -> bool:
        if value is None:
            return self.nullable
        if self.value_type is float:
            # JSON Schema number includes integers, but not booleans.
            return type(value) in {int, float}
        return type(value) is self.value_type


def _compile_function(tool: Any, name: str) -> tuple[tuple[_ToolParameter, ...], dict]:
    """Freeze one contract for both provider declarations and local calls."""

    try:
        hints = get_type_hints(tool)
    except (NameError, TypeError, ValueError):
        raise _safe_error(UnsupportedFeatureError,
            f"函数工具 {name} 的类型标注无法在运行前解析，请使用可解析的类型"
        ) from None
    signature = inspect.signature(tool)
    parameters = []
    for parameter_name, parameter in signature.parameters.items():
        if parameter.kind not in {
            inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY,
        }:
            raise _safe_error(UnsupportedFeatureError,
                f"函数工具 {name} 的参数 {parameter_name} 必须支持具名调用；"
                "首版不支持位置专用参数和可变参数"
            )
        annotation = hints.get(parameter_name, inspect.Parameter.empty)
        if annotation is inspect.Parameter.empty:
            raise _safe_error(GraphValidationError,
                f"函数工具 {name} 的参数 {parameter_name} 缺少类型标注"
            )
        nullable = False
        if get_origin(annotation) in {UnionType, Union}:
            arguments = get_args(annotation)
            optional = [item for item in arguments if item is not type(None)]
            if len(optional) == 1 and len(arguments) == 2:
                annotation, nullable = optional[0], True
        if annotation not in _JSON_TYPES:
            raise _safe_error(UnsupportedFeatureError,
                f"函数工具 {name} 的参数 {parameter_name} 使用了无法导出 JSON Schema 的类型；"
                "首版仅支持 str/int/float/bool/list/dict 及其 Optional"
            )
        parameters.append(_ToolParameter(
            parameter_name, annotation, nullable,
            parameter.default is inspect.Parameter.empty,
        ))
    return tuple(parameters), {
        "type": "function",
        "function": {
            "name": name,
            "description": inspect.getdoc(tool) or "",
            "parameters": {
                "type": "object",
                "properties": {p.name: p.schema for p in parameters},
                "required": [p.name for p in parameters if p.required],
                "additionalProperties": False,
            },
        },
    }


@dataclass(frozen=True)
class _Edge:
    source: str
    target: str
    output: str | int | None = None
    input: str | None = None


@dataclass(frozen=True)
class _Slot:
    node_id: str
    port: str | int | None = None

    @property
    def result_key(self) -> str:
        if self.port is None:
            return self.node_id
        port = f"out_{self.port}" if isinstance(self.port, int) else self.port
        return f"{self.node_id}:{port}"


@dataclass(frozen=True)
class _JoinPlan:
    sources: tuple[tuple[str, str], ...]
    automatic: bool
    unpack_single: bool = False
    source_tokens: frozenset[str] = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "source_tokens", frozenset(source for source, _ in self.sources))


class _NodePlan(NamedTuple):
    node_id: str
    name: str
    outgoing: tuple[str, ...]
    route_rule: _RouteRule | None
    receive_rule: _ReceiveRule | None
    effective_config: Mapping[str, Any]
    input_schema: type | None
    output_schema: type | None
    max_parallelism: int | None
    process: Any
    tools: tuple[_ToolDescriptor, ...]
    is_tool: bool
    deliveries: tuple[_Edge, ...]
    hub_contract: _HubContract | None
    join: _JoinPlan | None = None
    approval: _ApprovalSpec | None = None
    async_process: bool = False
    replay_safe: bool = False
    inline: bool = False
    declaration_id: str | None = None
    propagate_skips: bool = False
    relay: bool = False
    skip_deliveries: tuple[_Edge, ...] | None = None

    @property
    def targets(self) -> tuple[str | None, ...]:
        return self.outgoing if self.route_rule is None else self.route_rule.targets


@dataclass(frozen=True)
class _Plan:
    nodes: Mapping[str, _NodePlan]
    start_ids: tuple[str, ...]
    end_ids: tuple[str, ...] | None
    config: ConfigSnapshot
    start_slots: tuple[_Slot, ...]
    end_slots: tuple[_Slot, ...] | None
    declarations: Mapping[str, Node]
    conditional: bool = False
    priority: Mapping[str, int] | None = None

    @cached_property
    def has_approval(self) -> bool:
        return any(node.approval is not None for node in self.nodes.values())


@dataclass(frozen=True)
class _Topology:
    nodes: Mapping[str, _NodePlan]
    start_ids: tuple[str, ...]
    conditional: bool
    has_cycle: bool
    priority: Mapping[str, int] | None
    start_slots: tuple[_Slot, ...]
    end_slots: tuple[_Slot, ...] | None
    declarations: Mapping[str, Node]
    routed: bool
    scopes: Mapping[str, _NodeScope] = field(default_factory=dict)
    groups: Mapping[GraphNode, frozenset[str]] = field(default_factory=dict)
    contains_cycle: bool = False
