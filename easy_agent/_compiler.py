"""Compilation of graph definitions into an immutable execution plan.

Compilation resolves configuration and tool declarations under the definition
lock, then builds the plan. Business process methods are not invoked here.
"""

from __future__ import annotations

from hashlib import sha256
import inspect
from types import MappingProxyType
from typing import Any, Mapping

from .config import (
    DEFAULT_ENV_KEYS, LLM_ENV_KEYS, ConfigSnapshot, _ConfigResolver,
    _normalize_name_set, _uses_graph_account, _validate_int,
)
from .errors import (
    _safe_error,
    ConfigurationError,
    GraphValidationError,
    OwnershipError,
    PermissionDeniedError,
    ResultError,
    UnsupportedFeatureError,
)
from .hub import HubNode
from .graph_node import GraphNode, check_scope_admission, expand_graph_nodes
from .node import Node, _is_async_callable
from .tools import Tool
from ._api import _structured_format, validate_model_config
from ._definition import definition_view
from ._plan import (
    _Edge,
    _JoinPlan,
    _NodePlan,
    _Plan,
    _Slot,
    _Topology,
    _ToolDescriptor,
    _compile_function,
    _critical_path_priority,
    _topological_order,
)


class _CompilerMixin:
    """Turns a graph definition into a validated plan."""

    @definition_view
    def _compile(
        self,
        *,
        max_steps_override: int | None,
        max_concurrency_override: int | None,
        for_run: bool,
        max_model_requests: int | None = None,
        max_tool_calls: int | None = None,
        legacy: bool = False,
    ) -> _Plan:
        if not self._nodes:
            raise _safe_error(GraphValidationError, "Graph 至少需要一个 Node")
        for name, value in (("运行覆盖 max_steps", max_steps_override),
                            ("运行覆盖 max_concurrency", max_concurrency_override)):
            if value is not None:
                _validate_int(name, value, error_type=ConfigurationError)
        for name, value in (("max_model_requests", max_model_requests), ("max_tool_calls", max_tool_calls)):
            if value is not None:
                _validate_int(name, value, minimum=0, error_type=ConfigurationError)

        topology = self._compile_topology()
        if topology.has_cycle and max_steps_override is None and self._max_steps is None:
            raise _safe_error(GraphValidationError, "包含循环的 Graph 必须显式设置 graph.max_steps")

        graph_account = _uses_graph_account(self._graph_defaults, self._env_file, self._api_key_env_explicit)
        if self._plan_inputs is None:
            declarations = tuple(topology.declarations.values())
            scopes = {scope.path: scope for scope in topology.scopes.values()}.values()
            account_used = graph_account or any(
                _uses_graph_account(scope.defaults, scope.env_file, scope.explicit_key) for scope in scopes
            ) or any(
                node.env_file is not None or node.api_key_env is not None
                or node._approval_spec is None and getattr(node.process, "__func__", None) is Node.process
                for node in declarations
            )
            keys = frozenset(filter(None, (*DEFAULT_ENV_KEYS.values(), *LLM_ENV_KEYS.values(),
                       self._graph_defaults["api_key_env"], *(node.api_key_env for node in declarations),
                       *(scope.defaults["api_key_env"] for scope in scopes))))
            paths = tuple(dict.fromkeys(filter(None, (self._env_file, *(node.env_file for node in declarations),
                                                    *(scope.env_file for scope in scopes)))))
            cacheable = not any(node.tools for node in declarations)
            object.__setattr__(self, "_plan_inputs", (account_used, keys, paths, cacheable))
        account_used, keys, paths, cacheable = self._plan_inputs
        stamp = _ConfigResolver.account_stamp(keys, paths) if account_used and cacheable else None
        if stamp != self._plan_cache_stamp:
            self._plan_cache.clear()
            object.__setattr__(self, "_plan_cache_stamp", stamp)
        cache_key = (max_steps_override, max_concurrency_override, for_run, max_model_requests,
                     max_tool_calls, legacy, stamp)
        if cacheable and cache_key in self._plan_cache:
            return self._plan_cache[cache_key]
        node_plans = dict(topology.nodes)
        resolver = _ConfigResolver(self._graph_defaults, self._env_file, self._api_key_env_explicit,
                                   keys, file_cache=self._env_cache)
        public_values = resolver.public_values
        scoped_resolvers = {}

        for node_id, node in topology.declarations.items():
            structure = topology.nodes[node_id]
            name = structure.name
            scope = topology.scopes.get(node_id)
            local_resolver = resolver
            scoped_account = graph_account
            if scope is not None:
                check_scope_admission(node, name, scope.allowed_tools, scope.allowed_permissions)
                if scope.path not in scoped_resolvers:
                    scoped_resolvers[scope.path] = _ConfigResolver(
                        scope.defaults, scope.env_file, scope.explicit_key, keys, file_cache=self._env_cache,
                        namespace=scope.path, scoped_defaults=scope.account_keys,
                    )
                local_resolver = scoped_resolvers[scope.path]
                scoped_account = _uses_graph_account(scope.defaults, scope.env_file, scope.explicit_key)
            approval = structure.approval
            process = node.process
            async_process = _is_async_callable(process)
            is_model_node = approval is None and getattr(process, "__func__", None) is Node.process
            if node.replay_safe and (async_process or approval or structure.is_tool or node.tools or node.required_permissions):
                raise _safe_error(GraphValidationError, f"节点 {name} 的 replay_safe 仅适用于无外部动作的同步 process")
            effective = local_resolver.resolve(
                node,
                resolve_account=(
                    is_model_node or scoped_account or node.env_file is not None or node.api_key_env is not None
                ),
                legacy=legacy, node_name=name, node_id=node_id,
            )
            hub_contract = structure.hub_contract
            if hub_contract is not None:
                if not is_model_node:
                    raise _safe_error(UnsupportedFeatureError, "首版 Hub 使用内置模型执行，不支持覆盖 process")
                effective = {**effective, "prompt": hub_contract.prompt, "role": None}
            if structure.is_tool:
                self._check_tool_admission(node, node.tool_name, name)
            elif not node.required_permissions.issubset(self._allowed_permissions):
                missing = sorted(node.required_permissions - self._allowed_permissions)
                raise _safe_error(PermissionDeniedError,
                    f"节点 {name} 请求了未授权权限：{missing}"
                )
            tools: dict[str, _ToolDescriptor] = {}
            for tool in node.tools:
                if isinstance(tool, Tool):
                    if tool.owner is not None:
                        raise _safe_error(GraphValidationError,
                            f"Tool 实例 {tool.tool_name} 已注册为图节点，不能同时作为内部工具"
                        )
                    tool_name = tool.tool_name
                elif inspect.isfunction(tool) or inspect.iscoroutinefunction(tool):
                    tool_name = getattr(tool, "__name__", None)
                    if tool_name == "<lambda>":
                        raise _safe_error(GraphValidationError,
                            f"节点 {name} 的 lambda 工具必须通过显式适配器提供稳定名称"
                        )
                else:
                    raise _safe_error(UnsupportedFeatureError,
                        f"节点 {name} 包含未配置适配器的第三方工具 "
                        f"{type(tool).__name__}"
                    )
                if not isinstance(tool_name, str) or not tool_name:
                    raise _safe_error(GraphValidationError, f"节点 {name} 包含没有有效 name 的工具")
                if tool_name in tools:
                    raise _safe_error(GraphValidationError,
                        f"节点 {name} 包含重名工具：{tool_name}"
                    )
                self._check_tool_admission(tool, tool_name, name)
                tools[tool_name] = self._describe_tool(tool, tool_name)
            public_values[f"nodes.{name}.tools"] = ",".join(tools)

            if is_model_node:
                effective["_model_url"] = validate_model_config(
                    effective, output_schema=node.output_schema,
                    api_key=local_resolver.secret_values.get(effective['_secret_id']),
                    require_secret=for_run or node.env_file is not None,
                    hub_contract=hub_contract,
                )
                if hub_contract is None and node.output_schema not in (None, str):
                    effective["_structured_output"] = _structured_format(node.output_schema, effective.get("provider"))
            if self._trust_env:
                effective["trust_env"] = True

            if effective.get("prompt") is not None:
                public_values[f"nodes.{name}.prompt_hash"] = sha256(
                    effective["prompt"].encode("utf-8")
                ).hexdigest()
            if node.role is not None:
                public_values[f"nodes.{name}.role"] = node.role

            node_plans[node_id] = structure._replace(
                effective_config=MappingProxyType(effective), process=process,
                tools=tuple(tools.values()), async_process=async_process, replay_safe=node.replay_safe,
                inline=(self._inline_replay_safe and node.replay_safe and node.timeout is None
                        and (scope is None or not scope.explicit_timeout)),
            )

        for scoped in scoped_resolvers.values():
            public_values.update(scoped.public_values)
            resolver.secret_values.update(scoped.secret_values)
            resolver.secret_sources.update(scoped.secret_sources)
        resolved_max_steps = (
            max_steps_override
            or self._max_steps
            or max(100, len(topology.declarations) * 10)
        )
        resolved_concurrency = max_concurrency_override or self._max_concurrency
        config = ConfigSnapshot(
            public_values=MappingProxyType(public_values),
            secret_values=MappingProxyType(resolver.secret_values),
            secret_sources=MappingProxyType(resolver.secret_sources),
            max_steps=resolved_max_steps,
            max_concurrency=resolved_concurrency,
            max_model_requests=max_model_requests,
            max_tool_calls=max_tool_calls,
        )

        plan = _Plan(
            nodes=MappingProxyType(node_plans), start_ids=topology.start_ids,
            end_ids=None if topology.end_slots is None else tuple(dict.fromkeys(slot.node_id for slot in topology.end_slots)),
            config=config, conditional=topology.conditional, priority=topology.priority,
            start_slots=topology.start_slots, end_slots=topology.end_slots,
            declarations=topology.declarations,
        )
        if cacheable and (stamp is None or stamp == _ConfigResolver.account_stamp(keys, paths)):
            if len(self._plan_cache) >= 8:
                self._plan_cache.pop(next(iter(self._plan_cache)))
            self._plan_cache[cache_key] = plan
        return plan

    def _compile_topology(self) -> _Topology:
        if self._topology_cache is not None:
            return self._topology_cache
        topology = expand_graph_nodes(self, self._compile_local_topology())
        object.__setattr__(self, "_topology_cache", topology)
        return topology

    def _compile_local_topology(self) -> _Topology:
        if self._local_topology_cache is not None:
            return self._local_topology_cache
        if not self._nodes:
            raise _safe_error(GraphValidationError, "Graph 至少需要一个 Node")
        node_plans: dict[str, _NodePlan] = {}
        incoming: dict[str, list[str]] = {node.id: [] for node in self._nodes.values()}
        port_outgoing = self._validate_ports()
        empty_config = MappingProxyType({})
        for name, node in self._nodes.items():
            if node.owner is not self or node.name != name:
                raise _safe_error(OwnershipError, f"节点 {name} 的所有权或注册名称不一致")
            approval = node._approval_spec
            if approval is not None:
                rule = node._route_rule
                if rule is None or rule.field != "decision" or {
                    value for value, _ in rule.cases
                } != {"approved", "rejected", "expired"}:
                    raise _safe_error(GraphValidationError,
                        f"审批节点 {name} 须声明 decision 的 approved、rejected、expired 路由"
                    )
            deliveries = tuple(_Edge(node.id, target) for target in node._outgoing) + tuple(port_outgoing.get(node.id, ()))
            outgoing = tuple(dict.fromkeys(edge.target for edge in deliveries))
            for target_id in outgoing:
                if target_id not in incoming:
                    raise _safe_error(GraphValidationError,
                        f"节点 {name} 指向已删除或未注册的目标 {target_id}"
                    )
                incoming[target_id].append(node.id)
            if node._route_rule is not None:
                for target_id in node._route_rule.targets:
                    if target_id is None:
                        continue
                    if target_id not in incoming:
                        raise _safe_error(GraphValidationError,
                            f"节点 {name} 的 route 指向已删除目标 {target_id}"
                        )
                    incoming[target_id].append(node.id)

            node_plans[node.id] = _NodePlan(
                node_id=node.id,
                name=name,
                outgoing=outgoing,
                route_rule=node._route_rule,
                receive_rule=node._receive_rule,
                effective_config=empty_config,
                input_schema=node.input_schema,
                output_schema=node.output_schema,
                max_parallelism=node.max_parallelism,
                process=None,
                tools=(),
                is_tool=isinstance(node, Tool),
                deliveries=deliveries,
                hub_contract=node._hub_contract if isinstance(node, HubNode) else None,
                approval=approval,
            )

        start_ids = self._resolve_start(node_plans, incoming)
        targets = {node_id: node.targets for node_id, node in node_plans.items()}
        reachable = self._reachable(start_ids, targets)
        if len(reachable) != len(node_plans):
            missing = sorted(node.name for node_id, node in node_plans.items() if node_id not in reachable)
            raise _safe_error(GraphValidationError, f"存在从入口不可达的节点：{missing}")

        routed = any(node.route_rule is not None for node in node_plans.values())
        conditional = routed and self._end_ids is not None
        order = _topological_order({
            node_id: tuple(target for target in successors if target is not None)
            for node_id, successors in targets.items()
        })
        has_cycle = len(order) != len(node_plans)
        roots = {node_id for node_id, sources in incoming.items() if not sources}
        node_starts = {slot.node_id for slot in self._start_slots or () if slot.port is None}
        if not has_cycle and (not roots.issubset(start_ids) or not node_starts.issubset(roots)):
            raise _safe_error(GraphValidationError, "start 必须覆盖全部零入度节点，普通入口不能有内部入边")
        if self._end_ids is not None:
            if has_cycle:
                raise _safe_error(UnsupportedFeatureError, "显式 start/end 要求无环图")
            if conditional and (
                len(self._end_ids) != 1
                or any(None in successors for successors in targets.values())
            ):
                raise _safe_error(UnsupportedFeatureError, "条件图的路径必须汇入同一个显式出口")
            leaves = {node_id for node_id, successors in targets.items() if not successors}
            node_ends = {slot.node_id for slot in self._end_slots if slot.port is None}
            if not leaves.issubset(self._end_ids) or not node_ends.issubset(leaves):
                raise _safe_error(GraphValidationError, "end 必须覆盖全部终点，普通出口不能有内部出边")
        if has_cycle:
            if self._start_ids is None or len(start_ids) != 1:
                raise _safe_error(GraphValidationError, "包含循环的 Graph 必须显式设置单个 graph.start")
            cyclic = self._cycle_components(targets)
            if len(cyclic) != 1:
                raise _safe_error(UnsupportedFeatureError, "当前版本只支持一个有界单路径反馈循环")
            component = cyclic[0]
            for node_id in component:
                plan_node = node_plans[node_id]
                if len(plan_node.outgoing) > 1 or plan_node.receive_rule is not None:
                    raise _safe_error(UnsupportedFeatureError, "当前版本不支持并行或汇合参与循环")
                internal_targets = {
                    target
                    for target in targets[node_id] if target in component
                }
                if len(internal_targets) > 1:
                    raise _safe_error(UnsupportedFeatureError, "当前版本循环在每个节点只允许一个回传方向")

        if (routed or has_cycle) and any(node.hub_contract is not None for node in node_plans.values()):
            raise _safe_error(UnsupportedFeatureError, "Hub 仅支持固定无条件 DAG")
        composite = any(isinstance(node, GraphNode) for node in self._nodes.values())
        if (routed or has_cycle) and any(isinstance(node, GraphNode) and not node._single_channel
                                        for node in self._nodes.values()):
            raise _safe_error(UnsupportedFeatureError, "多通道 GraphNode 仅支持固定无条件 DAG")
        simple = not has_cycle and (not routed or conditional)
        if simple:
            if self._end_ids is None and sum(not node.outgoing for node in node_plans.values()) != 1:
                raise _safe_error(ResultError, "多个终点必须显式声明 end")
        else:
            self._validate_joins_and_broadcasts(node_plans, incoming, start_ids)
        self._prepare_joins(
            node_plans, incoming, simple, nested=conditional or self._nested_joins or composite, order=order,
            conditional=conditional,
        )
        if conditional:
            node_plans = {key: node._replace(propagate_skips=True) for key, node in node_plans.items()}
        if not any(not successors or None in successors for successors in targets.values()):
            raise _safe_error(ResultError, "Graph 没有可到达的结果出口")

        priority = None
        if self._schedule == "critical_path":
            if has_cycle:
                raise _safe_error(UnsupportedFeatureError, "critical_path 适用于无环图")
            priority = _critical_path_priority(order, node_plans, self._nodes_by_id)
        topology = _Topology(
            MappingProxyType(node_plans), start_ids, conditional, has_cycle, priority,
            self._start_slots if self._start_slots is not None else tuple(_Slot(node_id) for node_id in start_ids),
            self._end_slots, MappingProxyType(dict(self._nodes_by_id)), routed, contains_cycle=has_cycle,
        )
        object.__setattr__(self, "_local_topology_cache", topology)
        return topology

    def _validate_ports(self) -> dict[str, list[_Edge]]:
        inputs, outputs, outgoing = {}, {}, {}
        ordinary_in = set()
        for node in self._nodes.values():
            ordinary_in.update(node._outgoing)
            if node._route_rule is not None:
                ordinary_in.update(node._route_rule.targets)
        for slot in self._start_slots or ():
            if slot.port is None:
                ordinary_in.add(slot.node_id)
        ordinary_ends = {slot.node_id for slot in self._end_slots or () if slot.port is None}
        for slots, bindings, direction in (
            (self._start_slots, inputs, "input"), (self._end_slots, outputs, "output"),
        ):
            for slot in slots or ():
                node = self._nodes_by_id.get(slot.node_id)
                if slot.port is None:
                    if isinstance(node, HubNode):
                        raise _safe_error(UnsupportedFeatureError, "Hub 边界必须指定端口")
                    continue
                if not isinstance(node, (HubNode, GraphNode)):
                    raise _safe_error(GraphValidationError, "边界端口必须来自已注册的端口节点")
                (node.inputs if direction == "input" else node.outputs)[slot.port]
                bindings.setdefault(slot.node_id, []).append(slot.port)
        for edge in self._port_edges:
            if edge.source not in self._nodes_by_id or edge.target not in self._nodes_by_id:
                raise _safe_error(GraphValidationError, "端口关系引用了未注册节点")
            source, target = self._nodes_by_id[edge.source], self._nodes_by_id[edge.target]
            if source._route_rule is not None:
                raise _safe_error(GraphValidationError, "同一个节点不能同时声明端口出边和 route")
            outgoing.setdefault(edge.source, []).append(edge)
            if isinstance(source, HubNode) and isinstance(target, HubNode):
                raise _safe_error(UnsupportedFeatureError, "Hub 串联协议尚未定稿")
            if edge.input is not None:
                if not isinstance(target, (HubNode, GraphNode)) or edge.input not in target.input_keys:
                    raise _safe_error(GraphValidationError, "输入端口不存在")
                inputs.setdefault(target.id, []).append(edge.input)
            else:
                ordinary_in.add(target.id)
            if edge.output is not None:
                if not isinstance(source, (HubNode, GraphNode)):
                    raise _safe_error(GraphValidationError, "输出端口不存在")
                source.outputs[edge.output]
                outputs.setdefault(source.id, []).append(edge.output)
        for node in self._nodes.values():
            if not isinstance(node, (HubNode, GraphNode)):
                continue
            ordinary_out = (node._outgoing or node._route_rule is not None or node.id in ordinary_ends
                            or any(edge.output is None for edge in outgoing.get(node.id, ())))
            ports_in, ports_out = inputs.get(node.id, []), outputs.get(node.id, [])
            explicit_only = isinstance(node, HubNode) or not node._single_channel
            if (((explicit_only or ports_in) and (
                    node.id in ordinary_in or node._receive_rule is not None
                    or len(ports_in) != len(node.input_keys) or set(ports_in) != set(node.input_keys)))
                    or ((explicit_only or ports_out) and (
                        ordinary_out or len(ports_out) != node.output_count
                        or set(ports_out) != set(node._output_ports)))):
                raise _safe_error(GraphValidationError, "端口必须各绑定一次，不能重复、悬空或混用普通连接")
            targets = [(edge.target, edge.input) for edge in outgoing.get(node.id, ())]
            if len(set(targets)) != len(targets):
                raise _safe_error(UnsupportedFeatureError, "同一节点的多个输出须连接不同目标或输入端口")
        return outgoing

    def _prepare_joins(self, nodes: dict[str, _NodePlan], incoming: dict[str, list[str]],
                       simple: bool, *, nested: bool, order: list[str], conditional: bool) -> None:
        requirements = self._route_requirements(nodes, incoming, order) if conditional else {}
        for node_id, plan in nodes.items():
            receive = plan.receive_rule
            upstream = set(incoming[node_id])
            if simple and receive is not None and set(receive.source_ids) != upstream:
                raise _safe_error(GraphValidationError, "简单 DAG 的 receive 必须包含全部直接上游")
            if plan.hub_contract is not None:
                sources = tuple((key, key) for key in plan.hub_contract.input_keys)
            elif receive is not None:
                sources = tuple((source, nodes[source].name) for source in receive.source_ids)
            elif (simple and len(upstream) > 1
                  and not (isinstance(self._nodes_by_id[node_id], GraphNode)
                           and not self._nodes_by_id[node_id]._single_channel)):
                sources = tuple((source, nodes[source].name) for source in nodes if source in upstream)
            else:
                continue
            unpack = False
            if conditional and receive is None:
                edges = [self._route_edge_requirements(nodes, requirements, source, node_id)
                         for source, _ in sources]
                unpack = all(
                    any(not left[route] & right[route] for route in left.keys() & right.keys())
                    for index, left in enumerate(edges) for right in edges[index + 1:]
                )
            nodes[node_id] = plan._replace(join=_JoinPlan(sources, simple, unpack))
        if simple and not nested:
            # Each supported path has at most one multi-input convergence.
            # Nested batches remain a separate public contract.
            depth = dict.fromkeys(nodes, 0)
            for node in order:
                join = nodes[node].join
                merging = join is not None and len(join.sources) > 1
                if merging and depth[node]:
                    raise _safe_error(UnsupportedFeatureError, "嵌套多输入汇合协议尚未定稿，见 Hub 问题文件")
                for target in nodes[node].outgoing:
                    depth[target] = max(depth[target], depth[node] + int(merging))

    @staticmethod
    def _route_edge_requirements(nodes, required, source, target):
        path = required[source]
        return {**path, source: {target}} if nodes[source].route_rule is not None else path

    def _route_requirements(self, nodes, incoming, order):
        """For each node, describe route choices required along every path to it."""
        required = {}
        for target in order:
            common = None
            for source in dict.fromkeys(incoming[target]):
                path = self._route_edge_requirements(nodes, required, source, target)
                if common is None:
                    common = path
                else:
                    common = {route: common[route] | path[route] for route in common.keys() & path.keys()}
            required[target] = common or {}
        return required

    def _describe_tool(self, tool: Any, name: str) -> _ToolDescriptor:
        if not isinstance(tool, Tool):
            parameters, spec = _compile_function(tool, name)
            return _ToolDescriptor(name, tool, spec, parameters)

        schema = {"type": "object"}
        if tool.input_schema not in {None, dict}:
            try:
                if not callable(getattr(tool.input_schema, "model_validate", None)):
                    raise ValueError()
                schema = tool.input_schema.model_json_schema()
                if schema.get("type") != "object":
                    raise ValueError()
            except Exception:
                raise _safe_error(UnsupportedFeatureError,
                    f"内部工具 {name} 的输入 Schema 必须接受 JSON 对象"
                ) from None
        return _ToolDescriptor(
            name, tool.process,
            {"type": "function", "function": {
                "name": name, "description": tool.description, "parameters": schema,
            }},
            kind="tool", input_schema=tool.input_schema, output_schema=tool.output_schema,
        )

    def _check_tool_admission(self, tool: Any, name: str, node_name: str) -> None:
        effect = getattr(tool, "side_effect", False)
        if not isinstance(effect, bool):
            raise _safe_error(GraphValidationError, f"工具 {name} 的 side_effect 必须是 bool")
        permissions = _normalize_name_set("required_permissions", getattr(tool, "required_permissions", None))
        if name not in self._allowed_tools:
            raise _safe_error(PermissionDeniedError, f"节点 {node_name} 使用了未授权工具：{name}")
        if not permissions.issubset(self._allowed_permissions):
            missing = sorted(permissions - self._allowed_permissions)
            raise _safe_error(PermissionDeniedError, f"工具 {name} 请求了未授权权限：{missing}")
        if effect:
            raise _safe_error(UnsupportedFeatureError,
                f"副作用工具 {name} 尚不支持；当前仅允许 side_effect=False 的工具"
            )
    def _resolve_start(
        self, nodes: Mapping[str, _NodePlan], incoming: Mapping[str, list[str]]
    ) -> tuple[str, ...]:
        if self._start_ids is not None:
            if not self._start_ids or not set(self._start_ids).issubset(nodes):
                raise _safe_error(GraphValidationError, "显式开始节点已被删除")
            return self._start_ids
        roots = [node_id for node_id, sources in incoming.items() if not sources]
        if len(roots) != 1:
            raise _safe_error(GraphValidationError,
                f"无法自动识别唯一入口，发现 {len(roots)} 个零入度节点；请设置 graph.start"
            )
        return (roots[0],)
    def _reachable(
        self, start_ids: tuple[str, ...], targets: Mapping[str, tuple[str | None, ...]],
    ) -> set[str]:
        seen: set[str] = set()
        stack = list(start_ids)
        while stack:
            node_id = stack.pop()
            if node_id in seen:
                continue
            seen.add(node_id)
            stack.extend(target for target in targets[node_id] if target is not None)
        return seen

    def _cycle_components(
        self, targets: Mapping[str, tuple[str | None, ...]],
    ) -> list[set[str]]:
        stack: list[str] = []
        on_stack: set[str] = set()
        indices: dict[str, int] = {}
        low: dict[str, int] = {}
        cyclic: list[set[str]] = []

        def enter(node_id: str):
            index = len(indices)
            indices[node_id] = index
            low[node_id] = index
            stack.append(node_id)
            on_stack.add(node_id)
            return node_id, (target for target in targets[node_id] if target is not None)

        for root in targets:
            if root in indices:
                continue
            frames = [enter(root)]
            while frames:
                node_id, successors = frames[-1]
                for target in successors:
                    if target not in indices:
                        frames.append(enter(target))
                        break
                    if target in on_stack:
                        low[node_id] = min(low[node_id], indices[target])
                else:
                    frames.pop()
                    if frames:
                        parent = frames[-1][0]
                        low[parent] = min(low[parent], low[node_id])
                    if low[node_id] == indices[node_id]:
                        component = {node_id}
                        while stack[-1] != node_id:
                            item = stack.pop()
                            on_stack.remove(item)
                            component.add(item)
                        on_stack.remove(stack.pop())
                        if len(component) > 1 or node_id in targets[node_id]:
                            cyclic.append(component)

        return cyclic

    def _validate_joins_and_broadcasts(
        self,
        nodes: Mapping[str, _NodePlan],
        incoming: Mapping[str, list[str]],
        start_ids: tuple[str, ...],
    ) -> None:
        joins_by_broadcaster: set[str] = set()
        forks = [(node.node_id, node.outgoing) for node in nodes.values()
                 if node.route_rule is None and len(node.outgoing) > 1]
        if len(start_ids) > 1:
            forks.append(("__START__", start_ids))
        for node_id, plan in nodes.items():
            receive = plan.receive_rule
            if receive is None:
                continue
            missing = [self._target_name(source) for source in receive.source_ids if source not in incoming[node_id]]
            if missing:
                raise _safe_error(GraphValidationError,
                    f"汇合节点 {plan.name} 缺少来源连接：{missing}"
                )
            source_set = frozenset(receive.source_ids)
            for source_id in receive.source_ids:
                source_plan = nodes[source_id]
                if (
                    source_plan.route_rule is not None
                    or source_plan.receive_rule is not None
                    or source_plan.outgoing != (node_id,)
                ):
                    raise _safe_error(UnsupportedFeatureError,
                        f"汇合来源 {source_plan.name} 必须无条件且仅发送到 {plan.name}"
                    )

            broadcasters: list[str] = []
            for fork_id, branches in forks:
                terminals: list[str] = []
                for branch_start in branches:
                    terminal = self._linear_branch_terminal(
                        branch_start=branch_start,
                        expected_sources=source_set,
                        nodes=nodes,
                    )
                    if terminal is None:
                        break
                    terminals.append(terminal)
                if (
                    len(terminals) == len(branches)
                    and len(terminals) == len(source_set)
                    and frozenset(terminals) == source_set
                ):
                    broadcasters.append(fork_id)

            if len(broadcasters) != 1:
                raise _safe_error(UnsupportedFeatureError,
                    f"汇合节点 {plan.name} 必须对应唯一的无条件线性多步骤分叉；"
                    f"实际识别到 {len(broadcasters)} 个"
                )
            broadcaster_id = broadcasters[0]
            if broadcaster_id in joins_by_broadcaster:
                raise _safe_error(UnsupportedFeatureError, "同一次广播不能声明多个结构化汇合")
            joins_by_broadcaster.add(broadcaster_id)

        for plan in nodes.values():
            if len(plan.outgoing) > 1 and plan.node_id not in joins_by_broadcaster:
                raise _safe_error(ResultError,
                    f"广播节点 {plan.name} 的并行分支没有显式、结构化的 all 汇合"
                )
        if len(start_ids) > 1 and "__START__" not in joins_by_broadcaster:
            raise _safe_error(ResultError, "多个入口的并行分支没有显式、结构化的 all 汇合")
    def _linear_branch_terminal(
        self,
        *,
        branch_start: str,
        expected_sources: frozenset[str],
        nodes: Mapping[str, _NodePlan],
    ) -> str | None:
        """Return the declared join source for one unconditional linear branch."""

        current = branch_start
        seen: set[str] = set()
        while current not in seen:
            seen.add(current)
            if current in expected_sources:
                return current
            item = nodes[current]
            if (
                item.route_rule is not None
                or item.receive_rule is not None
                or len(item.outgoing) != 1
            ):
                return None
            current = item.outgoing[0]
        return None
