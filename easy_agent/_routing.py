"""Route selection, branch delivery, joins and ordered result publication."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from .errors import GraphValidationError, ResultError, RoutingError, _safe_error
from .info import FrozenDict, Info
from .node import _NO_DEFAULT
from ._plan import _Edge, _Slot
from ._runtime import _Outcome, _RunState, _WorkItem, _receive_join_input


class _RoutingMixin:
    def _dispatch_outcome(self, state: _RunState, outcome: _Outcome) -> tuple[Info[Any], ...]:
        split = self._dispatch_result(
            state, outcome.node_plan, outcome.output, outcome.item.branch_group,
            outcome.event_id, outcome.node_execution_id,
        )
        self._drain_relays(state)
        return split

    def _drain_relays(self, state: _RunState) -> None:
        while state.relay_ready:
            item = state.relay_ready.popleft()
            self._dispatch_result(
                state, state.plan.nodes[item.node_id], item.info, item.branch_group, item.cause_event_id,
            )

    def _dispatch_result(self, state, node_plan, output, branch_group, event_id,
                         node_execution_id=None) -> tuple[Info[Any], ...]:
        if node_plan.route_rule is not None:
            target_id = self._select_route(state, node_plan, output, event_id, node_execution_id)
            if node_plan.propagate_skips:
                skipped = [
                    _Edge(node_plan.node_id, target) for target in dict.fromkeys(node_plan.targets)
                    if target is not None and target != target_id
                ]
                while skipped:
                    edge = skipped.pop()
                    if self._deliver(
                        state, source_id=edge.source, target_id=edge.target, info=None,
                        branch_group=branch_group, cause_event_id=event_id,
                        input_port=edge.input, output_port=edge.output,
                    ):
                        missed = state.plan.nodes[edge.target]
                        if missed.skip_deliveries is not None:
                            skipped.extend(missed.skip_deliveries)
                        elif missed.route_rule is not None:
                            skipped.extend(_Edge(edge.target, successor) for successor in dict.fromkeys(missed.targets)
                                           if successor is not None)
                        else:
                            skipped.extend(missed.deliveries)
            if target_id is None:
                state.candidates.append((node_plan.node_id, output))
            else:
                self._deliver(
                    state,
                    source_id=node_plan.node_id,
                    target_id=target_id,
                    info=output,
                    branch_group=branch_group,
                    cause_event_id=event_id,
                )
            return ()

        if not node_plan.outgoing and node_plan.hub_contract is None:
            state.candidates.append((node_plan.node_id, output))
            return ()

        if len(node_plan.outgoing) > 1:
            branch_group = uuid4().hex
        port_infos = None
        if node_plan.hub_contract is not None:
            port_infos = {}
            for port, key in zip(node_plan.hub_contract.output_ports, node_plan.hub_contract.output_keys):
                port_infos[port] = Info._runtime_info(
                    output.data[key], schema_id=None, schema_version=None, labels=None,
                    parent_ids=(output.id,), origin_kind="hub_output", run_id=state.run_id,
                    producer_node_id=node_plan.node_id,
                    producer_execution_id=node_execution_id,
                )
            if state.trace_enabled:
                state.events.append(
                    state.run_id, "HubOutputsPrepared", node_id=node_plan.node_id,
                    node_execution_id=node_execution_id,
                    info_ids=[info.id for info in port_infos.values()],
                    data={"parent_info_id": output.id,
                          "ports": list(node_plan.hub_contract.output_keys)},
                )
            for slot in state.plan.end_slots or ():
                if slot.node_id == node_plan.node_id:
                    state.candidates.append((slot.result_key, port_infos[slot.port]))
        for edge in node_plan.deliveries:
            self._deliver(
                state,
                source_id=node_plan.node_id,
                target_id=edge.target,
                info=output if edge.output is None else port_infos[edge.output],
                branch_group=branch_group,
                cause_event_id=event_id,
                input_port=edge.input, output_port=edge.output,
            )
        return tuple(port_infos.values()) if port_infos is not None else ()

    def _select_route(self, state, node_plan, output, event_id, node_execution_id) -> str | None:
        rule = node_plan.route_rule
        assert rule is not None
        data = output.data
        if not isinstance(data, FrozenDict):
            raise _safe_error(RoutingError,
                f"节点 {node_plan.name} 的 route 要求字典 Info",
                run_id=state.run_id,
            )
        if rule.field not in data:
            raise _safe_error(RoutingError,
                f"路由字段 {rule.field!r} 不存在", run_id=state.run_id
            )
        value = data[rule.field]
        if type(value) is not rule.expected_type:
            raise _safe_error(RoutingError,
                f"路由字段 {rule.field!r} 类型应为 {rule.expected_type.__name__}，"
                f"实际为 {type(value).__name__}",
                run_id=state.run_id,
            )
        target_id: str | None | object = _NO_DEFAULT
        matched_case_type: str | None = None
        for case, candidate in rule.cases:
            if value == case:
                target_id = candidate
                matched_case_type = type(case).__name__
                break
        if target_id is _NO_DEFAULT:
            target_id = rule.default_target_id
        if target_id is _NO_DEFAULT:
            raise _safe_error(RoutingError,
                f"路由字段 {rule.field!r} 没有匹配分支且未设置 default",
                run_id=state.run_id,
            )
        if not state.trace_enabled:
            return target_id  # type: ignore[return-value]
        target_name = "__END__" if target_id is None else state.plan.nodes[target_id].name
        state.events.append(
            state.run_id,
            "RouteSelected",
            node_id=node_plan.node_id,
            node_execution_id=node_execution_id,
            info_ids=[output.id],
            cause_event_id=event_id,
            data={
                "field": rule.field,
                "matched_type": matched_case_type,
                "target": target_name,
                "used_default": matched_case_type is None,
            },
        )
        return target_id  # type: ignore[return-value]

    def _deliver(
        self,
        state: _RunState,
        *,
        source_id: str,
        target_id: str,
        info: Info[Any] | None,
        branch_group: str | None,
        cause_event_id: str | None,
        input_port: str | None = None,
        output_port: str | int | None = None,
    ) -> bool:
        """Deliver an input or skip one edge. Return true if the target is skipped."""
        target_plan = state.plan.nodes[target_id]
        join = target_plan.join
        delivery_id = received_id = None
        source_name = state.plan.nodes[source_id].name if state.trace_enabled or join is not None else None
        if state.trace_enabled:
            delivery_id = uuid4().hex
            state.reception_sequence += 1
            delivery = {
                "source": source_name, "target": target_plan.name, "branch_group": branch_group,
                "input_port": input_port, "output_port": output_port,
            }
            if info is None:
                received = state.events.append(
                    state.run_id, "BranchSkipped", node_id=target_id, data=delivery,
                    delivery_id=delivery_id, cause_event_id=cause_event_id, fork_group_id=branch_group,
                )
            else:
                requested = state.events.append(
                    state.run_id, "InfoDeliveryRequested", node_id=source_id, info_ids=[info.id],
                    delivery_id=delivery_id, cause_event_id=cause_event_id, fork_group_id=branch_group,
                    data=delivery,
                )
                received = state.events.append(
                    state.run_id, "InfoDeliveryReceived", node_id=target_id, info_ids=[info.id],
                    delivery_id=delivery_id, cause_event_id=requested["event_id"], fork_group_id=branch_group,
                    data={**delivery, "reception_sequence": state.reception_sequence},
                )
            received_id = received["event_id"]
        if join is None:
            if info is not None:
                state.enqueue(target_plan, _WorkItem(
                    node_id=target_id,
                    info=info,
                    branch_group=branch_group,
                    delivery_id=delivery_id,
                    cause_event_id=received_id,
                ))
            return info is None

        return _receive_join_input(
            state, target_plan, input_port if input_port is not None else source_id, info, branch_group,
            source_name=source_name, delivery_id=delivery_id, cause_event_id=received_id,
        )

    def _publish_results(self, state):
        plan, run_id = state.plan, state.run_id
        if state.join_buffers:
            waiting = [
                {
                    "node": plan.nodes[node_id].name,
                    "branch_group": branch_group,
                    "received_count": len(values),
                }
                for (node_id, branch_group), values in state.join_buffers.items()
            ]
            raise _safe_error(GraphValidationError,
                f"汇合输入不完整：{waiting}", run_id=run_id
            )
        candidates = state.candidates
        if plan.end_slots is not None:
            end_keys = {slot.result_key for slot in plan.end_slots}
            by_node: dict[str, Info[Any]] = {}
            for node_id, terminal in candidates:
                if node_id not in end_keys or node_id in by_node:
                    raise _safe_error(ResultError, "结束节点未声明或重复产生输出；请显式汇合", run_id=run_id)
                by_node[node_id] = terminal
            if by_node.keys() != end_keys:
                raise _safe_error(ResultError, "结束节点输出不完整", run_id=run_id)
            terminals = [by_node[slot.result_key] for slot in plan.end_slots]
        elif len(candidates) != 1:
            raise _safe_error(ResultError,
                f"未声明 end 时必须产生一个结果候选，实际为 {len(candidates)} 个",
                run_id=run_id,
            )
        else:
            terminals = [candidates[0][1]]
        results = []
        for terminal in terminals:
            published = Info._runtime_info(
                terminal, schema_id=terminal.schema_id,
                schema_version=terminal.schema_version, labels=terminal.labels,
                parent_ids=(terminal.id,), origin_kind="graph_output", run_id=run_id,
                producer_node_id=None, producer_execution_id=None,
            )
            if state.events.enabled:
                state.events.append(
                    run_id, "InfoPublished", info_ids=[published.id, terminal.id],
                    data={"content_hash": published.content_hash, "schema_id": published.schema_id},
                )
            results.append(published)
        return results
