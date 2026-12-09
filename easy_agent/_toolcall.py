"""Execution of model-requested tools inside the parent attempt.

Tools are sub-activities: they share the attempt deadline and output budget,
never become graph nodes, and never trigger routing or delivery.
"""

from __future__ import annotations

import asyncio
from functools import partial
import json
from time import perf_counter
from typing import Any, Mapping

from .errors import (
    ExecutionLimitError, InfoError, LoggingError, UnsupportedFeatureError,
    _AttemptDeadlineExpired, _safe_error,
)
from .info import Info, plain_data
from .node import _is_async_callable
from ._plan import _NodePlan, _ToolDescriptor
from ._runtime import _RunState
from ._json import load_object


class _ToolArgumentError(Exception):
    """A model-supplied tool call did not match the declared signature."""


class _ToolCallMixin:
    """Runs tools requested by the model as attempt sub-activities."""

    async def _run_tool_round(self, state, node, execution_id, attempt, deadline, calls):
        run = partial(self._run_internal_tool, state, node, execution_id, attempt, deadline)
        limit = state.plan.config.max_concurrency
        if self._execution != "async" or limit <= 1 or len(calls) == 1:
            return [await run(call) for call in calls]

        prepared = [await self._prepare_tool_call(state, node, execution_id, attempt, deadline, call)
                    for call in calls]
        admitted = sum(not isinstance(item, str) for item in prepared)
        if admitted:
            await state.consume_tool_calls(admitted)

        async def execute(entry):
            call, job = entry
            return await run(call, prepared=job, reserved=True)

        return await self._run_subactivities(state, execute, tuple(zip(calls, prepared)), limit)

    async def _run_internal_tool(
        self, state: _RunState, node_plan: "_NodePlan", execution_id: str,
        attempt: int, deadline: float, call: Mapping[str, Any], *, prepared=None, reserved=False,
    ) -> str:
        """Execute one model-requested tool as a sub-activity of the attempt."""

        if prepared is None:
            prepared = await self._prepare_tool_call(state, node_plan, execution_id, attempt, deadline, call)
        if not reserved and not isinstance(prepared, str):
            await state.consume_tool_call()
        self._check_deadline(deadline)
        if state.status != "RUNNING":
            raise asyncio.CancelledError()
        function = call["function"]
        name, call_id = function["name"], call["id"]
        started = perf_counter()
        state.events.append(
            state.run_id, "ToolCallStarted", category="node",
            span_id=execution_id, node_id=node_plan.node_id,
            node_execution_id=execution_id, attempt=attempt,
            tool_call_id=call_id,
            data={"tool": name, "node_name": node_plan.name},
        )
        key = execution_id, attempt, call_id

        def fail(reason):
            if state.active_tool_calls.pop(key, None) is None:
                raise asyncio.CancelledError()
            return self._tool_failure(state, node_plan, execution_id, attempt, call_id, name, started, reason)

        state.active_tool_calls[key] = fail
        if isinstance(prepared, str):
            return fail(prepared)
        try:
            descriptor, args, kwargs = prepared
            value = await self._invoke_tool(state, descriptor, args, kwargs, execution_id, attempt, deadline)
        except (ExecutionLimitError, LoggingError, UnsupportedFeatureError, _AttemptDeadlineExpired):
            fail("attempt_failed")
            raise
        except asyncio.CancelledError:
            if key in state.active_tool_calls:
                fail("cancelled")
            raise
        except Exception:
            return fail("tool_error")
        if key not in state.active_tool_calls:
            raise asyncio.CancelledError()
        try:
            payload = json.dumps(
                plain_data(value) if isinstance(value, Info) else value,
                ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                allow_nan=False,
            )
        except (TypeError, ValueError):
            return fail("unserializable_result")
        state.events.append(
            state.run_id, "ToolCallFinished", category="node",
            span_id=execution_id, node_id=node_plan.node_id,
            node_execution_id=execution_id, attempt=attempt,
            tool_call_id=call_id,
            data={"tool": name, "node_name": node_plan.name,
                  "duration_ms": round((perf_counter() - started) * 1000, 3)},
        )
        state.active_tool_calls.pop(key)
        return payload

    def _tool_failure(
        self, state: _RunState, node_plan: "_NodePlan", execution_id: str,
        attempt: int, call_id: Any, name: Any, started: float, reason: str,
    ) -> str:
        state.events.append(
            state.run_id, "ToolCallFailed", category="node",
            span_id=execution_id, node_id=node_plan.node_id,
            node_execution_id=execution_id, attempt=attempt,
            tool_call_id=call_id,
            data={"tool": name, "node_name": node_plan.name, "reason": reason,
                  "duration_ms": round((perf_counter() - started) * 1000, 3)},
        )
        return json.dumps(
            {"error": reason}, ensure_ascii=False, separators=(",", ":")
        )

    @staticmethod
    def _parse_tool_arguments(raw: Any) -> dict[str, Any]:
        try:
            return load_object(raw)
        except (TypeError, ValueError, RecursionError):
            raise _ToolArgumentError() from None

    async def _prepare_tool_call(self, state, node, execution_id, attempt, deadline, call):
        function = call["function"]
        descriptor = next((item for item in node.tools if item.name == function["name"]), None)
        if descriptor is None:
            return "unknown_tool"
        try:
            arguments = self._parse_tool_arguments(function["arguments"])
            args, kwargs = await self._tool_arguments(state, descriptor, arguments, execution_id, attempt, deadline)
        except _ToolArgumentError:
            return "invalid_arguments"
        return descriptor, args, kwargs

    async def _tool_arguments(
        self, state: _RunState, descriptor: "_ToolDescriptor",
        arguments: dict[str, Any], execution_id: str, attempt: int, deadline: float,
    ):
        if descriptor.kind == "tool":
            try:
                info = Info(arguments)
                normalized = await self._check_schema(
                    state, info, descriptor.input_schema, "输入", execution_id, attempt, deadline,
                )
            except InfoError:
                raise _ToolArgumentError() from None
            if normalized is not info and normalized.content_hash != info.content_hash:
                raise _safe_error(UnsupportedFeatureError,
                    "输入 Schema 改变了业务数据；派生 Info 来源协议尚未定稿"
                )
            args, kwargs = (info,), {}
        else:
            parameters = {p.name: p for p in descriptor.parameters}
            if any(p.required and p.name not in arguments for p in descriptor.parameters):
                raise _ToolArgumentError()
            if any(name not in parameters or not parameters[name].accepts(value)
                   for name, value in arguments.items()):
                raise _ToolArgumentError()
            args, kwargs = (), arguments
        return args, kwargs

    async def _invoke_tool(self, state, descriptor, args, kwargs, execution_id, attempt, deadline):
        target = descriptor.callable
        if _is_async_callable(target):
            value = await target(*args, **kwargs)
        else:
            value = await self._call_blocking(state, execution_id, attempt, deadline, target, *args, **kwargs)
        if descriptor.kind == "tool":
            if not isinstance(value, Info):
                raise TypeError()
            value = await self._check_schema(
                state, value, descriptor.output_schema, "输出", execution_id, attempt, deadline,
            )
        return value
