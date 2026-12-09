"""Read-only, in-memory entry point for a prebound execution plan."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from dataclasses import dataclass, field
import inspect
from typing import TYPE_CHECKING
from uuid import uuid4

from ._plan import _Plan
from ._runtime import _in_sync_loop, _sync_model_driver, _validate_inputs
from .errors import GraphValidationError, _safe_error
from .graph_node import check_scope_admission
from .tools import Tool

if TYPE_CHECKING:
    from .graph import Graph


def _default_state(value, visiting):
    kind = type(value)
    if kind in (type(None), bool, int, float, str, bytes):
        return kind, value
    if kind is not list and kind is not tuple and kind is not dict:
        return kind, id(value)
    identity = id(value)
    if identity in visiting:
        return kind, identity
    visiting.add(identity)
    if kind is dict:
        contents = tuple((_default_state(key, visiting), _default_state(item, visiting)) for key, item in value.items())
    else:
        contents = tuple(_default_state(item, visiting) for item in value)
    visiting.remove(identity)
    return kind, contents


def _function_tool_state(tool):
    return (tool.__doc__, dict(tool.__annotations__), _default_state(tool.__defaults__, set()),
            _default_state(tool.__kwdefaults__, set()), inspect.signature(tool))


@dataclass(frozen=True)
class _CompiledGraph:
    _graph: Graph = field(repr=False)
    _plan: _Plan = field(repr=False)
    _generation: object = field(repr=False)
    _tools: tuple = field(repr=False)
    _native: bool = field(repr=False)

    @contextmanager
    def _scope(self):
        graph = self._graph
        with graph._run_scope():
            if graph._definition_generation is not self._generation:
                raise _safe_error(GraphValidationError, "Graph 定义已修改，请重新 compile")
            for node_name, node, scope, tool, name, declaration in self._tools:
                if isinstance(tool, Tool):
                    if tool._declaration_state() != declaration:
                        raise _safe_error(GraphValidationError, "内部工具声明已修改，请重新 compile")
                else:
                    try:
                        unchanged = tool.__name__ == name and _function_tool_state(tool) == declaration
                    except (TypeError, ValueError):
                        unchanged = False
                    if not unchanged:
                        raise _safe_error(GraphValidationError, "内部函数工具声明已修改，请重新 compile")
                graph._check_tool_admission(tool, name, node_name)
                if scope is not None:
                    check_scope_admission(node, node_name, scope.allowed_tools, scope.allowed_permissions)
            yield

    def run(self, inputs):
        """Run the compiled in-memory plan from synchronous code."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            if self._native:
                _validate_inputs(inputs)
                with self._scope():
                    return self._graph._run_sync_native(inputs, plan=self._plan)
            coroutine = self.arun(inputs)
            if self._graph._inline_replay_safe:
                coroutine = _in_sync_loop(coroutine)
            return _sync_model_driver(self._graph.id, asyncio.run)(coroutine)
        raise RuntimeError("检测到正在运行的异步事件循环；请使用 await compiled.arun(inputs)")

    __call__ = run

    async def arun(self, inputs):
        """Run the compiled in-memory plan on the caller's event loop."""
        _validate_inputs(inputs)
        with self._scope():
            return await self._graph._arun_frozen(tuple(inputs), run_id=uuid4().hex, plan=self._plan)
