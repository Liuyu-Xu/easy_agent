"""Read-only, in-memory entry point for a prebound execution plan."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING
from uuid import uuid4

from ._plan import _Plan
from ._runtime import _sync_model_driver
from .errors import GraphValidationError, _safe_error
from .graph_node import check_scope_admission
from .info import Info
from .tools import Tool

if TYPE_CHECKING:
    from .graph import Graph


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
                elif tool.__name__ != name:
                    raise _safe_error(GraphValidationError, "内部工具名称已修改，请重新 compile")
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
                with self._scope():
                    return self._graph._run_sync_native(inputs, plan=self._plan)
            return _sync_model_driver(self._graph.id, asyncio.run)(self.arun(inputs))
        raise RuntimeError("检测到正在运行的异步事件循环；请使用 await compiled.arun(inputs)")

    __call__ = run

    async def arun(self, inputs):
        """Run the compiled in-memory plan on the caller's event loop."""
        if not isinstance(inputs, list) or any(not isinstance(info, Info) for info in inputs):
            raise TypeError("Graph 输入必须是 Info 列表")
        with self._scope():
            return await self._graph._arun_frozen(tuple(inputs), run_id=uuid4().hex, plan=self._plan)
