"""A bounded list map within one graph node attempt."""

from __future__ import annotations

import asyncio
from typing import Callable

from ._api import _ATTEMPT
from .config import _validate_int
from .errors import UnsupportedFeatureError, _safe_error
from .info import Info
from .node import Node


class MapNode(Node):
    """Apply a synchronous or async callback to list items, preserving order."""

    _declaration_fields = Node._declaration_fields | {"_mapper", "_map_concurrency"}
    _managed_fields = frozenset({"input_schema", "output_schema", "prompt", "role", "tools", "process"})

    def __init__(self, mapper: Callable, *, max_concurrency: int = 4, name: str | None = None,
                 timeout: float | None = None) -> None:
        if not callable(mapper):
            raise TypeError("mapper 必须是可调用对象")
        _validate_int("max_concurrency", max_concurrency)
        super().__init__(name=name, input_schema=list, output_schema=list, timeout=timeout)
        object.__setattr__(self, "_mapper", mapper)
        object.__setattr__(self, "_map_concurrency", max_concurrency)

    def __setattr__(self, name, value):
        if name in self._managed_fields and not getattr(self, "_initializing", True):
            raise AttributeError("MapNode 的输入输出结构和执行方式由框架管理")
        super().__setattr__(name, value)

    async def process(self, info: Info) -> Info:
        context = _ATTEMPT.get()
        if (context is None or (context.declaration_id or context.node_id) != self.id
                or context.task is not asyncio.current_task()):
            raise _safe_error(UnsupportedFeatureError, "MapNode 必须由 Graph 的当前尝试调用")
        return await context.map_runner(self._mapper, self._map_concurrency, info)
