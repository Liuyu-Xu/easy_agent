"""Per-run runtime state: work items, retries, outcomes and the run record.

These objects belong to exactly one run and are never shared across runs.
"""

from __future__ import annotations

import asyncio
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import cached_property
from threading import local
from typing import Any, Awaitable, Callable, Iterable
from uuid import uuid4
from weakref import finalize

from ._api import _ModelClients
from .errors import _LimitReached
from .events import EventStore
from .info import Info
from ._plan import _NodePlan, _Plan


class _SyncLoop:
    def __init__(self):
        self.loop = asyncio.new_event_loop()
        self._close = finalize(self, self.loop.close)

    def run(self, coroutine):
        try:
            return self.loop.run_until_complete(coroutine)
        finally:
            pending = asyncio.all_tasks(self.loop)
            if pending:
                for task in pending:
                    task.cancel()
                self.loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))

    def close(self):
        try:
            self.loop.run_until_complete(self.loop.shutdown_asyncgens())
            self.loop.run_until_complete(self.loop.shutdown_default_executor())
        finally:
            self._close()


_sync_local = local()


def _run_local(graph, coroutine):
    runner = getattr(_sync_local, "runner", None)
    if runner is None:
        runner = _sync_local.runner = _SyncLoop()
    _sync_local.graph = graph
    try:
        return runner.run(coroutine)
    finally:
        del _sync_local.graph


def _is_local_run(graph):
    return getattr(_sync_local, "graph", None) is graph


@dataclass(frozen=True)
class _WorkItem:
    node_id: str
    info: Info[Any]
    branch_group: str | None = None
    delivery_id: str | None = None
    cause_event_id: str | None = None
    execution_id: str | None = None
    attempt: int = 1
    decision: str | None = None

    @cached_property
    def checkpoint_data(self) -> dict[str, Any]:
        return {**vars(self), "info": self.info.id}


def _initial_work(plan: _Plan, inputs: Iterable[Info[Any]]) -> deque[_WorkItem]:
    branch_group = uuid4().hex if len(plan.start_ids) > 1 else None
    return deque(
        _WorkItem(node_id=node_id, info=info, branch_group=branch_group)
        for node_id, info in zip(plan.start_ids, inputs)
    )


@dataclass(frozen=True)
class _ApprovalWait:
    approval_id: str
    node_path: str
    permission: str
    expires_at: float | None
    item: _WorkItem


@dataclass(frozen=True)
class _Retry:
    """A retryable attempt failure returned to the coordinator for backoff."""

    item: _WorkItem
    ready_at: float
    delay: float
    sequence: int = 0

    def __lt__(self, other: _Retry) -> bool:
        return (self.ready_at, self.sequence) < (other.ready_at, other.sequence)


@dataclass(frozen=True)
class _Outcome:
    item: _WorkItem
    node_plan: _NodePlan
    output: Info[Any]
    node_execution_id: str
    event_id: str
    attempt: int
    started_at: float
    deadline: float


@dataclass
class _RunState:
    plan: _Plan
    run_id: str
    events: EventStore
    steps: int = 0
    model_requests: int = 0
    tool_calls: int = 0
    candidates: list[tuple[str, Info[Any]]] = field(default_factory=list)
    join_buffers: dict[tuple[str, str], dict[str, Info[Any] | None]] = field(
        default_factory=dict
    )
    completed_joins: set[tuple[str, str]] = field(default_factory=set)
    joined_infos: dict[tuple, Info[Any]] = field(default_factory=dict)
    status: str = "RUNNING"
    terminal_logged: bool = False
    terminal_error: BaseException | None = None
    owned_tasks: set[asyncio.Task] = field(default_factory=set)
    blocking_pool: ThreadPoolExecutor | None = None
    model_clients: _ModelClients = field(default_factory=_ModelClients)
    blocking_futures: dict[Future, tuple[str, int]] = field(default_factory=dict)
    delayed: list[_Retry] = field(default_factory=list)
    automatic_join_group: str | None = None
    active_attempts: set[str] = field(default_factory=set)
    completions: asyncio.Queue = field(default_factory=asyncio.Queue)
    completion_sequence: int = 0
    reception_sequence: int = 0
    ready: deque[_WorkItem] = field(default_factory=deque)
    admitted: dict[str, _WorkItem] = field(default_factory=dict)
    claimed: dict[str, _WorkItem] = field(default_factory=dict)
    waiting: _ApprovalWait | None = None
    decisions: dict[str, dict[str, Any]] = field(default_factory=dict)
    outputs: list[Info[Any]] = field(default_factory=list)
    error_type: str | None = None
    save_checkpoint: Callable[[tuple[Info[Any], ...], bool], Awaitable[None]] | None = None
    checkpoint_pending: bool = False

    async def checkpoint(self, *infos: Info[Any], defer: bool = False) -> None:
        if self.save_checkpoint is not None:
            await self.save_checkpoint(infos, defer)

    async def close(self) -> None:
        if self.blocking_pool is not None:
            self.blocking_pool.shutdown(wait=False)
            self.blocking_pool = None
        await self.model_clients.close()

    def consume_step(self) -> None:
        self.steps = self._reserve("max_steps", self.steps, self.plan.config.max_steps)

    async def consume_model_request(self, on_reserved: Callable[[], None]) -> None:
        self.model_requests = self._reserve(
            "max_model_requests", self.model_requests, self.plan.config.max_model_requests
        )
        on_reserved()
        await self._confirm_call()

    async def consume_tool_call(self) -> None:
        self.tool_calls = self._reserve("max_tool_calls", self.tool_calls, self.plan.config.max_tool_calls)
        await self._confirm_call()

    async def _confirm_call(self) -> None:
        if self.save_checkpoint is None:
            self.events.flush(self.run_id)
        else:
            await self.checkpoint()
        if self.status != "RUNNING":
            raise asyncio.CancelledError()

    def _reserve(self, name: str, used: int, limit: int | None) -> int:
        # All callers are on this run's event loop; there is no await between
        # checking and charging, even when branches execute concurrently.
        if self.status != "RUNNING":
            raise asyncio.CancelledError()
        if limit is not None and used >= limit:
            raise _LimitReached(name, limit, used)
        return used + 1

    def budget_counts(self) -> dict[str, int]:
        return {"steps": self.steps, "model_requests": self.model_requests, "tool_calls": self.tool_calls}
