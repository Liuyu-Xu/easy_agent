"""Per-run runtime state: work items, retries, outcomes and the run record.

These objects belong to exactly one run and are never shared across runs.
"""

from __future__ import annotations

import asyncio
from collections import deque
from concurrent.futures import Future
from contextlib import ExitStack, closing
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import cached_property
from threading import Lock
from typing import Any, Awaitable, Callable, Sequence
from uuid import uuid4
from weakref import finalize

from ._api import (
    _CLIENT_POOLS, _ModelClients, _ModelClientScope, _amodel_session, _await_cleanup, _cleanup_task, _clients_for,
)
from .errors import GraphValidationError, _LimitReached, _safe_error
from .events import EventStore
from .info import Info
from ._plan import _NodePlan, _Plan
from ._stream import _ACTIVE_STREAM


_SYNC_TASK_SCOPE = ContextVar("easy_agent_sync_task_scope", default=None)
_SYNC_INLINE_LOOP = ContextVar("easy_agent_sync_inline_loop", default=None)


def _validate_inputs(inputs):
    if not isinstance(inputs, list) or any(not isinstance(info, Info) for info in inputs):
        raise TypeError("Graph 输入必须是 Info 列表")


async def _in_sync_loop(coroutine):
    token = _SYNC_INLINE_LOOP.set(asyncio.get_running_loop())
    try:
        return await coroutine
    finally:
        _SYNC_INLINE_LOOP.reset(token)


def _on_sync_loop():
    loop = asyncio.get_running_loop()
    scope = _SYNC_TASK_SCOPE.get()
    return _SYNC_INLINE_LOOP.get() is loop or (scope is not None and scope[0] is loop)


def _sync_task_factory(loop, coroutine, **options):
    context = options.get("context")
    scope = _SYNC_TASK_SCOPE.get() if context is None else context.get(_SYNC_TASK_SCOPE)
    task = asyncio.Task(coroutine, loop=loop, **options)
    if scope is not None and scope[0] is loop:
        tasks = scope[1]
        tasks.add(task)
        task.add_done_callback(tasks.discard)
    return task


class _SyncLoop:
    def __init__(self):
        self.loop = asyncio.new_event_loop()
        self.loop.set_task_factory(_sync_task_factory)
        self._close = finalize(self, self.loop.close)
        self._streams = set()

    def _drive(self, awaitable, tasks):
        token = _SYNC_TASK_SCOPE.set((self.loop, tasks))
        try:
            return self.loop.run_until_complete(awaitable)
        finally:
            _SYNC_TASK_SCOPE.reset(token)

    def _cancel(self, tasks):
        while pending := [task for task in tasks if not task.done()]:
            for task in pending:
                if not getattr(task, "_easy_agent_cleanup", False):
                    task.cancel()
            self.loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))

    def run(self, coroutine):
        tasks = set()
        try:
            return self._drive(coroutine, tasks)
        finally:
            self._cancel(tasks)

    def iterate(self, iterator):
        tasks = set()

        def close_stream():
            if close_stream in self._streams:
                self._streams.remove(close_stream)
                try:
                    self._drive(iterator.aclose(), tasks)
                finally:
                    self._cancel(tasks)

        self._streams.add(close_stream)
        try:
            while close_stream in self._streams:
                yield self._drive(anext(iterator), tasks)
        except StopAsyncIteration:
            return
        finally:
            close_stream()

    def close_streams(self):
        with ExitStack() as cleanup:
            for close_stream in self._streams:
                cleanup.callback(close_stream)

    def close(self):
        try:
            self.close_streams()
        finally:
            try:
                self.loop.run_until_complete(self.loop.shutdown_asyncgens())
                self.loop.run_until_complete(self.loop.shutdown_default_executor())
            finally:
                self._close()


_SYNC_MODEL_RUNNERS = ContextVar("easy_agent_sync_model_runners", default={})


def _sync_model_runner(graph_id):
    return _SYNC_MODEL_RUNNERS.get().get(graph_id)


def _sync_model_driver(graph_id, fallback):
    runner = _sync_model_runner(graph_id)
    return fallback if runner is None else runner.run


class _ModelSession:
    def __init__(self, graph_id):
        self.graph_id = graph_id
        self.runner = None
        self.async_context = None

    def __enter__(self):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError("异步代码请用 async with graph.model_session()")
        runners = _SYNC_MODEL_RUNNERS.get()
        if self.graph_id not in runners:
            self.runner = _SyncLoop()
            self.scope = _ModelClientScope(self.runner.loop)
            self.pool_token = _CLIENT_POOLS.set({**_CLIENT_POOLS.get(), self.graph_id: self.scope})
            self.runner_token = _SYNC_MODEL_RUNNERS.set({**runners, self.graph_id: self.runner})
        return self

    def __exit__(self, *exception):
        if self.runner is not None:
            _SYNC_MODEL_RUNNERS.reset(self.runner_token)
            _CLIENT_POOLS.reset(self.pool_token)
            with closing(self.runner) as runner:
                try:
                    runner.close_streams()
                finally:
                    runner.run(self.scope.close())

    async def __aenter__(self):
        self.async_context = _amodel_session(self.graph_id)
        await self.async_context.__aenter__()
        return self

    async def __aexit__(self, *exception):
        return await self.async_context.__aexit__(*exception)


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
    def _checkpoint_fields(self) -> dict[str, Any]:
        return self.checkpoint_data()

    def checkpoint_data(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id, "info": self.info.id, "branch_group": self.branch_group,
            "delivery_id": self.delivery_id, "cause_event_id": self.cause_event_id,
            "execution_id": self.execution_id, "attempt": self.attempt, "decision": self.decision,
        }

def _initial_ready_nodes(plan: _Plan) -> tuple[str, ...]:
    """Project the READY history before delivering entries or building join Infos."""
    slots = deque((slot.node_id, slot.port) for slot in plan.start_slots)
    counts: dict[str, int] = {}
    ready = []
    while slots:
        node_id, port = slots.popleft()
        node = plan.nodes[node_id]
        if node.relay:
            # An entry relay sends to the one start slot it exposes.
            edge = node.deliveries[0]
            slots.append((edge.target, edge.input))
        elif port is None:
            ready.append(node_id)
        else:
            counts[node_id] = counts.get(node_id, 0) + 1
            if counts[node_id] == len(node.join.sources):
                ready.append(node_id)
    return tuple(ready)


def _seed_initial_work(plan: _Plan, inputs: Sequence[Info[Any]], state: _RunState) -> None:
    branch_group = uuid4().hex if len(plan.start_slots) > 1 else None
    for slot, info in zip(plan.start_slots, inputs):
        node = plan.nodes[slot.node_id]
        if slot.port is None:
            state.enqueue(node, _WorkItem(slot.node_id, info, branch_group=branch_group))
        else:
            _receive_join_input(state, node, slot.port, info, branch_group)


def _receive_join_input(state, node, token, info, branch_group, *, source_name=None,
                        delivery_id=None, cause_event_id=None):
    join = node.join
    if join.automatic:
        branch_group = state.automatic_join_group or state.run_id
    if branch_group is None:
        raise _safe_error(GraphValidationError,
            f"汇合节点 {node.name} 收到没有分叉组的输入", run_id=state.run_id,
        )
    key = (node.node_id, branch_group)
    if key in state.completed_joins:
        raise _safe_error(GraphValidationError,
            f"汇合节点 {node.name} 收到已完成分叉组的迟到输入", run_id=state.run_id,
        )
    bucket = state.join_buffers.setdefault(key, {})
    if token not in join.source_tokens:
        raise _safe_error(GraphValidationError, "输入不属于声明的汇合来源", run_id=state.run_id)
    if token in bucket:
        raise _safe_error(GraphValidationError,
            f"汇合节点 {node.name} 在同一分叉组收到重复来源 {source_name or token}", run_id=state.run_id,
        )
    bucket[token] = info
    if len(bucket) != len(join.sources):
        return False

    ordered = [(label, bucket[source]) for source, label in join.sources if bucket[source] is not None]
    del state.join_buffers[key]
    state.completed_joins.add(key)
    if not ordered:
        return True
    if join.unpack_single and len(ordered) == 1:
        state.enqueue(node, _WorkItem(node.node_id, ordered[0][1], branch_group, delivery_id, cause_event_id))
        return False

    cache_key = (branch_group, tuple((label, item.id) for label, item in ordered))
    combined = state.joined_infos.get(cache_key)
    reused = combined is not None
    if combined is None:
        combined = Info._from_fields(
            ordered,
            parent_ids=tuple(item.id for _, item in ordered), origin_kind="join",
            run_id=state.run_id,
        )
        state.joined_infos[cache_key] = combined
    event_id = None
    if state.trace_enabled:
        joined = state.events.append(
            state.run_id, "InfoJoined", node_id=node.node_id, info_ids=[combined.id, *combined.parent_ids],
            delivery_id=delivery_id, cause_event_id=cause_event_id, fork_group_id=branch_group,
            data={"target": node.name, "sources": [label for label, _ in ordered],
                  "branch_group": branch_group, "reused": reused},
        )
        event_id = joined["event_id"]
    state.enqueue(node, _WorkItem(node.node_id, combined, branch_group, delivery_id, event_id))
    return False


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
    event_id: str | None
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
    _model_clients: _ModelClients | None = field(default=None, repr=False)
    _shared_clients: bool = False
    blocking_futures: dict[Future, tuple[str, int]] = field(default_factory=dict)
    blocking_lock: Any = field(default_factory=Lock)
    delayed: list[_Retry] = field(default_factory=list)
    automatic_join_group: str | None = None
    active_attempts: set[str] = field(default_factory=set)
    active_tool_calls: dict[tuple[str, int, str], Callable[[str], str]] = field(default_factory=dict)
    completions: asyncio.Queue | None = None
    completion_sequence: int = 0
    reception_sequence: int = 0
    ready: deque[_WorkItem] = field(default_factory=deque)
    relay_ready: deque[_WorkItem] = field(default_factory=deque)
    start_inputs: tuple[Info[Any], ...] = ()
    pending_start_nodes: tuple[str, ...] | None = None
    admitted: dict[str, _WorkItem] = field(default_factory=dict)
    claimed: dict[str, _WorkItem] = field(default_factory=dict)
    waiting: _ApprovalWait | None = None
    decisions: dict[str, dict[str, Any]] = field(default_factory=dict)
    outputs: list[Info[Any]] = field(default_factory=list)
    error_type: str | None = None
    save_checkpoint: Callable[[tuple[Info[Any], ...], bool], Awaitable[None]] | None = None
    confirm_durable: Callable[[], Awaitable[None]] | None = None
    checkpoint_pending: bool = False
    store_next_nodes: bool = True
    subactivity_slots: asyncio.Semaphore | None = None
    trace_enabled: bool = field(init=False)
    ready_needs_order: bool = field(init=False)
    inline_on_loop: bool = False

    def __post_init__(self):
        self.trace_enabled = self.events.enabled or _ACTIVE_STREAM.get() is not None
        self.ready_needs_order = bool(self.ready)

    def enqueue(self, node: _NodePlan, item: _WorkItem) -> None:
        if node.relay:
            self.relay_ready.append(item)
            return
        priority = self.plan.priority
        if priority is not None and self.ready and not self.ready_needs_order:
            self.ready_needs_order = priority[item.node_id] > priority[self.ready[-1].node_id]
        self.ready.append(item)

    async def checkpoint(self, *infos: Info[Any], defer: bool = False) -> None:
        if self.save_checkpoint is not None:
            await self.save_checkpoint(infos, defer)

    async def confirm_checkpoint(self) -> None:
        if self.confirm_durable is None:
            await self.checkpoint()
        else:
            await self.confirm_durable()

    async def close(self) -> None:
        if self._model_clients is None:
            return
        clients, self._model_clients = self._model_clients, None
        pending = tuple(task for task in self.owned_tasks if not task.done())

        if not pending:
            if self._shared_clients:
                clients.release()
            else:
                await _await_cleanup(clients.close())
            return

        def release_when_idle(_):
            if self._shared_clients:
                clients.release()
            else:
                task = _cleanup_task(clients.close())
                task.add_done_callback(lambda done: None if done.cancelled() else done.exception())

        # The gather itself is never cancelled by the coordinator. A cancelled
        # run can return while a child continues to use the client.
        asyncio.gather(*pending, return_exceptions=True).add_done_callback(release_when_idle)

    def clients_for_model(self, graph_id):
        if self._model_clients is None:
            self._model_clients, self._shared_clients = _clients_for(graph_id)
        return self._model_clients

    def consume_step(self) -> None:
        self.steps = self._reserve("max_steps", self.steps, self.plan.config.max_steps)

    async def consume_model_request(self, on_reserved: Callable[[], None]) -> None:
        self.model_requests = self._reserve(
            "max_model_requests", self.model_requests, self.plan.config.max_model_requests
        )
        try:
            on_reserved()
            await self._confirm_call()
        except BaseException:
            if self.save_checkpoint is None:
                self.model_requests -= 1
            raise

    async def consume_tool_call(self) -> None:
        await self.consume_tool_calls(1)

    async def consume_tool_calls(self, count: int) -> None:
        self.reserve_tool_calls(count)
        await self._confirm_call()

    def reserve_tool_calls(self, count=1) -> None:
        self.tool_calls = self._reserve("max_tool_calls", self.tool_calls, self.plan.config.max_tool_calls, count)

    async def _confirm_call(self) -> None:
        if self.save_checkpoint is None:
            self.events.flush(self.run_id)
        else:
            await self.confirm_checkpoint()
        if self.status != "RUNNING":
            raise asyncio.CancelledError()

    def _reserve(self, name: str, used: int, limit: int | None, count: int = 1) -> int:
        # All callers are on this run's event loop; there is no await between
        # checking and charging, even when branches execute concurrently.
        if self.status != "RUNNING":
            raise asyncio.CancelledError()
        if limit is not None and used + count > limit:
            raise _LimitReached(name, limit, used)
        return used + count

    def budget_counts(self) -> dict[str, int]:
        return {"steps": self.steps, "model_requests": self.model_requests, "tool_calls": self.tool_calls}
